"""持久化调用统计、等价成本估算与 SSE 实时推送总线 (基于零依赖 SQLite WAL)。

核心能力：
1. 每次调用持久化落盘 `results/usage.db`（WAL 模式，重启不丢，上限自动滚动）
2. 内置主流大模型参考单价表，自动计算无缓存等价费用、含缓存折后费用与 Prompt Cache 节省金额 ($)
3. 计算近 5 分钟 RPM / TPM 吞吐、分时段趋势桶、模型消耗排行与账号/入口分布
4. 内置线程/协程安全的 SSE 订阅总线：每落盘一条新请求，毫秒级推送给在线控制台实时滚动上屏
"""

from __future__ import annotations

import asyncio
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple


RANGE_SECONDS: Dict[str, Optional[int]] = {
    "1h": 3600,
    "24h": 86400,
    "7d": 7 * 86400,
    "30d": 30 * 86400,
    "all": None,
}

# 参考官方 API 公开单价 (USD / 1M tokens): (input, output, cache_read, cache_write)
_PRICE_RULES: List[Tuple[Tuple[str, ...], Tuple[float, float, float, float]]] = [
    (("claude-opus", "claude-fable"), (15.0, 75.0, 1.5, 18.75)),
    (("claude-sonnet", "claude-3-5-sonnet", "claude-3.5-sonnet"), (3.0, 15.0, 0.3, 3.75)),
    (("claude-haiku", "claude-3-haiku"), (0.8, 4.0, 0.08, 1.0)),
    (("gpt-6.2", "gpt-6.1", "gpt-6-astra", "gpt-6-sol", "gpt-4o", "gpt-4"), (5.0, 20.0, 0.5, 5.0)),
    (("gpt-6-luna", "gpt-5.6", "gpt-5.5", "gpt-5.4-mini", "gpt-4o-mini"), (1.5, 6.0, 0.15, 1.5)),
    (("gpt-5", "gpt-6", "o1", "o3", "o4"), (2.5, 10.0, 0.25, 2.5)),
    (("grok-",), (3.0, 15.0, 0.75, 3.0)),
    (("gemini-3.1-pro", "gemini-2.5-pro", "gemini-1.5-pro"), (1.25, 10.0, 0.31, 1.25)),
    (("gemini-",), (0.3, 2.5, 0.075, 0.3)),
    (("deepseek-",), (0.55, 2.19, 0.07, 0.55)),
    (("glm-", "kimi-", "moonshot", "minimax-", "qwen", "llama"), (0.6, 2.4, 0.12, 0.6)),
]


def estimate_cost_usd(
    model: str,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int = 0,
    cache_creation_tokens: int = 0,
) -> Tuple[float, float, float]:
    """估算单次调用的 (无缓存等价费用, 含缓存折后费用, 缓存节省美元)。"""
    low = (model or "").lower()
    in_p, out_p, cr_p, cw_p = (2.0, 8.0, 0.2, 2.0)
    for prefixes, prices in _PRICE_RULES:
        if low.startswith(prefixes):
            in_p, out_p, cr_p, cw_p = prices
            break

    in_t = max(0, int(input_tokens or 0))
    out_t = max(0, int(output_tokens or 0))
    cr_t = min(in_t, max(0, int(cache_read_tokens or 0)))
    cw_t = min(max(0, in_t - cr_t), max(0, int(cache_creation_tokens or 0)))
    uncached_t = max(0, in_t - cr_t - cw_t)

    standard_cost = (in_t * in_p + out_t * out_p) / 1_000_000.0
    actual_cost = (uncached_t * in_p + cr_t * cr_p + cw_t * cw_p + out_t * out_p) / 1_000_000.0
    saved = max(0.0, standard_cost - actual_cost)
    return round(standard_cost, 6), round(actual_cost, 6), round(saved, 6)


class UsageStore:
    """线程安全的轻量级 SQLite 调用统计库 + SSE 实时广播总线。"""

    def __init__(self, db_path: str = "results/usage.db", max_rows: int = 50000) -> None:
        self.db_path = Path(db_path)
        self.max_rows = max(1000, int(max_rows))
        self._lock = threading.Lock()
        self._sub_lock = threading.Lock()
        self._subscribers: Set[Tuple[asyncio.AbstractEventLoop, asyncio.Queue]] = set()
        self._write_count = 0
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS request_logs (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        ts REAL NOT NULL,
                        created_at TEXT NOT NULL,
                        endpoint TEXT NOT NULL,
                        protocol TEXT NOT NULL,
                        model TEXT NOT NULL,
                        account_id TEXT NOT NULL,
                        stream INTEGER NOT NULL DEFAULT 0,
                        status TEXT NOT NULL,
                        status_code INTEGER NOT NULL DEFAULT 200,
                        ttft_ms REAL NOT NULL DEFAULT 0,
                        latency_ms REAL NOT NULL DEFAULT 0,
                        input_tokens INTEGER NOT NULL DEFAULT 0,
                        output_tokens INTEGER NOT NULL DEFAULT 0,
                        cache_read_tokens INTEGER NOT NULL DEFAULT 0,
                        cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
                        total_tokens INTEGER NOT NULL DEFAULT 0,
                        tool_calls_count INTEGER NOT NULL DEFAULT 0,
                        error_message TEXT NOT NULL DEFAULT ''
                    );
                    """
                )
                conn.execute("CREATE INDEX IF NOT EXISTS idx_req_ts ON request_logs(ts DESC);")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_req_model ON request_logs(model);")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_req_account ON request_logs(account_id);")
                conn.commit()
            finally:
                conn.close()

    def subscribe(self) -> Tuple[asyncio.AbstractEventLoop, asyncio.Queue]:
        """注册一个实时日志 SSE 订阅队列。"""
        loop = asyncio.get_running_loop()
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        entry = (loop, q)
        with self._sub_lock:
            self._subscribers.add(entry)
        return entry

    def unsubscribe(self, entry: Tuple[asyncio.AbstractEventLoop, asyncio.Queue]) -> None:
        with self._sub_lock:
            self._subscribers.discard(entry)

    def _broadcast(self, item: Dict[str, Any]) -> None:
        with self._sub_lock:
            subs = list(self._subscribers)
        for loop, q in subs:
            try:
                if loop.is_closed():
                    self.unsubscribe((loop, q))
                    continue

                def _put(queue=q, payload=item):
                    if queue.full():
                        try:
                            queue.get_nowait()
                        except Exception:
                            pass
                    try:
                        queue.put_nowait(payload)
                    except Exception:
                        pass

                loop.call_soon_threadsafe(_put)
            except Exception:
                pass

    def _row_to_item(self, r: Any) -> Dict[str, Any]:
        in_t = int(r["input_tokens"] or 0)
        out_t = int(r["output_tokens"] or 0)
        cr_t = int(r["cache_read_tokens"] or 0)
        cw_t = int(r["cache_creation_tokens"] or 0)
        std_c, act_c, saved_c = estimate_cost_usd(r["model"], in_t, out_t, cr_t, cw_t)
        return {
            "id": int(r["id"]),
            "ts": float(r["ts"]),
            "created_at": r["created_at"],
            "endpoint": r["endpoint"],
            "protocol": r["protocol"],
            "model": r["model"],
            "account_id": r["account_id"],
            "stream": bool(r["stream"]),
            "status": r["status"],
            "status_code": int(r["status_code"]),
            "ttft_ms": float(r["ttft_ms"]),
            "latency_ms": float(r["latency_ms"]),
            "input_tokens": in_t,
            "output_tokens": out_t,
            "cache_read_tokens": cr_t,
            "cache_creation_tokens": cw_t,
            "total_tokens": int(r["total_tokens"] or (in_t + out_t)),
            "cache_hit_rate_percent": round((cr_t / in_t) * 100.0, 1) if in_t > 0 else 0.0,
            "tool_calls_count": int(r["tool_calls_count"] or 0),
            "standard_cost_usd": std_c,
            "actual_cost_usd": act_c,
            "cache_saved_usd": saved_c,
            "error_message": r["error_message"],
        }

    def record(
        self,
        *,
        endpoint: str,
        protocol: str,
        model: str,
        account_id: str,
        stream: bool,
        status: str,
        status_code: int = 200,
        ttft_ms: float = 0.0,
        latency_ms: float = 0.0,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_creation_tokens: int = 0,
        tool_calls_count: int = 0,
        error_message: str = "",
        ts: Optional[float] = None,
    ) -> None:
        """写入一条调用明细并实时广播给所有在线控制台（严格吞掉磁盘异常，绝不影响主请求链路）。"""
        now_ts = float(ts if ts is not None else time.time())
        created_at = datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S")
        in_tok = max(0, int(input_tokens or 0))
        out_tok = max(0, int(output_tokens or 0))
        cr_tok = max(0, int(cache_read_tokens or 0))
        cw_tok = max(0, int(cache_creation_tokens or 0))
        if in_tok < cr_tok + cw_tok:
            in_tok = cr_tok + cw_tok
        tot_tok = in_tok + out_tok
        clean_err = str(error_message or "").strip()[:300]
        clean_status = "ok" if status == "ok" else "error"
        ttft_v = round(max(0.0, float(ttft_ms or 0.0)), 1)
        lat_v = round(max(0.0, float(latency_ms or 0.0)), 1)
        tc_v = max(0, int(tool_calls_count or 0))
        sc_v = int(status_code or 200)

        row_id = 0
        try:
            with self._lock:
                conn = self._connect()
                try:
                    cur = conn.execute(
                        """
                        INSERT INTO request_logs (
                            ts, created_at, endpoint, protocol, model, account_id,
                            stream, status, status_code, ttft_ms, latency_ms,
                            input_tokens, output_tokens, cache_read_tokens,
                            cache_creation_tokens, total_tokens, tool_calls_count,
                            error_message
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            now_ts,
                            created_at,
                            str(endpoint or ""),
                            str(protocol or ""),
                            str(model or ""),
                            str(account_id or ""),
                            1 if stream else 0,
                            clean_status,
                            sc_v,
                            ttft_v,
                            lat_v,
                            in_tok,
                            out_tok,
                            cr_tok,
                            cw_tok,
                            tot_tok,
                            tc_v,
                            clean_err,
                        ),
                    )
                    row_id = int(cur.lastrowid or 0)
                    self._write_count += 1
                    if self._write_count % 200 == 0:
                        conn.execute(
                            """
                            DELETE FROM request_logs
                            WHERE id NOT IN (
                                SELECT id FROM request_logs ORDER BY id DESC LIMIT ?
                            )
                            """,
                            (self.max_rows,),
                        )
                    conn.commit()
                finally:
                    conn.close()
        except Exception:
            pass

        std_c, act_c, saved_c = estimate_cost_usd(model, in_tok, out_tok, cr_tok, cw_tok)
        self._broadcast(
            {
                "id": row_id,
                "ts": now_ts,
                "created_at": created_at,
                "endpoint": str(endpoint or ""),
                "protocol": str(protocol or ""),
                "model": str(model or ""),
                "account_id": str(account_id or ""),
                "stream": bool(stream),
                "status": clean_status,
                "status_code": sc_v,
                "ttft_ms": ttft_v,
                "latency_ms": lat_v,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "cache_read_tokens": cr_tok,
                "cache_creation_tokens": cw_tok,
                "total_tokens": tot_tok,
                "cache_hit_rate_percent": round((cr_tok / in_tok) * 100.0, 1) if in_tok > 0 else 0.0,
                "tool_calls_count": tc_v,
                "standard_cost_usd": std_c,
                "actual_cost_usd": act_c,
                "cache_saved_usd": saved_c,
                "error_message": clean_err,
            }
        )

    def _build_buckets(
        self,
        range_key: str,
        now_ts: float,
        rows: List[sqlite3.Row],
    ) -> List[Dict[str, Any]]:
        if range_key == "1h":
            step, count, fmt = 300, 12, "%H:%M"
        elif range_key == "24h":
            step, count, fmt = 3600, 24, "%H:00"
        elif range_key == "7d":
            step, count, fmt = 86400, 7, "%m-%d"
        elif range_key == "30d":
            step, count, fmt = 86400, 30, "%m-%d"
        else:
            step, count, fmt = 86400, 14, "%m-%d"

        aligned_end = int(now_ts // step) * step + step
        start_ts = aligned_end - step * count
        buckets: List[Dict[str, Any]] = []
        for i in range(count):
            b_ts = start_ts + i * step
            buckets.append(
                {
                    "ts": b_ts,
                    "label": datetime.fromtimestamp(b_ts).strftime(fmt),
                    "requests": 0,
                    "errors": 0,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cache_read_tokens": 0,
                    "cache_creation_tokens": 0,
                }
            )

        for r in rows:
            rts = float(r["ts"])
            if rts < start_ts:
                continue
            idx = int((rts - start_ts) // step)
            if 0 <= idx < count:
                b = buckets[idx]
                b["requests"] += 1
                if r["status"] != "ok":
                    b["errors"] += 1
                b["input_tokens"] += int(r["input_tokens"] or 0)
                b["output_tokens"] += int(r["output_tokens"] or 0)
                b["cache_read_tokens"] += int(r["cache_read_tokens"] or 0)
                b["cache_creation_tokens"] += int(r["cache_creation_tokens"] or 0)
        return buckets

    def get_summary(self, range_key: str = "24h") -> Dict[str, Any]:
        """聚合指定时间窗口内的调用统计、等价成本节省、RPM/TPM、趋势图与模型排行。"""
        rk = range_key if range_key in RANGE_SECONDS else "24h"
        now_ts = time.time()
        window_sec = RANGE_SECONDS[rk]
        since_ts = (now_ts - window_sec) if window_sec is not None else 0.0

        with self._lock:
            conn = self._connect()
            try:
                kpi_row = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_requests,
                        SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS success_requests,
                        SUM(CASE WHEN status != 'ok' THEN 1 ELSE 0 END) AS error_requests,
                        COALESCE(SUM(input_tokens), 0) AS input_tokens,
                        COALESCE(SUM(output_tokens), 0) AS output_tokens,
                        COALESCE(SUM(total_tokens), 0) AS total_tokens,
                        COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
                        COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens,
                        COALESCE(SUM(tool_calls_count), 0) AS tool_calls_count,
                        COALESCE(AVG(CASE WHEN status = 'ok' AND ttft_ms > 0 THEN ttft_ms END), 0) AS avg_ttft_ms,
                        COALESCE(AVG(CASE WHEN status = 'ok' AND latency_ms > 0 THEN latency_ms END), 0) AS avg_latency_ms
                    FROM request_logs
                    WHERE ts >= ?
                    """,
                    (since_ts,),
                ).fetchone()

                perf_row = conn.execute(
                    "SELECT COUNT(*) AS cnt, COALESCE(SUM(total_tokens), 0) AS toks FROM request_logs WHERE ts >= ?",
                    (now_ts - 300.0,),
                ).fetchone()

                model_rows = conn.execute(
                    """
                    SELECT
                        model,
                        protocol,
                        COUNT(*) AS requests,
                        SUM(CASE WHEN status != 'ok' THEN 1 ELSE 0 END) AS errors,
                        COALESCE(SUM(input_tokens), 0) AS input_tokens,
                        COALESCE(SUM(output_tokens), 0) AS output_tokens,
                        COALESCE(SUM(total_tokens), 0) AS total_tokens,
                        COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
                        COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens,
                        COALESCE(AVG(CASE WHEN status = 'ok' AND ttft_ms > 0 THEN ttft_ms END), 0) AS avg_ttft_ms,
                        COALESCE(AVG(CASE WHEN status = 'ok' AND latency_ms > 0 THEN latency_ms END), 0) AS avg_latency_ms
                    FROM request_logs
                    WHERE ts >= ?
                    GROUP BY model
                    ORDER BY total_tokens DESC, requests DESC
                    LIMIT 25
                    """,
                    (since_ts,),
                ).fetchall()

                account_rows = conn.execute(
                    """
                    SELECT
                        account_id,
                        COUNT(*) AS requests,
                        SUM(CASE WHEN status != 'ok' THEN 1 ELSE 0 END) AS errors,
                        COALESCE(SUM(input_tokens), 0) AS input_tokens,
                        COALESCE(SUM(output_tokens), 0) AS output_tokens,
                        COALESCE(SUM(total_tokens), 0) AS total_tokens,
                        COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens
                    FROM request_logs
                    WHERE ts >= ?
                    GROUP BY account_id
                    ORDER BY requests DESC
                    """,
                    (since_ts,),
                ).fetchall()

                endpoint_rows = conn.execute(
                    """
                    SELECT
                        endpoint,
                        COUNT(*) AS requests,
                        SUM(CASE WHEN status != 'ok' THEN 1 ELSE 0 END) AS errors,
                        COALESCE(SUM(total_tokens), 0) AS total_tokens
                    FROM request_logs
                    WHERE ts >= ?
                    GROUP BY endpoint
                    ORDER BY requests DESC
                    """,
                    (since_ts,),
                ).fetchall()

                ts_rows = conn.execute(
                    """
                    SELECT ts, status, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens
                    FROM request_logs
                    WHERE ts >= ?
                    ORDER BY ts ASC
                    """,
                    (since_ts,),
                ).fetchall()
            finally:
                conn.close()

        tot_req = int(kpi_row["total_requests"] or 0)
        ok_req = int(kpi_row["success_requests"] or 0)
        err_req = int(kpi_row["error_requests"] or 0)
        in_tok = int(kpi_row["input_tokens"] or 0)
        out_tok = int(kpi_row["output_tokens"] or 0)
        tot_tok = int(kpi_row["total_tokens"] or 0)
        cr_tok = int(kpi_row["cache_read_tokens"] or 0)
        cw_tok = int(kpi_row["cache_creation_tokens"] or 0)

        succ_rate = round((ok_req / tot_req) * 100.0, 1) if tot_req > 0 else 100.0
        cache_rate = round((cr_tok / in_tok) * 100.0, 1) if in_tok > 0 else 0.0
        rpm_5m = round(float(perf_row["cnt"] or 0) / 5.0, 2)
        tpm_5m = int(round(float(perf_row["toks"] or 0) / 5.0))

        total_std_usd = 0.0
        total_act_usd = 0.0
        total_saved_usd = 0.0

        by_model = []
        for r in model_rows:
            m_in = int(r["input_tokens"] or 0)
            m_out = int(r["output_tokens"] or 0)
            m_cr = int(r["cache_read_tokens"] or 0)
            m_cw = int(r["cache_creation_tokens"] or 0)
            m_std, m_act, m_sav = estimate_cost_usd(r["model"], m_in, m_out, m_cr, m_cw)
            total_std_usd += m_std
            total_act_usd += m_act
            total_saved_usd += m_sav
            by_model.append(
                {
                    "model": r["model"],
                    "protocol": r["protocol"],
                    "requests": int(r["requests"] or 0),
                    "errors": int(r["errors"] or 0),
                    "input_tokens": m_in,
                    "output_tokens": m_out,
                    "total_tokens": int(r["total_tokens"] or 0),
                    "cache_read_tokens": m_cr,
                    "cache_hit_rate_percent": round((m_cr / m_in) * 100.0, 1) if m_in > 0 else 0.0,
                    "avg_ttft_ms": round(float(r["avg_ttft_ms"] or 0.0), 1),
                    "avg_latency_ms": round(float(r["avg_latency_ms"] or 0.0), 1),
                    "standard_cost_usd": round(m_std, 4),
                    "actual_cost_usd": round(m_act, 4),
                    "cache_saved_usd": round(m_sav, 4),
                }
            )

        by_account = []
        for r in account_rows:
            a_in = int(r["input_tokens"] or 0)
            a_cr = int(r["cache_read_tokens"] or 0)
            by_account.append(
                {
                    "account_id": r["account_id"],
                    "requests": int(r["requests"] or 0),
                    "errors": int(r["errors"] or 0),
                    "input_tokens": a_in,
                    "output_tokens": int(r["output_tokens"] or 0),
                    "total_tokens": int(r["total_tokens"] or 0),
                    "cache_read_tokens": a_cr,
                    "cache_hit_rate_percent": round((a_cr / a_in) * 100.0, 1) if a_in > 0 else 0.0,
                }
            )

        by_endpoint = [
            {
                "endpoint": r["endpoint"],
                "requests": int(r["requests"] or 0),
                "errors": int(r["errors"] or 0),
                "total_tokens": int(r["total_tokens"] or 0),
            }
            for r in endpoint_rows
        ]

        return {
            "range": rk,
            "kpi": {
                "total_requests": tot_req,
                "success_requests": ok_req,
                "error_requests": err_req,
                "success_rate_percent": succ_rate,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "total_tokens": tot_tok,
                "cache_read_tokens": cr_tok,
                "cache_creation_tokens": cw_tok,
                "cache_hit_rate_percent": cache_rate,
                "tool_calls_count": int(kpi_row["tool_calls_count"] or 0),
                "avg_ttft_ms": round(float(kpi_row["avg_ttft_ms"] or 0.0), 1),
                "avg_latency_ms": round(float(kpi_row["avg_latency_ms"] or 0.0), 1),
                "rpm_last_5m": rpm_5m,
                "tpm_last_5m": tpm_5m,
                "standard_cost_usd": round(total_std_usd, 4),
                "actual_cost_usd": round(total_act_usd, 4),
                "cache_saved_usd": round(total_saved_usd, 4),
            },
            "timeseries": self._build_buckets(rk, now_ts, ts_rows),
            "by_model": by_model,
            "by_account": by_account,
            "by_endpoint": by_endpoint,
        }

    def list_logs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        model: str = "",
        status: str = "",
        account_id: str = "",
        endpoint: str = "",
    ) -> Dict[str, Any]:
        """分页筛选查询历史请求明细。"""
        lim = max(1, min(200, int(limit or 50)))
        off = max(0, int(offset or 0))
        where: List[str] = []
        params: List[Any] = []

        if model:
            where.append("LOWER(model) LIKE ?")
            params.append(f"%{model.strip().lower()}%")
        if status in ("ok", "error"):
            where.append("status = ?")
            params.append(status)
        if account_id:
            where.append("account_id = ?")
            params.append(account_id.strip())
        if endpoint:
            where.append("endpoint = ?")
            params.append(endpoint.strip())

        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        with self._lock:
            conn = self._connect()
            try:
                total = int(
                    conn.execute(f"SELECT COUNT(*) FROM request_logs {where_sql}", params).fetchone()[0]
                )
                rows = conn.execute(
                    f"""
                    SELECT *
                    FROM request_logs
                    {where_sql}
                    ORDER BY id DESC
                    LIMIT ? OFFSET ?
                    """,
                    params + [lim, off],
                ).fetchall()
            finally:
                conn.close()

        return {"total": total, "limit": lim, "offset": off, "items": [self._row_to_item(r) for r in rows]}

    def clear_logs(self) -> int:
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute("DELETE FROM request_logs")
                conn.commit()
                return int(cur.rowcount or 0)
            finally:
                conn.close()


_usage_stores: Dict[str, UsageStore] = {}


def get_usage_store(db_path: str = "results/usage.db") -> UsageStore:
    key = str(Path(db_path).resolve())
    if key not in _usage_stores:
        _usage_stores[key] = UsageStore(db_path=db_path)
    return _usage_stores[key]
