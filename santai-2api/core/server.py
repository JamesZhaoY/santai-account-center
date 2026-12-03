"""FastAPI 核心服务与通用多协议路由挂载。

提供标准的 OpenAI / Anthropic / Responses 兼容接口与内置运维控制台：
- GET  /                         内置单屏 Zinc/Linear 深浅双主题控制台 (web/console.html)
- GET  /health · /admin/*        账号池热运维、SQLite 统计、SSE 实时流、模型探针、黑匣子、热配置
- GET  /v1/models
- POST /v1/chat/completions      OpenAI Chat (流式/非流式、原生或提示词工具调用、401 自动换票)
- POST /v1/messages              Anthropic Messages (思考流、工具调用、用量与 401 换票)
- POST /v1/responses             OpenAI Responses (扁平 tools、function_call、reasoning 与 cached_tokens)
- POST /v1/images/generations · /v1/images/tasks · /v1/media/{filename}
"""

from __future__ import annotations

import asyncio
import hmac
import json
import shutil as _shutil
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import Depends, FastAPI, HTTPException, Header, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse

from core.adapter import BaseToApiAdapter
from core.async_task import get_task_store
from core.blackbox import dump_error
from core.context_window import compress_context
from core.function_call import (
    ToolStreamFilter,
    extract_tool_calls_from_text,
    inject_tools_into_request,
    tool_names_of,
)
from core.locks import atomic_write_text_safe, interprocess_file_lock
from core.model_router import ModelRouter
from core.openai_schema import (
    AnthropicMessagesRequest,
    ChatCompletionRequest,
    ChatMessage,
    ImageGenerationRequest,
    ModelItem,
    ModelList,
    ResponsesRequest,
)
from core.pool import Account, AccountPool
from core.proxy import get_proxy_manager
from core.sse import (
    ANTHROPIC_PING,
    format_openai_chunk,
    format_responses_envelope,
    format_responses_event,
    sse_done,
    with_heartbeat,
)
from core.sticky_session import StickySessionStore, derive_session_identity
from core.token_counter import estimate_messages_tokens, estimate_tokens, estimate_usage
from core.usage_store import get_usage_store


def create_app(
    config: Dict[str, Any],
    adapter: BaseToApiAdapter,
    pool: AccountPool,
) -> FastAPI:
    """创建并装配通用 2API FastAPI 应用实例。"""
    app = FastAPI(
        title="2API Universal Gateway",
        description="OpenAI, Anthropic & Responses Compatible Web-to-API Gateway with Live Console",
        version="2.0.0",
    )

    cors_origins = config.get("server", {}).get("cors_origins", ["*"])
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    auth_state = {"api_key": str(config.get("server", {}).get("api_key", "") or "").strip()}
    heartbeat_interval = float(config.get("server", {}).get("heartbeat_interval", 15))
    default_model = config.get("provider", {}).get("default_model")

    model_mapping = config.get("model_mapping", {})
    model_fallbacks = config.get("model_fallbacks", {})
    model_router = ModelRouter(mapping=model_mapping, fallbacks=model_fallbacks, default_model=default_model)

    supports_native_tools = bool(getattr(adapter, "supports_native_tools", False))
    errors_root = Path(config.get("server", {}).get("errors_dir", "results/errors"))
    config_file_path = Path(config.get("server", {}).get("config_file", "config.json"))
    usage_store = get_usage_store(config.get("server", {}).get("usage_db_file", "results/usage.db"))
    console_html_path = Path(__file__).resolve().parent.parent / "web" / "console.html"
    sticky_store = StickySessionStore(
        ttl_seconds=int(config.get("pool", {}).get("sticky_session_ttl", 3600)),
        max_entries=int(config.get("pool", {}).get("sticky_session_max", 4096)),
    )

    async def acquire_account_for_request(
        raw_request: Request,
        body_dict: Dict[str, Any],
        model_id: str,
    ) -> Optional[Account]:
        """按会话指纹执行粘性选号（多号池下稳住 Prompt Cache），首选不可用时自动平滑回落。"""
        use_sticky = bool(config.get("pool", {}).get("sticky_session", True)) and adapter.is_account_required
        if not use_sticky:
            return await pool.get_account(is_required=adapter.is_account_required)
        session_hash, stable_uuid = derive_session_identity(dict(raw_request.headers), body_dict, model_id)
        entry = sticky_store.get(session_hash, model_id)
        account = await pool.get_account(
            is_required=adapter.is_account_required,
            preferred_account_id=(entry.account_id if entry else None),
        )
        if account and account.id != "anonymous_user":
            up_sid = entry.upstream_session_id if (entry and entry.account_id == account.id) else stable_uuid
            sticky_store.bind(session_hash, model_id, account.id, up_sid)
        return account

    async def verify_api_key(
        authorization: Optional[str] = Header(None),
        x_api_key: Optional[str] = Header(None),
        api_key: Optional[str] = None,
    ):
        """鉴权依赖项（支持运行时热轮换 api_key）。兼容 Bearer、x-api-key 与 SSE 查询参数。"""
        current_key = auth_state["api_key"]
        if not current_key:
            return True
        candidates = []
        if authorization:
            parts = authorization.split()
            candidates.append(parts[1] if len(parts) == 2 and parts[0].lower() == "bearer" else authorization)
        if x_api_key:
            candidates.append(x_api_key)
        if api_key:
            candidates.append(api_key)
        if not candidates:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"error": {"message": "Missing Authorization header", "type": "auth_error"}},
            )
        if not any(hmac.compare_digest(c.encode(), current_key.encode()) for c in candidates):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"error": {"message": "Invalid API Key", "type": "auth_error"}},
            )
        return True

    def is_unauthorized(error: Exception) -> bool:
        """优先按状态码判断；仅适配器抛出普通异常时退回文本匹配。"""
        status_code = getattr(error, "status_code", None)
        if status_code is not None:
            return status_code == 401
        return "401" in str(error) or "unauthorized" in str(error).lower()

    def report_failure(account: Account, error: Exception, request_data: Dict[str, Any]):
        """429 进入限流冷却；400/404/422 或 no_cooldown=True（内容空流/模型拒答）绝不冷却健康账号；其余上游故障短冷却并固化黑匣子。"""
        status_code = getattr(error, "status_code", None)
        if getattr(error, "no_cooldown", False):
            pass
        elif status_code == 429:
            pool.report_429(account)
        elif status_code in (400, 404, 422):
            pass
        else:
            pool.report_error(account, is_fatal=False)
        dump_error(
            provider_name=adapter.name,
            account_id=account.id,
            error=error,
            request_data=request_data,
            upstream_response_text=getattr(error, "body", None),
            status_code=status_code,
            errors_dir=str(errors_root),
        )

    def build_upstream_http_exception(error: Exception, anthropic_style: bool = False) -> HTTPException:
        """透传上游 400/404/422 真实状态码与错误正文；其余故障返回 502。"""
        sc = getattr(error, "status_code", None)
        body_snip = str(getattr(error, "body", "") or "").strip()[:500]
        msg = f"{error}: {body_snip}" if body_snip else f"Upstream error: {error}"
        http_code = sc if sc in (400, 404, 422) else status.HTTP_502_BAD_GATEWAY
        if anthropic_style:
            err_type = "invalid_request_error" if http_code == 400 else "api_error"
            return HTTPException(status_code=http_code, detail={"type": "error", "error": {"type": err_type, "message": msg}})
        err_type = "invalid_request_error" if http_code == 400 else "upstream_error"
        return HTTPException(status_code=http_code, detail={"error": {"message": msg, "type": err_type}})

    async def resolve_requested_model(requested_model: str) -> str:
        try:
            available_models = await adapter.list_models()
        except Exception:
            available_models = []
        return model_router.resolve_model(requested_model, available_models=available_models)

    def _log_usage(
        *,
        endpoint: str,
        model: str,
        account_id: str,
        stream: bool,
        ok: bool,
        t_start: float,
        first_tok_at: Optional[float] = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cache_read_tokens: int = 0,
        cache_creation_tokens: int = 0,
        tool_calls_count: int = 0,
        status_code: int = 200,
        error: Optional[Exception] = None,
    ) -> None:
        lat_ms = (time.perf_counter() - t_start) * 1000.0
        ttft_ms = ((first_tok_at - t_start) * 1000.0) if first_tok_at is not None else lat_ms
        err_msg = ""
        if not ok and error is not None:
            sc = getattr(error, "status_code", None)
            if sc:
                status_code = int(sc)
            elif status_code == 200:
                status_code = 502
            body_snip = str(getattr(error, "body", "") or "").strip()[:220]
            err_msg = f"{error}: {body_snip}" if body_snip else str(error)
        usage_store.record(
            endpoint=endpoint,
            protocol=adapter.name,
            model=model,
            account_id=account_id,
            stream=stream,
            status="ok" if ok else "error",
            status_code=status_code,
            ttft_ms=ttft_ms,
            latency_ms=lat_ms,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_creation_tokens=cache_creation_tokens,
            tool_calls_count=tool_calls_count,
            error_message=err_msg,
        )

    # 1. 内置单屏 Web 控制台与 UI 元信息（挂在 /gw/，根路径留给登记控制台）
    @app.get("/gw")
    @app.get("/gw/")
    async def web_console():
        if console_html_path.is_file():
            return FileResponse(console_html_path, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})
        return HTMLResponse(f"<h1>{adapter.name} 2API Gateway</h1><p>API is running. Visit /health or /v1/models.</p>")

    @app.get("/api/ui-meta")
    async def ui_meta():
        return {
            "auth_required": bool(auth_state["api_key"]),
            "provider": adapter.name,
            "version": app.version,
        }

    # 2. 健康检查与账号池 / 配置摘要
    @app.get("/health")
    async def health():
        health_info = await adapter.check_health()
        pool_stats = pool.get_stats()
        return {
            "status": "healthy",
            "provider": adapter.name,
            "provider_health": health_info,
            "pool": {
                "total": pool_stats["total"],
                "available": pool_stats["available"],
                "cooling_down": pool_stats["cooling_down"],
                "dead": pool_stats["dead"],
            },
        }

    @app.get("/admin/pool", dependencies=[Depends(verify_api_key)])
    async def admin_pool():
        stats = pool.get_stats()
        stats["sticky_sessions"] = sticky_store.stats()
        return stats

    @app.get("/admin/config/summary", dependencies=[Depends(verify_api_key)])
    async def admin_config_summary():
        models = await adapter.list_models()
        return {
            "server": {
                "port": int(config.get("server", {}).get("port", 8000)),
                "auth_enabled": bool(auth_state["api_key"]),
                "max_context_chars": int(config.get("server", {}).get("max_context_chars", 8000)),
            },
            "provider": {
                "name": adapter.name,
                "default_model": default_model or (models[0] if models else "default"),
                "is_account_required": bool(adapter.is_account_required),
                "supports_native_tools": supports_native_tools,
            },
            "proxy": {
                "mode": config.get("proxy", {}).get("mode", "direct"),
                "custom_url": config.get("proxy", {}).get("custom_url", ""),
            },
            "models": [{"id": m, "owned_by": adapter.name} for m in models],
        }

    # 2.1 账号池运行时热运维
    @app.post("/admin/accounts", dependencies=[Depends(verify_api_key)])
    async def admin_add_account(request: Request):
        body = await request.json()
        raw_token = str(body.get("token") or "").strip()
        if not raw_token:
            raise HTTPException(status_code=400, detail={"error": {"message": "凭据 token 不能为空"}})
        email = str(body.get("email") or "").strip()
        password = str(body.get("password") or "").strip()
        acc = pool.add_account_runtime(token=raw_token, email=email, password=password, persist=True)
        return {"ok": True, "account_id": acc.id, "pool": pool.get_stats()}

    @app.post("/admin/accounts/reload", dependencies=[Depends(verify_api_key)])
    async def admin_reload_accounts():
        count = pool.load_accounts()
        return {"ok": True, "count": count, "pool": pool.get_stats()}

    @app.post("/admin/accounts/{account_id:path}/reset", dependencies=[Depends(verify_api_key)])
    async def admin_reset_account(account_id: str):
        if not pool.reset_account_status(account_id):
            raise HTTPException(status_code=404, detail={"error": {"message": f"未找到账号: {account_id}"}})
        return {"ok": True, "account_id": account_id, "pool": pool.get_stats()}

    @app.post("/admin/accounts/{account_id:path}/status", dependencies=[Depends(verify_api_key)])
    async def admin_set_account_status(account_id: str, request: Request):
        """运行时设置账号状态：供额度轮转把耗尽额度的账号置为冷却。"""
        try:
            body = await request.json()
        except Exception:
            body = {}
        status = str((body or {}).get("status") or "").strip()
        if status not in ("active", "cooling_down", "dead"):
            raise HTTPException(status_code=400, detail={"error": {"message": "status 必须是 active / cooling_down / dead"}})
        try:
            cooldown = int((body or {}).get("cooldown_seconds") or 0)
        except Exception:
            cooldown = 0
        extra: Dict[str, Any] = {}
        if "quota_exhausted" in (body or {}):
            extra["quota_exhausted"] = bool((body or {}).get("quota_exhausted"))
        if not pool.set_account_status(account_id, status, cooldown, extra or None):
            raise HTTPException(status_code=404, detail={"error": {"message": f"未找到账号: {account_id}"}})
        return {"ok": True, "account_id": account_id, "pool": pool.get_stats()}

    @app.post("/admin/accounts/{account_id:path}/test", dependencies=[Depends(verify_api_key)])
    async def admin_test_account(account_id: str, request: Request):
        """对指定账号发起一次轻量实测探活，返回延迟与回显。"""
        target = next((a for a in pool.accounts if a.id == account_id), None)
        if not target:
            raise HTTPException(status_code=404, detail={"error": {"message": f"未找到账号: {account_id}"}})
        try:
            body = await request.json()
        except Exception:
            body = {}
        avail = await adapter.list_models()
        fallback_m = default_model or (avail[0] if avail else "default")
        model_id = await resolve_requested_model(str((body or {}).get("model") or fallback_m).strip())
        test_req = ChatCompletionRequest(
            model=model_id,
            messages=[ChatMessage(role="user", content="Reply OK")],
            max_tokens=32,
            stream=False,
        )
        t0 = time.perf_counter()
        try:
            async with pool.session_slot(target):
                resp = await adapter.chat_completion(test_req, target)
                pool.report_success(target)
            lat = round((time.perf_counter() - t0) * 1000.0, 1)
            reply = (resp.choices[0].message.content if resp.choices and resp.choices[0].message else "").strip()[:120]
            det = resp.usage.prompt_tokens_details or {}
            _log_usage(
                endpoint="/v1/chat/completions",
                model=model_id,
                account_id=target.id,
                stream=False,
                ok=True,
                t_start=t0,
                input_tokens=resp.usage.prompt_tokens,
                output_tokens=resp.usage.completion_tokens,
                cache_read_tokens=int(det.get("cached_tokens") or 0),
            )
            return {"ok": True, "account_id": target.id, "model": model_id, "latency_ms": lat, "reply": reply}
        except Exception as exc:
            lat = round((time.perf_counter() - t0) * 1000.0, 1)
            _log_usage(
                endpoint="/v1/chat/completions",
                model=model_id,
                account_id=target.id,
                stream=False,
                ok=False,
                t_start=t0,
                error=exc,
            )
            body_snip = str(getattr(exc, "body", "") or "").strip()[:220]
            return {"ok": False, "account_id": target.id, "model": model_id, "latency_ms": lat, "error": f"{exc}: {body_snip}" if body_snip else str(exc)}

    @app.post("/admin/accounts/{account_id:path}/refresh", dependencies=[Depends(verify_api_key)])
    async def admin_refresh_account(account_id: str):
        """手动触发指定账号的 refresh_account 换票并持久化回写。"""
        target = next((a for a in pool.accounts if a.id == account_id), None)
        if not target:
            raise HTTPException(status_code=404, detail={"error": {"message": f"未找到账号: {account_id}"}})
        if not await adapter.refresh_account(target):
            raise HTTPException(status_code=400, detail={"error": {"message": "换票失败：当前适配器不支持换票或凭据无效"}})
        pool.update_account_token(target, target.token)
        return {"ok": True, "account_id": target.id, "pool": pool.get_stats()}

    @app.delete("/admin/accounts/{account_id:path}", dependencies=[Depends(verify_api_key)])
    async def admin_delete_account(account_id: str):
        if not pool.remove_account_runtime(account_id, persist=True):
            raise HTTPException(status_code=404, detail={"error": {"message": f"未找到账号: {account_id}"}})
        return {"ok": True, "removed": account_id, "pool": pool.get_stats()}

    # 2.2 调用统计、等价成本与 SSE 实时推送流
    @app.get("/admin/usage/summary", dependencies=[Depends(verify_api_key)])
    async def admin_usage_summary(range: str = "24h"):
        return usage_store.get_summary(range_key=range)

    @app.get("/admin/usage/logs", dependencies=[Depends(verify_api_key)])
    async def admin_usage_logs(
        limit: int = 50,
        offset: int = 0,
        model: str = "",
        status: str = "",
        account_id: str = "",
        endpoint: str = "",
    ):
        return usage_store.list_logs(
            limit=limit,
            offset=offset,
            model=model,
            status=status,
            account_id=account_id,
            endpoint=endpoint,
        )

    @app.post("/admin/usage/clear", dependencies=[Depends(verify_api_key)])
    async def admin_usage_clear():
        return {"ok": True, "deleted": usage_store.clear_logs()}

    @app.get("/admin/usage/stream", dependencies=[Depends(verify_api_key)])
    async def admin_usage_stream(request: Request):
        """SSE 实时调用日志流：每完成一条 API 请求立即推送给在线控制台。"""
        sub = usage_store.subscribe()
        _, q = sub

        async def _gen():
            try:
                yield 'event: connected\ndata: {"ok":true}\n\n'
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(q.get(), timeout=15.0)
                        yield f"event: usage\ndata: {json.dumps(item, ensure_ascii=False)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": ping\n\n"
            finally:
                usage_store.unsubscribe(sub)

        return StreamingResponse(
            _gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    # 2.3 单模型连通探针
    @app.post("/admin/models/probe", dependencies=[Depends(verify_api_key)])
    async def admin_probe_model(request: Request):
        body = await request.json()
        req_model = str(body.get("model") or "").strip()
        if not req_model:
            raise HTTPException(status_code=400, detail={"error": {"message": "请指定 model"}})
        resolved = await resolve_requested_model(req_model)
        account = await pool.get_account(is_required=adapter.is_account_required)
        if not account:
            raise HTTPException(status_code=503, detail={"error": {"message": "当前无可用账号"}})
        test_req = ChatCompletionRequest(
            model=resolved,
            messages=[ChatMessage(role="user", content="Reply OK")],
            max_tokens=64,
            stream=False,
        )
        t0 = time.perf_counter()
        try:
            async with pool.session_slot(account):
                resp = await adapter.chat_completion(test_req, account)
                pool.report_success(account)
            lat = round((time.perf_counter() - t0) * 1000.0, 1)
            reply = (resp.choices[0].message.content if resp.choices and resp.choices[0].message else "").strip()[:120]
            det = resp.usage.prompt_tokens_details or {}
            _log_usage(
                endpoint="/v1/chat/completions",
                model=resolved,
                account_id=account.id,
                stream=False,
                ok=True,
                t_start=t0,
                input_tokens=resp.usage.prompt_tokens,
                output_tokens=resp.usage.completion_tokens,
                cache_read_tokens=int(det.get("cached_tokens") or 0),
            )
            return {"ok": True, "model": resolved, "account_id": account.id, "latency_ms": lat, "reply": reply}
        except Exception as exc:
            lat = round((time.perf_counter() - t0) * 1000.0, 1)
            _log_usage(
                endpoint="/v1/chat/completions",
                model=resolved,
                account_id=account.id,
                stream=False,
                ok=False,
                t_start=t0,
                error=exc,
            )
            body_snip = str(getattr(exc, "body", "") or "").strip()[:220]
            return {"ok": False, "model": resolved, "account_id": account.id, "latency_ms": lat, "error": f"{exc}: {body_snip}" if body_snip else str(exc)}

    # 2.4 故障黑匣子在线查看器 (/admin/errors)
    @app.get("/admin/errors", dependencies=[Depends(verify_api_key)])
    async def admin_list_errors(limit: int = 40):
        lim = max(1, min(100, int(limit or 40)))
        if not errors_root.is_dir():
            return {"count": 0, "items": []}
        dirs = sorted([d for d in errors_root.iterdir() if d.is_dir()], key=lambda p: p.name, reverse=True)
        items = []
        for d in dirs[:lim]:
            ej = d / "error.json"
            if not ej.is_file():
                continue
            try:
                data = json.loads(ej.read_text(encoding="utf-8", errors="ignore"))
                req_d = data.get("request_data") if isinstance(data.get("request_data"), dict) else {}
                items.append(
                    {
                        "id": d.name,
                        "timestamp": data.get("timestamp") or d.name[:15],
                        "provider": data.get("provider") or adapter.name,
                        "account_id": data.get("account_id") or "",
                        "status_code": data.get("status_code"),
                        "error_type": data.get("error_type") or "",
                        "error_message": str(data.get("error_message") or "")[:200],
                        "model": req_d.get("model") or "",
                        "has_raw": (d / "upstream_raw.txt").is_file(),
                    }
                )
            except Exception:
                continue
        return {"count": len(dirs), "items": items}

    @app.get("/admin/errors/{error_id}", dependencies=[Depends(verify_api_key)])
    async def admin_error_detail(error_id: str):
        safe_id = Path(error_id).name
        target_dir = errors_root / safe_id
        if not target_dir.is_dir():
            raise HTTPException(status_code=404, detail={"error": {"message": "黑匣子记录不存在"}})
        ej = target_dir / "error.json"
        raw_f = target_dir / "upstream_raw.txt"
        detail: Dict[str, Any] = {"id": safe_id, "error_json": None, "upstream_raw": ""}
        if ej.is_file():
            try:
                detail["error_json"] = json.loads(ej.read_text(encoding="utf-8", errors="ignore"))
            except Exception:
                detail["error_json"] = {"raw": ej.read_text(encoding="utf-8", errors="ignore")[:4000]}
        if raw_f.is_file():
            detail["upstream_raw"] = raw_f.read_text(encoding="utf-8", errors="ignore")[:8000]
        return detail

    @app.post("/admin/errors/clear", dependencies=[Depends(verify_api_key)])
    async def admin_clear_errors():
        removed = 0
        if errors_root.is_dir():
            for d in list(errors_root.iterdir()):
                if d.is_dir():
                    try:
                        _shutil.rmtree(d)
                        removed += 1
                    except Exception:
                        pass
        return {"ok": True, "removed": removed}

    # 2.5 热生效网关配置中心 (/admin/settings)
    @app.get("/admin/settings", dependencies=[Depends(verify_api_key)])
    async def admin_get_settings():
        return {
            "server": {
                "api_key_set": bool(auth_state["api_key"]),
                "max_context_chars": int(config.get("server", {}).get("max_context_chars", 8000)),
                "heartbeat_interval": float(config.get("server", {}).get("heartbeat_interval", 15)),
            },
            "proxy": {
                "mode": config.get("proxy", {}).get("mode", "direct"),
                "custom_url": config.get("proxy", {}).get("custom_url", ""),
            },
            "pool": {
                "strategy": config.get("pool", {}).get("strategy", pool.strategy),
                "max_in_flight_per_account": int(config.get("pool", {}).get("max_in_flight_per_account", pool.max_in_flight_per_account)),
                "cooldown_on_429": int(config.get("pool", {}).get("cooldown_on_429", pool.cooldown_on_429)),
                "cooldown_on_error": int(config.get("pool", {}).get("cooldown_on_error", pool.cooldown_on_error)),
            },
            "model_mapping": dict(config.get("model_mapping", {})),
        }

    @app.post("/admin/settings", dependencies=[Depends(verify_api_key)])
    async def admin_update_settings(request: Request):
        body = await request.json()
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail={"error": {"message": "请求体必须为 JSON 对象"}})

        srv_in = body.get("server") or {}
        if "api_key" in srv_in and srv_in["api_key"] is not None:
            new_key = str(srv_in["api_key"]).strip()
            config.setdefault("server", {})["api_key"] = new_key
            auth_state["api_key"] = new_key
        if "max_context_chars" in srv_in:
            config.setdefault("server", {})["max_context_chars"] = max(0, int(srv_in["max_context_chars"] or 0))

        px_in = body.get("proxy") or {}
        if px_in:
            p_mode = str(px_in.get("mode") or config.get("proxy", {}).get("mode", "direct")).strip().lower()
            if p_mode not in ("direct", "custom", "pool", "sticky"):
                raise HTTPException(status_code=400, detail={"error": {"message": f"不支持的代理模式: {p_mode}"}})
            config.setdefault("proxy", {})["mode"] = p_mode
            if "custom_url" in px_in:
                config["proxy"]["custom_url"] = str(px_in["custom_url"] or "").strip()
            pm = get_proxy_manager(config)
            for acc in pool.accounts:
                acc.assigned_proxy = pm.get_proxy_for_account(acc.id) if pool.sticky_proxy else None

        pool_in = body.get("pool") or {}
        if pool_in:
            if "strategy" in pool_in and pool_in["strategy"] in ("least_inflight", "round_robin", "least_used", "random"):
                config.setdefault("pool", {})["strategy"] = pool_in["strategy"]
                pool.strategy = pool_in["strategy"]
            if "max_in_flight_per_account" in pool_in:
                mif = max(0, int(pool_in["max_in_flight_per_account"] or 0))
                config.setdefault("pool", {})["max_in_flight_per_account"] = mif
                pool.max_in_flight_per_account = mif
                for acc in pool.accounts:
                    acc.max_in_flight = mif
            if "cooldown_on_429" in pool_in:
                cd429 = max(5, int(pool_in["cooldown_on_429"] or 120))
                config.setdefault("pool", {})["cooldown_on_429"] = cd429
                pool.cooldown_on_429 = cd429
            if "cooldown_on_error" in pool_in:
                cde = max(5, int(pool_in["cooldown_on_error"] or 30))
                config.setdefault("pool", {})["cooldown_on_error"] = cde
                pool.cooldown_on_error = cde

        if "model_mapping" in body and isinstance(body["model_mapping"], dict):
            clean_map = {str(k).strip(): str(v).strip() for k, v in body["model_mapping"].items() if str(k).strip() and str(v).strip()}
            config["model_mapping"] = clean_map
            model_router.mapping = clean_map

        try:
            persisted = dict(config)
            if isinstance(persisted.get("server"), dict):
                persisted["server"] = {
                    k: v
                    for k, v in persisted["server"].items()
                    if k not in ("config_file", "usage_db_file", "errors_dir", "tasks_file", "media_dir")
                }
            payload_text = json.dumps(persisted, ensure_ascii=False, indent=2) + "\n"
            with interprocess_file_lock(config_file_path):
                atomic_write_text_safe(config_file_path, payload_text)
        except Exception:
            pass

        return {"ok": True, "auth_enabled": bool(auth_state["api_key"])}

    # 3. 模型列表 (/v1/models)
    @app.get("/v1/models", dependencies=[Depends(verify_api_key)])
    async def list_models():
        models = await adapter.list_models()
        return ModelList(data=[ModelItem(id=m) for m in models])

    # 4. OpenAI 核心对话补全 (/v1/chat/completions)
    @app.post("/v1/chat/completions", dependencies=[Depends(verify_api_key)])
    async def chat_completions(req: ChatCompletionRequest, raw_request: Request):
        req.model = await resolve_requested_model(req.model)
        prompt_tokens = estimate_messages_tokens(req.messages)

        # max_context_chars <= 0 时关闭破坏 Prompt Cache 的滑窗截断
        max_chars = int(config.get("server", {}).get("max_context_chars", 8000))
        if max_chars > 0:
            req.messages = compress_context(req.messages, max_total_chars=max_chars)

        use_prompt_tools = bool(req.tools) and not supports_native_tools
        allowed_tool_names = tool_names_of(req.tools) if use_prompt_tools else set()
        if use_prompt_tools:
            req = inject_tools_into_request(req)

        account = await acquire_account_for_request(raw_request, req.model_dump(), req.model)
        if not account:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"error": {"message": "All accounts in pool are exhausted or cooling down", "type": "pool_exhausted"}},
            )

        t_req_start = time.perf_counter()

        if req.stream:
            chunk_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
            need_emit_usage = bool(req.stream_options and req.stream_options.include_usage)
            collected_deltas: list[str] = []

            async def event_generator():
                has_content = False
                done_emitted = False
                usage_emitted = False
                first_tok_at: Optional[float] = None
                seen_tc_ids: set = set()
                stream_usage: Dict[str, int] = {"in": 0, "out": 0, "cr": 0, "cw": 0}
                async with pool.session_slot(account):
                    try:
                        async for chunk in adapter.stream_chat_completion(req, account):
                            is_delta = '"content"' in chunk or '"tool_calls"' in chunk or '"reasoning_content"' in chunk
                            if is_delta:
                                has_content = True
                                if first_tok_at is None:
                                    first_tok_at = time.perf_counter()

                            if chunk.strip() == "data: [DONE]":
                                done_emitted = True
                                if need_emit_usage and not usage_emitted:
                                    usage_info = estimate_usage(prompt_tokens, "".join(collected_deltas))
                                    yield format_openai_chunk(chunk_id=chunk_id, model=req.model, usage=usage_info)
                                    usage_emitted = True
                                yield chunk
                                continue

                            if chunk.startswith("data: "):
                                p_str = chunk[6:].strip()
                                if p_str and p_str != "[DONE]":
                                    try:
                                        p_json = json.loads(p_str)
                                        u_obj = p_json.get("usage")
                                        if isinstance(u_obj, dict):
                                            usage_emitted = True
                                            det = u_obj.get("prompt_tokens_details") or {}
                                            stream_usage["in"] = max(stream_usage["in"], int(u_obj.get("prompt_tokens") or 0))
                                            stream_usage["out"] = max(stream_usage["out"], int(u_obj.get("completion_tokens") or 0))
                                            stream_usage["cr"] = max(stream_usage["cr"], int(det.get("cached_tokens") or 0))
                                            stream_usage["cw"] = max(stream_usage["cw"], int(det.get("cache_creation_tokens") or 0))
                                        choices = p_json.get("choices", [])
                                        if choices and "delta" in choices[0]:
                                            delta = choices[0]["delta"]
                                            c_text = delta.get("content")
                                            if c_text:
                                                collected_deltas.append(c_text)
                                            for tc in delta.get("tool_calls") or []:
                                                if isinstance(tc, dict):
                                                    seen_tc_ids.add(tc.get("id") or f"idx_{tc.get('index', 0)}")
                                    except Exception:
                                        pass
                            yield chunk

                        if need_emit_usage and not usage_emitted:
                            usage_info = estimate_usage(prompt_tokens, "".join(collected_deltas))
                            yield format_openai_chunk(chunk_id=chunk_id, model=req.model, usage=usage_info)
                            usage_emitted = True
                        if not done_emitted:
                            yield sse_done()

                        pool.report_success(account)
                        est_out = estimate_tokens("".join(collected_deltas)) if collected_deltas else 0
                        _log_usage(
                            endpoint="/v1/chat/completions",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=True,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            input_tokens=stream_usage["in"] or prompt_tokens,
                            output_tokens=stream_usage["out"] or est_out,
                            cache_read_tokens=stream_usage["cr"],
                            cache_creation_tokens=stream_usage["cw"],
                            tool_calls_count=len(seen_tc_ids),
                        )
                    except Exception as e:
                        if not has_content and is_unauthorized(e) and await adapter.refresh_account(account):
                            try:
                                pool.update_account_token(account, account.token)
                                async for chunk in adapter.stream_chat_completion(req, account):
                                    if first_tok_at is None and ('"content"' in chunk or '"tool_calls"' in chunk):
                                        first_tok_at = time.perf_counter()
                                    yield chunk
                                pool.report_success(account)
                                _log_usage(
                                    endpoint="/v1/chat/completions",
                                    model=req.model,
                                    account_id=account.id,
                                    stream=True,
                                    ok=True,
                                    t_start=t_req_start,
                                    first_tok_at=first_tok_at,
                                    input_tokens=prompt_tokens,
                                )
                                return
                            except Exception as retry_e:
                                e = retry_e

                        report_failure(account, e, req.model_dump())
                        _log_usage(
                            endpoint="/v1/chat/completions",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=False,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            error=e,
                        )
                        err_payload = json.dumps({"error": {"message": str(e), "type": "upstream_error"}})
                        yield f"data: {err_payload}\n\n"
                        yield sse_done()

            out_stream = event_generator()
            if use_prompt_tools:
                tool_filter = ToolStreamFilter(chunk_id=chunk_id, model=req.model, allowed_names=allowed_tool_names)
                out_stream = tool_filter.filter_stream(out_stream)

            return StreamingResponse(
                with_heartbeat(out_stream, heartbeat_interval),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                },
            )
        else:
            async with pool.session_slot(account):
                try:
                    resp = await adapter.chat_completion(req, account)
                    pool.report_success(account)

                    if use_prompt_tools and resp.choices and resp.choices[0].message:
                        clean_text, tool_calls = extract_tool_calls_from_text(resp.choices[0].message.content, allowed_tool_names)
                        if tool_calls:
                            resp.choices[0].message.content = clean_text
                            resp.choices[0].message.tool_calls = tool_calls
                            resp.choices[0].finish_reason = "tool_calls"

                    if resp.usage.total_tokens == 0:
                        comp_content = resp.choices[0].message.content if (resp.choices and resp.choices[0].message) else ""
                        comp_reasoning = (resp.choices[0].message.reasoning_content or "") if (resp.choices and resp.choices[0].message) else ""
                        resp.usage = estimate_usage(prompt_tokens, comp_content, comp_reasoning)

                    det = resp.usage.prompt_tokens_details or {}
                    tc_cnt = len(resp.choices[0].message.tool_calls or []) if (resp.choices and resp.choices[0].message) else 0
                    _log_usage(
                        endpoint="/v1/chat/completions",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=True,
                        t_start=t_req_start,
                        input_tokens=resp.usage.prompt_tokens,
                        output_tokens=resp.usage.completion_tokens,
                        cache_read_tokens=int(det.get("cached_tokens") or 0),
                        cache_creation_tokens=int(det.get("cache_creation_tokens") or 0),
                        tool_calls_count=tc_cnt,
                    )
                    return resp
                except Exception as e:
                    if is_unauthorized(e) and await adapter.refresh_account(account):
                        try:
                            pool.update_account_token(account, account.token)
                            resp = await adapter.chat_completion(req, account)
                            pool.report_success(account)
                            det = resp.usage.prompt_tokens_details or {}
                            _log_usage(
                                endpoint="/v1/chat/completions",
                                model=req.model,
                                account_id=account.id,
                                stream=False,
                                ok=True,
                                t_start=t_req_start,
                                input_tokens=resp.usage.prompt_tokens,
                                output_tokens=resp.usage.completion_tokens,
                                cache_read_tokens=int(det.get("cached_tokens") or 0),
                            )
                            return resp
                        except Exception as retry_e:
                            e = retry_e

                    report_failure(account, e, req.model_dump())
                    _log_usage(
                        endpoint="/v1/chat/completions",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=False,
                        t_start=t_req_start,
                        error=e,
                    )
                    raise build_upstream_http_exception(e, anthropic_style=False)

    # 5. Anthropic Messages 协议 (/v1/messages) —— 支持思考流、工具调用、真实缓存用量与 401 重试
    @app.post("/v1/messages", dependencies=[Depends(verify_api_key)])
    async def anthropic_messages(anthropic_req: AnthropicMessagesRequest, raw_request: Request):
        req = anthropic_req.to_openai_request()
        req.model = await resolve_requested_model(req.model)
        prompt_tokens = estimate_messages_tokens(req.messages)

        use_prompt_tools = bool(req.tools) and not supports_native_tools
        allowed_tool_names = tool_names_of(req.tools) if use_prompt_tools else set()
        if use_prompt_tools:
            req = inject_tools_into_request(req)

        account = await acquire_account_for_request(raw_request, anthropic_req.model_dump(), req.model)
        if not account:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"type": "error", "error": {"type": "overloaded_error", "message": "No account available"}},
            )

        msg_id = f"msg_{uuid.uuid4().hex[:16]}"
        t_req_start = time.perf_counter()

        if anthropic_req.stream:
            async def anthropic_stream():
                emitted_any = False
                first_tok_at: Optional[float] = None
                stats = {"in": 0, "out": 0, "cr": 0, "tc": 0}

                async def _run_stream():
                    nonlocal emitted_any, first_tok_at
                    started = False
                    next_block_idx = 0
                    text_block_idx: Optional[int] = None
                    think_block_idx: Optional[int] = None
                    tc_blocks: Dict[int, Dict[str, Any]] = {}
                    stop_reason = "end_turn"
                    collected_txt: list[str] = []

                    def _ensure_start():
                        nonlocal started, emitted_any
                        if not started:
                            started = True
                            emitted_any = True
                            return (
                                f"event: message_start\n"
                                f"data: {json.dumps({'type': 'message_start', 'message': {'id': msg_id, 'type': 'message', 'role': 'assistant', 'content': [], 'model': anthropic_req.model, 'stop_reason': None, 'usage': {'input_tokens': 0, 'output_tokens': 0}}})}\n\n"
                            )
                        return ""

                    raw_stream = adapter.stream_chat_completion(req, account)
                    if use_prompt_tools:
                        tool_filter = ToolStreamFilter(chunk_id=msg_id, model=req.model, allowed_names=allowed_tool_names)
                        raw_stream = tool_filter.filter_stream(raw_stream)

                    async for chunk in raw_stream:
                        if not chunk.startswith("data: "):
                            continue
                        raw_data = chunk[6:].strip()
                        if not raw_data or raw_data == "[DONE]":
                            if raw_data == "[DONE]":
                                break
                            continue
                        try:
                            parsed = json.loads(raw_data)
                        except Exception:
                            continue

                        if parsed.get("error") and not parsed.get("choices"):
                            eo = parsed["error"]
                            raise RuntimeError(eo.get("message") if isinstance(eo, dict) else str(eo))

                        u = parsed.get("usage")
                        if isinstance(u, dict):
                            pt = int(u.get("prompt_tokens") or 0)
                            ct = int(u.get("completion_tokens") or 0)
                            cr = int((u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
                            stats["in"] = max(stats["in"], pt)
                            stats["out"] = max(stats["out"], ct)
                            stats["cr"] = max(stats["cr"], cr)

                        choices = parsed.get("choices") or []
                        if not choices:
                            continue
                        c0 = choices[0]
                        fr = c0.get("finish_reason")
                        if fr == "tool_calls":
                            stop_reason = "tool_use"
                        elif fr == "length":
                            stop_reason = "max_tokens"
                        delta = c0.get("delta") or {}

                        r_txt = delta.get("reasoning_content")
                        if r_txt:
                            if first_tok_at is None:
                                first_tok_at = time.perf_counter()
                            s_evt = _ensure_start()
                            if s_evt:
                                yield s_evt
                            if think_block_idx is None:
                                think_block_idx = next_block_idx
                                next_block_idx += 1
                                yield f"event: content_block_start\ndata: {json.dumps({'type': 'content_block_start', 'index': think_block_idx, 'content_block': {'type': 'thinking', 'thinking': ''}})}\n\n"
                            yield f"event: content_block_delta\ndata: {json.dumps({'type': 'content_block_delta', 'index': think_block_idx, 'delta': {'type': 'thinking_delta', 'thinking': r_txt}}, ensure_ascii=False)}\n\n"

                        txt = delta.get("content")
                        if txt:
                            if first_tok_at is None:
                                first_tok_at = time.perf_counter()
                            collected_txt.append(txt)
                            s_evt = _ensure_start()
                            if s_evt:
                                yield s_evt
                            if think_block_idx is not None and text_block_idx is None:
                                yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': think_block_idx})}\n\n"
                                think_block_idx = None
                            if text_block_idx is None:
                                text_block_idx = next_block_idx
                                next_block_idx += 1
                                yield f"event: content_block_start\ndata: {json.dumps({'type': 'content_block_start', 'index': text_block_idx, 'content_block': {'type': 'text', 'text': ''}})}\n\n"
                            yield f"event: content_block_delta\ndata: {json.dumps({'type': 'content_block_delta', 'index': text_block_idx, 'delta': {'type': 'text_delta', 'text': txt}}, ensure_ascii=False)}\n\n"

                        for tc in delta.get("tool_calls") or []:
                            if not isinstance(tc, dict):
                                continue
                            if first_tok_at is None:
                                first_tok_at = time.perf_counter()
                            s_evt = _ensure_start()
                            if s_evt:
                                yield s_evt
                            idx_k = int(tc.get("index", len(tc_blocks)))
                            if idx_k not in tc_blocks:
                                b_idx = next_block_idx
                                next_block_idx += 1
                                tc_blocks[idx_k] = {
                                    "block_idx": b_idx,
                                    "id": str(tc.get("id") or f"toolu_{uuid.uuid4().hex[:12]}"),
                                    "name": "",
                                    "started": False,
                                }
                            slot = tc_blocks[idx_k]
                            if tc.get("id"):
                                slot["id"] = str(tc["id"])
                            fn = tc.get("function") or {}
                            if isinstance(fn, dict) and fn.get("name"):
                                slot["name"] += str(fn["name"])
                            if slot["name"] and not slot["started"]:
                                if think_block_idx is not None:
                                    yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': think_block_idx})}\n\n"
                                    think_block_idx = None
                                if text_block_idx is not None:
                                    yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': text_block_idx})}\n\n"
                                    text_block_idx = None
                                slot["started"] = True
                                stop_reason = "tool_use"
                                stats["tc"] += 1
                                yield f"event: content_block_start\ndata: {json.dumps({'type': 'content_block_start', 'index': slot['block_idx'], 'content_block': {'type': 'tool_use', 'id': slot['id'], 'name': slot['name'], 'input': {}}}, ensure_ascii=False)}\n\n"
                            arg_d = fn.get("arguments") if isinstance(fn, dict) else None
                            if arg_d and slot["started"]:
                                yield f"event: content_block_delta\ndata: {json.dumps({'type': 'content_block_delta', 'index': slot['block_idx'], 'delta': {'type': 'input_json_delta', 'partial_json': arg_d}}, ensure_ascii=False)}\n\n"

                    s_evt = _ensure_start()
                    if s_evt:
                        yield s_evt
                    if think_block_idx is not None:
                        yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': think_block_idx})}\n\n"
                    if text_block_idx is not None:
                        yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': text_block_idx})}\n\n"
                    for slot in sorted(tc_blocks.values(), key=lambda x: x["block_idx"]):
                        if slot["started"]:
                            yield f"event: content_block_stop\ndata: {json.dumps({'type': 'content_block_stop', 'index': slot['block_idx']})}\n\n"

                    if stats["out"] == 0 and collected_txt:
                        stats["out"] = estimate_tokens("".join(collected_txt))
                    usage_d: Dict[str, Any] = {
                        "input_tokens": max(0, (stats["in"] or prompt_tokens) - stats["cr"]),
                        "output_tokens": stats["out"],
                    }
                    if stats["cr"]:
                        usage_d["cache_read_input_tokens"] = stats["cr"]
                    yield f"event: message_delta\ndata: {json.dumps({'type': 'message_delta', 'delta': {'stop_reason': stop_reason}, 'usage': usage_d})}\n\n"
                    yield f"event: message_stop\ndata: {json.dumps({'type': 'message_stop'})}\n\n"

                async with pool.session_slot(account):
                    try:
                        async for evt in _run_stream():
                            yield evt
                        pool.report_success(account)
                        _log_usage(
                            endpoint="/v1/messages",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=True,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            input_tokens=stats["in"] or prompt_tokens,
                            output_tokens=stats["out"],
                            cache_read_tokens=stats["cr"],
                            tool_calls_count=stats["tc"],
                        )
                    except Exception as e:
                        if not emitted_any and is_unauthorized(e) and await adapter.refresh_account(account):
                            try:
                                pool.update_account_token(account, account.token)
                                async for evt in _run_stream():
                                    yield evt
                                pool.report_success(account)
                                _log_usage(
                                    endpoint="/v1/messages",
                                    model=req.model,
                                    account_id=account.id,
                                    stream=True,
                                    ok=True,
                                    t_start=t_req_start,
                                    first_tok_at=first_tok_at,
                                    input_tokens=stats["in"] or prompt_tokens,
                                    output_tokens=stats["out"],
                                    cache_read_tokens=stats["cr"],
                                    tool_calls_count=stats["tc"],
                                )
                                return
                            except Exception as retry_e:
                                e = retry_e
                        report_failure(account, e, anthropic_req.model_dump())
                        _log_usage(
                            endpoint="/v1/messages",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=False,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            error=e,
                        )
                        err_evt = json.dumps({"type": "error", "error": {"type": "api_error", "message": str(e)}}, ensure_ascii=False)
                        yield f"event: error\ndata: {err_evt}\n\n"

            return StreamingResponse(
                with_heartbeat(anthropic_stream(), heartbeat_interval, ANTHROPIC_PING),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                },
            )
        else:
            async with pool.session_slot(account):
                try:
                    resp = await adapter.chat_completion(req, account)
                    pool.report_success(account)
                    if use_prompt_tools and resp.choices and resp.choices[0].message:
                        clean_text, tool_calls = extract_tool_calls_from_text(
                            resp.choices[0].message.content, allowed_tool_names
                        )
                        if tool_calls:
                            resp.choices[0].message.content = clean_text
                            resp.choices[0].message.tool_calls = tool_calls
                            resp.choices[0].finish_reason = "tool_calls"
                    msg_obj = resp.choices[0].message if resp.choices else None
                    blocks = []
                    if msg_obj and msg_obj.reasoning_content:
                        blocks.append({"type": "thinking", "thinking": msg_obj.reasoning_content})
                    if msg_obj and msg_obj.content:
                        blocks.append({"type": "text", "text": msg_obj.content})
                    tc_list = (msg_obj.tool_calls or []) if msg_obj else []
                    for tc in tc_list:
                        fn = tc.get("function") or {}
                        raw_args = fn.get("arguments") or "{}"
                        try:
                            inp_obj = json.loads(raw_args) if isinstance(raw_args, str) else (raw_args or {})
                        except Exception:
                            inp_obj = {}
                        blocks.append(
                            {
                                "type": "tool_use",
                                "id": tc.get("id") or f"toolu_{uuid.uuid4().hex[:12]}",
                                "name": fn.get("name") or "",
                                "input": inp_obj,
                            }
                        )
                    if not blocks:
                        blocks.append({"type": "text", "text": ""})
                    det = resp.usage.prompt_tokens_details or {}
                    cr = int(det.get("cached_tokens") or 0)
                    _log_usage(
                        endpoint="/v1/messages",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=True,
                        t_start=t_req_start,
                        input_tokens=resp.usage.prompt_tokens or prompt_tokens,
                        output_tokens=resp.usage.completion_tokens,
                        cache_read_tokens=cr,
                        tool_calls_count=len(tc_list),
                    )
                    usage_out: Dict[str, Any] = {
                        "input_tokens": max(0, (resp.usage.prompt_tokens or 10) - cr),
                        "output_tokens": resp.usage.completion_tokens or 20,
                    }
                    if cr:
                        usage_out["cache_read_input_tokens"] = cr
                    return {
                        "id": msg_id,
                        "type": "message",
                        "role": "assistant",
                        "content": blocks,
                        "model": anthropic_req.model,
                        "stop_reason": "tool_use" if tc_list else "end_turn",
                        "usage": usage_out,
                    }
                except Exception as e:
                    report_failure(account, e, anthropic_req.model_dump())
                    _log_usage(
                        endpoint="/v1/messages",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=False,
                        t_start=t_req_start,
                        error=e,
                    )
                    raise build_upstream_http_exception(e, anthropic_style=True)

    # 6. 图像生成接口 (/v1/images/generations) 与异步长任务流水线
    task_store = get_task_store(config.get("server", {}).get("tasks_file", "results/tasks.json"))

    @app.post("/v1/images/generations", dependencies=[Depends(verify_api_key)])
    async def images_generations(img_req: ImageGenerationRequest):
        if img_req.async_:
            task = task_store.create("image", img_req.prompt, model=img_req.model, size=img_req.size)
            task_id = task["id"]

            async def _bg_worker():
                account = await pool.get_account(is_required=adapter.is_account_required)
                try:
                    task_store.update(task_id, status="processing", phase="生成中", progress=0.3)
                    if account:
                        async with pool.session_slot(account):
                            resp = await adapter.image_generation(img_req, account)
                            pool.report_success(account)
                    else:
                        resp = await adapter.image_generation(img_req, None)
                    task_store.update(
                        task_id,
                        status="completed",
                        phase="完成",
                        progress=1.0,
                        result=resp.model_dump(),
                    )
                except Exception as exc:
                    if account:
                        pool.report_error(account)
                    task_store.update(task_id, status="failed", phase="失败", error=str(exc))

            asyncio.create_task(_bg_worker())
            return task

        account = await pool.get_account(is_required=adapter.is_account_required)
        try:
            if account:
                async with pool.session_slot(account):
                    resp = await adapter.image_generation(img_req, account)
                    pool.report_success(account)
            else:
                resp = await adapter.image_generation(img_req, None)
            return resp
        except Exception as e:
            if account:
                pool.report_error(account)
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail={"error": {"message": f"Image generation error: {str(e)}", "type": "image_error"}},
            )

    # 7. OpenAI Responses API (/v1/responses) —— Codex CLI / Agent 全能力跨协议转译
    @app.post("/v1/responses", dependencies=[Depends(verify_api_key)])
    async def responses_endpoint(req: ResponsesRequest, raw_request: Request):
        chat_req = req.to_chat_request()
        chat_req.model = await resolve_requested_model(chat_req.model)
        req.model = chat_req.model
        prompt_tokens = estimate_messages_tokens(chat_req.messages)

        max_chars = int(config.get("server", {}).get("max_context_chars", 8000))
        if max_chars > 0:
            chat_req.messages = compress_context(chat_req.messages, max_total_chars=max_chars)

        use_prompt_tools = bool(chat_req.tools) and not supports_native_tools
        allowed_tool_names = tool_names_of(chat_req.tools) if use_prompt_tools else set()
        if use_prompt_tools:
            chat_req = inject_tools_into_request(chat_req)

        account = await acquire_account_for_request(raw_request, req.model_dump(), req.model)
        if not account:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"error": {"message": "All accounts in pool are exhausted or cooling down", "type": "pool_exhausted"}},
            )

        response_id = f"resp_{uuid.uuid4().hex}"
        message_id = f"msg_{uuid.uuid4().hex}"
        t_req_start = time.perf_counter()

        if req.stream:
            async def responses_stream():
                async with pool.session_slot(account):
                    yield format_responses_event(
                        "response.created",
                        {"type": "response.created", "response": format_responses_envelope(response_id, message_id, req.model, "in_progress")},
                    )
                    full_text = ""
                    full_reasoning = ""
                    msg_opened = False
                    next_out_idx = 0
                    msg_out_idx = 0
                    tc_slots: Dict[int, Dict[str, Any]] = {}
                    first_tok_at: Optional[float] = None
                    u_in = 0
                    u_out = 0
                    u_cr = 0
                    try:
                        raw_stream = adapter.stream_chat_completion(chat_req, account)
                        if use_prompt_tools:
                            tool_filter = ToolStreamFilter(
                                chunk_id=response_id,
                                model=chat_req.model,
                                allowed_names=allowed_tool_names,
                            )
                            raw_stream = tool_filter.filter_stream(raw_stream)
                        async for chunk in raw_stream:
                            if not chunk.startswith("data: "):
                                continue
                            raw_data = chunk[6:].strip()
                            if not raw_data or raw_data == "[DONE]":
                                if raw_data == "[DONE]":
                                    break
                                continue
                            try:
                                parsed = json.loads(raw_data)
                            except Exception:
                                continue

                            if parsed.get("error") and not parsed.get("choices"):
                                eo = parsed["error"]
                                raise RuntimeError(eo.get("message") if isinstance(eo, dict) else str(eo))

                            u = parsed.get("usage")
                            if isinstance(u, dict):
                                u_in = max(u_in, int(u.get("prompt_tokens") or 0))
                                u_out = max(u_out, int(u.get("completion_tokens") or 0))
                                u_cr = max(u_cr, int((u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0))

                            choices = parsed.get("choices") or []
                            if not choices:
                                continue
                            delta = choices[0].get("delta") or {}

                            r_txt = delta.get("reasoning_content")
                            if r_txt:
                                if first_tok_at is None:
                                    first_tok_at = time.perf_counter()
                                full_reasoning += r_txt
                                yield format_responses_event(
                                    "response.reasoning_summary_text.delta",
                                    {"type": "response.reasoning_summary_text.delta", "delta": r_txt},
                                )

                            text = delta.get("content") or ""
                            if text:
                                if first_tok_at is None:
                                    first_tok_at = time.perf_counter()
                                if not msg_opened:
                                    msg_opened = True
                                    msg_out_idx = next_out_idx
                                    next_out_idx += 1
                                    yield format_responses_event(
                                        "response.output_item.added",
                                        {"type": "response.output_item.added", "output_index": msg_out_idx, "item": {"id": message_id, "type": "message", "role": "assistant", "status": "in_progress", "content": []}},
                                    )
                                    yield format_responses_event(
                                        "response.content_part.added",
                                        {"type": "response.content_part.added", "item_id": message_id, "output_index": msg_out_idx, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}},
                                    )
                                full_text += text
                                yield format_responses_event(
                                    "response.output_text.delta",
                                    {"type": "response.output_text.delta", "item_id": message_id, "output_index": msg_out_idx, "content_index": 0, "delta": text},
                                )

                            for tc in delta.get("tool_calls") or []:
                                if not isinstance(tc, dict):
                                    continue
                                if first_tok_at is None:
                                    first_tok_at = time.perf_counter()
                                idx_k = int(tc.get("index", len(tc_slots)))
                                if idx_k not in tc_slots:
                                    o_idx = next_out_idx
                                    next_out_idx += 1
                                    call_id = str(tc.get("id") or f"call_{uuid.uuid4().hex[:12]}")
                                    tc_slots[idx_k] = {
                                        "out_idx": o_idx,
                                        "item_id": f"fc_{uuid.uuid4().hex[:16]}",
                                        "call_id": call_id,
                                        "name": "",
                                        "args": "",
                                        "added": False,
                                    }
                                slot = tc_slots[idx_k]
                                if tc.get("id"):
                                    slot["call_id"] = str(tc["id"])
                                fn = tc.get("function") or {}
                                if isinstance(fn, dict) and fn.get("name"):
                                    slot["name"] += str(fn["name"])
                                if slot["name"] and not slot["added"]:
                                    slot["added"] = True
                                    yield format_responses_event(
                                        "response.output_item.added",
                                        {
                                            "type": "response.output_item.added",
                                            "output_index": slot["out_idx"],
                                            "item": {
                                                "id": slot["item_id"],
                                                "type": "function_call",
                                                "status": "in_progress",
                                                "call_id": slot["call_id"],
                                                "name": slot["name"],
                                                "arguments": "",
                                            },
                                        },
                                    )
                                arg_d = fn.get("arguments") if isinstance(fn, dict) else None
                                if arg_d:
                                    slot["args"] += str(arg_d)
                                    if slot["added"]:
                                        yield format_responses_event(
                                            "response.function_call_arguments.delta",
                                            {
                                                "type": "response.function_call_arguments.delta",
                                                "item_id": slot["item_id"],
                                                "output_index": slot["out_idx"],
                                                "delta": str(arg_d),
                                            },
                                        )

                        output_items = []
                        if msg_opened or not tc_slots:
                            if not msg_opened:
                                msg_opened = True
                                msg_out_idx = next_out_idx
                                next_out_idx += 1
                                yield format_responses_event(
                                    "response.output_item.added",
                                    {"type": "response.output_item.added", "output_index": msg_out_idx, "item": {"id": message_id, "type": "message", "role": "assistant", "status": "in_progress", "content": []}},
                                )
                                yield format_responses_event(
                                    "response.content_part.added",
                                    {"type": "response.content_part.added", "item_id": message_id, "output_index": msg_out_idx, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}},
                                )
                            yield format_responses_event(
                                "response.output_text.done",
                                {"type": "response.output_text.done", "item_id": message_id, "output_index": msg_out_idx, "content_index": 0, "text": full_text},
                            )
                            msg_item = {"id": message_id, "type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": full_text, "annotations": []}]}
                            yield format_responses_event(
                                "response.output_item.done",
                                {"type": "response.output_item.done", "output_index": msg_out_idx, "item": msg_item},
                            )
                            output_items.append(msg_item)

                        for slot in sorted(tc_slots.values(), key=lambda x: x["out_idx"]):
                            if not slot["added"] and slot["name"]:
                                slot["added"] = True
                                yield format_responses_event(
                                    "response.output_item.added",
                                    {
                                        "type": "response.output_item.added",
                                        "output_index": slot["out_idx"],
                                        "item": {"id": slot["item_id"], "type": "function_call", "status": "in_progress", "call_id": slot["call_id"], "name": slot["name"], "arguments": ""},
                                    },
                                )
                            if slot["added"]:
                                yield format_responses_event(
                                    "response.function_call_arguments.done",
                                    {"type": "response.function_call_arguments.done", "item_id": slot["item_id"], "output_index": slot["out_idx"], "arguments": slot["args"]},
                                )
                                fc_item = {
                                    "id": slot["item_id"],
                                    "type": "function_call",
                                    "status": "completed",
                                    "call_id": slot["call_id"],
                                    "name": slot["name"],
                                    "arguments": slot["args"],
                                }
                                yield format_responses_event(
                                    "response.output_item.done",
                                    {"type": "response.output_item.done", "output_index": slot["out_idx"], "item": fc_item},
                                )
                                output_items.append(fc_item)

                        est_out = u_out or estimate_tokens(full_text + full_reasoning)
                        final_in = u_in or prompt_tokens
                        env = format_responses_envelope(response_id, message_id, req.model, "completed", full_text)
                        env["output"] = output_items
                        env["usage"] = {
                            "input_tokens": final_in,
                            "output_tokens": est_out,
                            "total_tokens": final_in + est_out,
                            "input_tokens_details": {"cached_tokens": u_cr},
                        }
                        yield format_responses_event("response.completed", {"type": "response.completed", "response": env})
                        yield sse_done()
                        pool.report_success(account)
                        _log_usage(
                            endpoint="/v1/responses",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=True,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            input_tokens=final_in,
                            output_tokens=est_out,
                            cache_read_tokens=u_cr,
                            tool_calls_count=len(tc_slots),
                        )
                    except Exception as e:
                        report_failure(account, e, req.model_dump())
                        _log_usage(
                            endpoint="/v1/responses",
                            model=req.model,
                            account_id=account.id,
                            stream=True,
                            ok=False,
                            t_start=t_req_start,
                            first_tok_at=first_tok_at,
                            error=e,
                        )
                        fail_env = format_responses_envelope(response_id, message_id, req.model, "failed", full_text)
                        fail_env["error"] = {"message": str(e)}
                        yield format_responses_event("response.failed", {"type": "response.failed", "response": fail_env})
                        yield sse_done()

            return StreamingResponse(
                with_heartbeat(responses_stream(), heartbeat_interval),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                },
            )
        else:
            async with pool.session_slot(account):
                try:
                    resp = await adapter.chat_completion(chat_req, account)
                    pool.report_success(account)
                    if use_prompt_tools and resp.choices and resp.choices[0].message:
                        clean_text, tool_calls = extract_tool_calls_from_text(
                            resp.choices[0].message.content, allowed_tool_names
                        )
                        if tool_calls:
                            resp.choices[0].message.content = clean_text
                            resp.choices[0].message.tool_calls = tool_calls
                            resp.choices[0].finish_reason = "tool_calls"
                    msg_obj = resp.choices[0].message if resp.choices else None
                    content_text = (msg_obj.content if msg_obj else "") or ""
                    env = format_responses_envelope(response_id, message_id, req.model, "completed", content_text)
                    tc_list = (msg_obj.tool_calls or []) if msg_obj else []
                    if tc_list:
                        for tc in tc_list:
                            fn = tc.get("function") or {}
                            env["output"].append(
                                {
                                    "id": f"fc_{uuid.uuid4().hex[:16]}",
                                    "type": "function_call",
                                    "status": "completed",
                                    "call_id": tc.get("id") or f"call_{uuid.uuid4().hex[:12]}",
                                    "name": fn.get("name") or "",
                                    "arguments": fn.get("arguments") or "{}",
                                }
                            )
                    det = resp.usage.prompt_tokens_details or {}
                    cr = int(det.get("cached_tokens") or 0)
                    env["usage"] = {
                        "input_tokens": resp.usage.prompt_tokens or prompt_tokens,
                        "output_tokens": resp.usage.completion_tokens,
                        "total_tokens": (resp.usage.prompt_tokens or prompt_tokens) + resp.usage.completion_tokens,
                        "input_tokens_details": {"cached_tokens": cr},
                    }
                    _log_usage(
                        endpoint="/v1/responses",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=True,
                        t_start=t_req_start,
                        input_tokens=resp.usage.prompt_tokens or prompt_tokens,
                        output_tokens=resp.usage.completion_tokens,
                        cache_read_tokens=cr,
                        tool_calls_count=len(tc_list),
                    )
                    return env
                except Exception as e:
                    report_failure(account, e, req.model_dump())
                    _log_usage(
                        endpoint="/v1/responses",
                        model=req.model,
                        account_id=account.id,
                        stream=False,
                        ok=False,
                        t_start=t_req_start,
                        error=e,
                    )
                    raise build_upstream_http_exception(e, anthropic_style=False)

    # 8. 异步任务与图片任务 (/v1/images/tasks)
    @app.post("/v1/images/tasks", dependencies=[Depends(verify_api_key)])
    async def create_image_task(img_req: ImageGenerationRequest):
        img_req.async_ = True
        return await images_generations(img_req)

    @app.get("/v1/images/tasks/{task_id}", dependencies=[Depends(verify_api_key)])
    async def get_image_task(task_id: str):
        task = task_store.get(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="Task not found")
        return task

    # 9. 本地媒体持久化托管与安全分发 (/v1/media/{filename})
    @app.get("/v1/media/{filename}")
    async def get_media_file(filename: str):
        safe_name = Path(filename).name
        media_dir = Path(config.get("server", {}).get("media_dir", "results/media"))
        target = media_dir / safe_name
        if not target.is_file():
            raise HTTPException(status_code=404, detail="Media file not found")
        return FileResponse(target)

    # 10. 登记控制台（与网关同一进程、同一端口）
    from core.console import register_console_routes

    register_console_routes(
        app,
        config=config,
        adapter=adapter,
        pool=pool,
        sticky_store=sticky_store,
        usage_store=usage_store,
    )

    return app
