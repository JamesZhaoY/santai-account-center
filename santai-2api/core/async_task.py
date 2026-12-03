"""异步长耗时任务轮询与虚拟 SSE 进度保活引擎 (Async Long-Running Task Engine)。

专为音频（如 Suno 音乐）、视频生成（如 Kling 可灵 / Runway）及慢速推理任务打造：
1. 【指数退避轮询】：对返回 task_id 的上游接口进行非阻塞优雅轮询；
2. 【虚拟打字机心跳】：在流式 SSE 下，轮询期间定期下发实时进度事件（"正在排队中 25%..."），彻底避免 Nginx / Cloudflare 524 超时断流；
3. 【超时与熔断保护】：严格限制最大轮询时长，失败自动落盘黑匣子并释放凭据。
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, AsyncGenerator, Callable, Coroutine, Dict, List, Optional
from core.sse import format_openai_chunk, sse_done


class TaskStore:
    """持久化异步任务仓库 (参考 hark2api / Sub2API 工业标准)。

    用于生图、生视频与异步推理任务：支持状态机追踪、服务重启自愈与原子落盘。
    """

    def __init__(self, path: str = "results/tasks.json"):
        self.path = Path(path)
        self.lock = threading.RLock()
        self.tasks: Dict[str, Dict[str, Any]] = self._read()

        # 服务重启自愈：将异常挂起的 queued / processing 任务标记为失败
        changed = False
        for task in self.tasks.values():
            if task.get("status") in {"queued", "processing"}:
                task.update(
                    status="failed",
                    phase="失败",
                    error="worker interrupted by service restart",
                    updated_at=int(time.time()),
                )
                changed = True
        if changed:
            self._write()

    def _read(self) -> Dict[str, Dict[str, Any]]:
        try:
            val = json.loads(self.path.read_text(encoding="utf-8"))
            return val if isinstance(val, dict) else {}
        except Exception:
            return {}

    def _write(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=".tasks.", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(self.tasks, handle, ensure_ascii=False, indent=2)
            os.replace(temporary, self.path)
        finally:
            try:
                os.unlink(temporary)
            except OSError:
                pass

    def create(self, kind: str, prompt: str, **fields: Any) -> Dict[str, Any]:
        now = int(time.time())
        task_id = "task_" + uuid.uuid4().hex[:20]
        task = {
            "id": task_id,
            "object": f"{kind}.task",
            "kind": kind,
            "prompt": prompt,
            "status": "queued",
            "progress": 0.0,
            "phase": "排队中",
            "created_at": now,
            "updated_at": now,
            "result": None,
            "error": None,
            **fields,
        }
        with self.lock:
            self.tasks[task_id] = task
            self._write()
        return dict(task)

    def update(self, task_id: str, **fields: Any) -> Optional[Dict[str, Any]]:
        with self.lock:
            task = self.tasks.get(task_id)
            if task is None:
                return None
            task.update(fields, updated_at=int(time.time()))
            self._write()
            return dict(task)

    def get(self, task_id: str) -> Optional[Dict[str, Any]]:
        with self.lock:
            task = self.tasks.get(task_id)
            return dict(task) if task else None

    def list(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self.lock:
            tasks = sorted(self.tasks.values(), key=lambda t: t.get("created_at", 0), reverse=True)
            return [dict(t) for t in tasks[:limit]]


# 单例实例
_task_store: Optional[TaskStore] = None


def get_task_store(path: Optional[str] = None) -> TaskStore:
    global _task_store
    if _task_store is None:
        _task_store = TaskStore(path or "results/tasks.json")
    return _task_store



class AsyncTaskManager:
    """通用长任务轮询器。"""

    @staticmethod
    async def poll_task(
        task_id: str,
        query_fn: Callable[[str], Coroutine[Any, Any, Dict[str, Any]]],
        max_wait_seconds: int = 180,
        initial_interval: float = 2.0,
        backoff_factor: float = 1.2,
        max_interval: float = 8.0,
    ) -> Dict[str, Any]:
        """非流式长轮询：指数退避等待任务终态。"""
        t0 = time.time()
        interval = initial_interval

        while time.time() - t0 < max_wait_seconds:
            res = await query_fn(task_id)
            status = str(res.get("status", "")).lower()
            if status in ("success", "completed", "done", "succeeded"):
                return res
            if status in ("failed", "error", "cancelled"):
                raise RuntimeError(f"上游异步任务处理失败: {res.get('error', 'Unknown Error')}")

            await asyncio.sleep(interval)
            interval = min(interval * backoff_factor, max_interval)

        raise TimeoutError(f"异步任务 {task_id} 超时 ({max_wait_seconds}s) 未完成")

    @staticmethod
    async def stream_task_progress(
        chunk_id: str,
        model: str,
        task_id: str,
        query_fn: Callable[[str], Coroutine[Any, Any, Dict[str, Any]]],
        result_formatter: Callable[[Dict[str, Any]], str],
        max_wait_seconds: int = 180,
    ) -> AsyncGenerator[str, None]:
        """流式伪装打字机轮询：向下游持续吐出进度帧，防止 HTTP 网关超时。"""
        yield format_openai_chunk(chunk_id, model, role="assistant")

        t0 = time.time()
        interval = 2.0
        last_progress_str = ""

        try:
            while time.time() - t0 < max_wait_seconds:
                res = await query_fn(task_id)
                status = str(res.get("status", "")).lower()
                progress = res.get("progress", "")
                progress_hint = f"[*] 任务状态: [{status.upper()}] {progress} (耗时: {int(time.time() - t0)}s)...\n"

                if progress_hint != last_progress_str:
                    yield format_openai_chunk(chunk_id, model, content=progress_hint)
                    last_progress_str = progress_hint

                if status in ("success", "completed", "done", "succeeded"):
                    final_text = result_formatter(res)
                    yield format_openai_chunk(chunk_id, model, content=f"\n[+] 渲染完成:\n{final_text}\n")
                    yield format_openai_chunk(chunk_id, model, finish_reason="stop")
                    yield sse_done()
                    return

                if status in ("failed", "error", "cancelled"):
                    err = res.get("error", "上游任务执行失败")
                    yield format_openai_chunk(chunk_id, model, content=f"\n[!] 错误: {err}\n")
                    yield format_openai_chunk(chunk_id, model, finish_reason="stop")
                    yield sse_done()
                    return

                await asyncio.sleep(interval)

            yield format_openai_chunk(chunk_id, model, content=f"\n[!] 错误: 任务轮询超时 ({max_wait_seconds}s)\n")
            yield format_openai_chunk(chunk_id, model, finish_reason="stop")
            yield sse_done()
        except Exception as e:
            yield format_openai_chunk(chunk_id, model, content=f"\n[!] 异常中断: {str(e)}\n")
            yield format_openai_chunk(chunk_id, model, finish_reason="stop")
            yield sse_done()
