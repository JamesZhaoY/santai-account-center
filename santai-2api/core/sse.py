"""SSE (Server-Sent Events) 转换与打包工具。

负责将上游原始流或内部生成器格式化为标准的 OpenAI / Anthropic SSE 格式。
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import AsyncGenerator, AsyncIterator, List, Optional, Tuple, Union
from core.openai_schema import ChatCompletionChunk, ChunkChoice, Delta, UsageInfo

# SSE 注释帧，规范要求客户端忽略；Anthropic 协议使用官方 ping 事件
SSE_HEARTBEAT = ": ping\n\n"
ANTHROPIC_PING = 'event: ping\ndata: {"type": "ping"}\n\n'


def sse_pack(data: dict | str) -> str:
    """打包为标准 SSE 事件数据帧。"""
    if isinstance(data, (dict, list)):
        payload = json.dumps(data, ensure_ascii=False)
    else:
        payload = str(data)
    return f"data: {payload}\n\n"


def sse_done() -> str:
    """打包标准结束帧。"""
    return "data: [DONE]\n\n"


def format_openai_chunk(
    chunk_id: str,
    model: str,
    content: Optional[str] = None,
    reasoning_content: Optional[str] = None,
    tool_calls: Optional[list] = None,
    finish_reason: Optional[str] = None,
    role: Optional[str] = None,
    usage: Optional[Union[UsageInfo, dict]] = None,
) -> str:
    """构造标准 OpenAI chunk 并格式化为 SSE 字符串。

    支持携带 usage 账单。当仅传递 usage 时，choices 为空列表 (符合 stream_options.include_usage 规范)。
    """
    choices = []
    has_delta = (
        content is not None
        or reasoning_content is not None
        or tool_calls is not None
        or finish_reason is not None
        or role is not None
    )
    if has_delta or usage is None:
        delta = Delta(
            role=role,
            content=content,
            reasoning_content=reasoning_content,
            tool_calls=tool_calls,
        )
        choices.append(ChunkChoice(index=0, delta=delta, finish_reason=finish_reason))

    usage_obj = None
    if usage:
        usage_obj = usage if isinstance(usage, UsageInfo) else UsageInfo(**usage)

    chunk = ChatCompletionChunk(
        id=chunk_id,
        created=int(time.time()),
        model=model,
        choices=choices,
        usage=usage_obj,
    )
    return sse_pack(chunk.model_dump(exclude_none=True))


_STREAM_END = object()
_CLEANUP_TASKS: set = set()


async def with_heartbeat(
    stream: AsyncIterator[str],
    interval: float,
    frame: str = SSE_HEARTBEAT,
) -> AsyncGenerator[str, None]:
    """上游静默超过 interval 秒时插入心跳帧，防止反代 / 客户端空闲断流。interval<=0 不发心跳。

    上游整条生成器链在单一生产者任务中运行（asyncio.timeout / anyio cancel scope / ContextVar 行为与直接迭代一致），
    无界队列保证生产者只会停在上游 await 处：下游断开时取消生产者，CancelledError 自内向外展开每一层 finally。
    """
    queue: asyncio.Queue = asyncio.Queue()

    async def produce():
        try:
            async for chunk in stream:
                queue.put_nowait((chunk, None))
        except Exception as e:
            queue.put_nowait((_STREAM_END, e))
        else:
            queue.put_nowait((_STREAM_END, None))

    producer = asyncio.ensure_future(produce())
    try:
        while True:
            if interval > 0:
                try:
                    chunk, error = await asyncio.wait_for(queue.get(), timeout=interval)
                except asyncio.TimeoutError:
                    yield frame
                    continue
            else:
                chunk, error = await queue.get()
            if chunk is _STREAM_END:
                if error is not None:
                    raise error
                return
            yield chunk
    finally:
        if not producer.done():
            producer.cancel()
            # ASGI 断开时外层任务会被反复取消，shield 防止取消级联打断适配器 finally 中的阅后即焚请求；
            # 外层提前退出时清理在后台继续，强引用防止任务被回收
            _CLEANUP_TASKS.add(producer)
            producer.add_done_callback(_CLEANUP_TASKS.discard)
            try:
                await asyncio.shield(producer)
            except BaseException:
                pass


class ThinkTagSplitter:
    """将正文中混入的 <think>/<thought>/<thinking> 片段拆为 reasoning_content，标签跨 chunk 断开也能正确识别。

    feed()/flush() 返回 [(field, text)]，field 为 "reasoning_content" 或 "content"，
    可直接用于 format_openai_chunk(chunk_id, model, **{field: text})。
    """

    OPEN_TAGS = ("<think>", "<thought>", "<thinking>")
    CLOSE_TAGS = ("</think>", "</thought>", "</thinking>")

    def __init__(self):
        self._buf = ""
        self._in_think = False

    def _field(self) -> str:
        return "reasoning_content" if self._in_think else "content"

    def feed(self, text: str) -> List[Tuple[str, str]]:
        self._buf += text
        out: List[Tuple[str, str]] = []
        while self._buf:
            tags = self.CLOSE_TAGS if self._in_think else self.OPEN_TAGS
            hits = [(self._buf.find(t), t) for t in tags if t in self._buf]
            if hits:
                idx, tag = min(hits)
                if idx:
                    out.append((self._field(), self._buf[:idx]))
                self._buf = self._buf[idx + len(tag):]
                self._in_think = not self._in_think
                continue
            # 末尾可能是半截标签 (如 "<thi")，暂扣到下一个 chunk 再判断
            keep = max(
                (k for t in tags for k in range(1, len(t)) if self._buf.endswith(t[:k])),
                default=0,
            )
            emit = self._buf[: len(self._buf) - keep]
            if emit:
                out.append((self._field(), emit))
            self._buf = self._buf[len(self._buf) - keep:]
            break
        return out

    def flush(self) -> List[Tuple[str, str]]:
        if not self._buf:
            return []
        out = [(self._field(), self._buf)]
        self._buf = ""
        return out


# ==========================================
# Anthropic SSE 模拟辅助工具
# ==========================================

def format_anthropic_start(message_id: str, model: str) -> str:
    return (
        f"event: message_start\n"
        f"data: {json.dumps({'type': 'message_start', 'message': {'id': message_id, 'type': 'message', 'role': 'assistant', 'content': [], 'model': model, 'stop_reason': None, 'usage': {'input_tokens': 10, 'output_tokens': 1}}})}\n\n"
        f"event: content_block_start\n"
        f"data: {json.dumps({'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': ''}})}\n\n"
    )


def format_anthropic_delta(text: str) -> str:
    return (
        f"event: content_block_delta\n"
        f"data: {json.dumps({'type': 'content_block_delta', 'index': 0, 'delta': {'type': 'text_delta', 'text': text}})}\n\n"
    )


def format_anthropic_stop() -> str:
    return (
        f"event: content_block_stop\n"
        f"data: {json.dumps({'type': 'content_block_stop', 'index': 0})}\n\n"
        f"event: message_delta\n"
        f"data: {json.dumps({'type': 'message_delta', 'delta': {'stop_reason': 'end_turn'}, 'usage': {'output_tokens': 20}})}\n\n"
        f"event: message_stop\n"
        f"data: {json.dumps({'type': 'message_stop'})}\n\n"
    )


# ==========================================
# OpenAI Responses API SSE 格式化辅助工具 (Codex CLI)
# ==========================================

def format_responses_event(event: str, data: Dict[str, Any]) -> str:
    """按 OpenAI Responses API 规范格式化单一 SSE 事件。"""
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


def format_responses_envelope(
    response_id: str,
    message_id: str,
    model: str,
    status: str = "completed",
    text: str = "",
) -> Dict[str, Any]:
    """标准 OpenAI Responses API 响应信封。"""
    return {
        "id": response_id,
        "object": "response",
        "created_at": int(time.time()),
        "status": status,
        "model": model,
        "output": [
            {
                "type": "message",
                "id": message_id,
                "role": "assistant",
                "status": "completed" if status == "completed" else "in_progress",
                "content": [{"type": "output_text", "text": text, "annotations": []}] if text else [],
            }
        ],
        "output_text": text,
    }

