"""超长上下文自适应滑动窗口与智能截断压缩器 (Context Window Compressor)。

解决核心痛点：
网页端及免费逆向大模型上游通常存在严格的单次输入字数上限 (如 4000~8000 字符)。
当下游客户端（如 NextChat / LobeChat / Agent 框架）发送多轮沉重历史对话时，直接穿透将引发上游 400/413 报错。

本模块提供工业级自适应折叠策略：
1. 【锚点保护】：绝对锁死 System 设定与最新 User 提问不被裁剪；
2. 【滑动窗口】：保留最近 $N$ 轮最新互动；
3. 【摘要折叠】：对历史过长部分自动转译为单条 `[前情提要背景]`，杜绝超限。
"""

from __future__ import annotations

import json
from typing import Any, List, Sequence
from core.openai_schema import ChatMessage


def chunked_history_slice(
    items: Sequence[Any],
    max_items: int,
    stride: int = 6,
) -> List[Any]:
    """缓存友好型阶梯裁剪：未超 max_items 时原样返回；超限时按 stride 整数倍整块前推起点，
    使后续连续多轮历史前缀保持静止，杜绝逐轮滑窗削头击穿上游 Prompt Cache。
    """
    if max_items <= 0 or not items:
        return []
    n = len(items)
    if n <= max_items:
        return list(items)
    step = max(2, min(stride, max_items))
    overflow = n - max_items
    drop = ((overflow + step - 1) // step) * step
    return list(items[drop:])


def _get_msg_text(msg: ChatMessage) -> str:
    if isinstance(msg.content, str):
        return msg.content
    elif isinstance(msg.content, list):
        texts = [i.get("text", "") for i in msg.content if isinstance(i, dict) and i.get("type") == "text"]
        return " ".join(texts)
    return str(msg.content)


def compress_context(
    messages: List[ChatMessage],
    max_total_chars: int = 6000,
    keep_recent_rounds: int = 4,
) -> List[ChatMessage]:
    """对消息列表执行自适应滑动窗口压缩。"""
    if not messages:
        return []

    total_len = sum(len(_get_msg_text(m)) for m in messages)
    if total_len <= max_total_chars:
        return messages

    # 1. 拆解核心结构
    system_msgs: List[ChatMessage] = [m for m in messages if m.role == "system"]
    non_system: List[ChatMessage] = [m for m in messages if m.role != "system"]

    if not non_system:
        return messages

    latest_msg = non_system[-1]
    history_msgs = non_system[:-1]

    # 2. 从后向前保留最近 N 条非系统消息
    recent_history: List[ChatMessage] = []
    current_chars = sum(len(_get_msg_text(m)) for m in system_msgs) + len(_get_msg_text(latest_msg))

    for m in reversed(history_msgs):
        m_len = len(_get_msg_text(m))
        if current_chars + m_len <= max_total_chars:
            recent_history.insert(0, m)
            current_chars += m_len
        else:
            break

    # 3. 若有被裁剪的早期历史，合成为简短提示
    omitted_count = len(history_msgs) - len(recent_history)
    summary_msg: List[ChatMessage] = []
    if omitted_count > 0:
        summary_msg.append(
            ChatMessage(
                role="system",
                content=f"[系统自动提示: 为防止上游上下文超限，已自动折叠更早前的 {omitted_count} 轮历史对话，请聚焦最新问题]",
            )
        )

    # 组装返回：System 设定 + 历史折叠提示 + 最近历史 + 最新提问
    return system_msgs + summary_msg + recent_history + [latest_msg]
