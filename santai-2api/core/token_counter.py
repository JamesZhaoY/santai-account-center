"""轻量级 Token 估算器 (Token Usage Estimator)。

参考 tiktoken / cl100k 启发式规则，提供纯 Python、零外部重依赖的中英文 Token 统计。
用于在流式 (stream_options.include_usage) 与非流式请求末尾为客户端注入精确的 Usage 账单。
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Union
from core.openai_schema import ChatMessage, UsageInfo

# CJK 统一表意文字及全角字符正则
_RE_CJK = re.compile(
    r"[\u4e00-\u9fff\u3400-\u4dbf\uf900-\ufaff"
    r"\u3040-\u30ff\uac00-\ud7af"
    r"\uff00-\uffef]"
)
# 英文单词与标点词元正则
_RE_WORD_OR_SYMBOL = re.compile(r"[a-zA-Z0-9]+|[^a-zA-Z0-9\s]")


def estimate_tokens(text: str) -> int:
    """估算单段文本的 Token 数量。

    启发式规则:
    1. CJK 字符: 1 个中文字符约折合 1.25 个 Token (在 GPT-4o / Claude 3.5 词表中约 0.8~1.4);
    2. 英文/代码/符号: 提取词元与符号，平均每词元约 1~1.3 Token，数字与短词约为 1 Token;
    3. 空白与换行: 极低消耗。
    """
    if not text:
        return 0

    cjk_count = len(_RE_CJK.findall(text))
    # 移去 CJK 字符后统计非 CJK 词元
    non_cjk_text = _RE_CJK.sub(" ", text)
    tokens_non_cjk = len(_RE_WORD_OR_SYMBOL.findall(non_cjk_text))

    # CJK 加权约 1.25，非 CJK 词元加权约 1.05
    est = int(cjk_count * 1.25 + tokens_non_cjk * 1.05)
    return max(1, est) if text.strip() else 0


def estimate_messages_tokens(messages: List[Union[ChatMessage, Dict[str, Any]]]) -> int:
    """估算 Chat 消息列表的总 Token 消耗 (含结构 Overhead)。

    参考 OpenAI 格式开销:
    - 基础对话前导: 3 tokens (<|im_start|>system...);
    - 每条消息固定封装开销: 3 tokens (<|im_start|>{role}\n{content}<|im_end|>);
    - 每条消息角色名与正文文本。
    """
    if not messages:
        return 0

    total = 3  # 基础会话前缀
    for msg in messages:
        total += 3  # 消息信封开销
        if isinstance(msg, ChatMessage):
            total += 1  # role 开销
            content = msg.content
            if isinstance(content, str):
                total += estimate_tokens(content)
            elif isinstance(content, list):
                for item in content:
                    if isinstance(item, dict) and item.get("type") == "text":
                        total += estimate_tokens(item.get("text", ""))
                    elif isinstance(item, dict) and item.get("type") == "image_url":
                        # 单张高分辨率图片标准折算约 85~170 tokens
                        total += 85
        elif isinstance(msg, dict):
            total += 1
            content = msg.get("content", "")
            if isinstance(content, str):
                total += estimate_tokens(content)
            elif isinstance(content, list):
                for item in content:
                    if isinstance(item, dict) and item.get("type") == "text":
                        total += estimate_tokens(item.get("text", ""))
                    elif isinstance(item, dict) and item.get("type") == "image_url":
                        total += 85
    return total


def estimate_usage(prompt_tokens: int, completion_text: str, reasoning_text: str = "") -> UsageInfo:
    """根据输入 Tokens 与生成文本估算完整的 UsageInfo。"""
    c_tokens = estimate_tokens(completion_text)
    if reasoning_text:
        c_tokens += estimate_tokens(reasoning_text)
    return UsageInfo(
        prompt_tokens=prompt_tokens,
        completion_tokens=c_tokens,
        total_tokens=prompt_tokens + c_tokens,
    )
