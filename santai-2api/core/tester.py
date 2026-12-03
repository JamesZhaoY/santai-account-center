"""终端对话验活工具 (CLI Chat Tester)。

用于直接测试当前适配器的非流式和流式输出，无需依赖外部客户端即可在终端观察回复效果。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict

from colorama import Fore, Style, init

from core.adapter import BaseToApiAdapter
from core.openai_schema import ChatCompletionRequest, ChatMessage
from core.pool import AccountPool

init(autoreset=True)


async def test_chat(
    adapter: BaseToApiAdapter,
    pool: AccountPool,
    prompt: str = "你好，请用一句话介绍你自己",
    model: str = "",
    stream: bool = True,
):
    """执行终端对话测试。"""
    target_model = model or (adapter.models[0] if adapter.models else "default")
    print(f"\n{Fore.CYAN}[*] 启动对话测试...")
    print(f"[*] 目标提供商: {Fore.YELLOW}{adapter.name}")
    print(f"[*] 目标模型:   {Fore.YELLOW}{target_model}")
    print(f"[*] 流式模式:   {Fore.YELLOW}{stream}")
    print(f"[*] 测试输入:   {Fore.WHITE}{prompt}\n")

    account = await pool.get_account(is_required=adapter.is_account_required)
    if not account:
        print(f"{Fore.RED}[!] 错误: 账号池中无可用账号！")
        return

    print(f"[*] 分配账号:   {Fore.MAGENTA}{account.id} (代理: {account.assigned_proxy or '直连'})")
    print(f"{Fore.GREEN}--- [AI 回复开始] ---{Style.RESET_ALL}\n")

    req = ChatCompletionRequest(
        model=target_model,
        messages=[ChatMessage(role="user", content=prompt)],
        stream=stream,
    )

    start_time = time.time()

    if stream:
        try:
            first_token_time = None
            async for chunk in adapter.stream_chat_completion(req, account):
                if chunk.startswith("data: "):
                    raw = chunk[6:].strip()
                    if raw == "[DONE]":
                        break
                    import json
                    try:
                        data = json.loads(raw)
                        delta = data["choices"][0]["delta"]
                        text = delta.get("content") or ""
                        reasoning = delta.get("reasoning_content") or ""
                        if reasoning:
                            print(f"{Fore.BLUE}{reasoning}{Style.RESET_ALL}", end="", flush=True)
                        if text:
                            if first_token_time is None:
                                first_token_time = time.time()
                            print(text, end="", flush=True)
                    except Exception:
                        pass
            pool.report_success(account)
            total_time = time.time() - start_time
            print(f"\n\n{Fore.GREEN}--- [AI 回复结束] ---")
            if first_token_time:
                ttft = (first_token_time - start_time) * 1000
                print(f"[*] 首字延迟 (TTFT): {ttft:.1f} ms | 总耗时: {total_time:.2f} s")
        except Exception as e:
            pool.report_error(account)
            print(f"\n{Fore.RED}[!] 对话异常: {e}")
    else:
        try:
            resp = await adapter.chat_completion(req, account)
            pool.report_success(account)
            total_time = time.time() - start_time
            content = resp.choices[0].message.content if resp.choices else ""
            print(content)
            print(f"\n{Fore.GREEN}--- [AI 回复结束] ---")
            print(f"[*] 耗时: {total_time:.2f} s")
        except Exception as e:
            pool.report_error(account)
            print(f"\n{Fore.RED}[!] 对话异常: {e}")
