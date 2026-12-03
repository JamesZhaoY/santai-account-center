"""santai-2api 离线单元测试与副作用断言。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from core.openai_schema import ChatCompletionRequest, ChatMessage
from core.pool import Account, AccountPool
from core.protocol import UpstreamHTTPError
from providers.santai import (
    PUBLIC_MODEL_MAP,
    Adapter,
    _SantaiThinkSplitter,
    _classify_sse_error_status,
    _looks_like_session_cookie,
    _normalize_cookie_value,
)


def test_model_resolution_and_catalog():
    adapter = Adapter({"provider": {"default_model": "claude-sonnet-5-5"}})
    assert len(adapter.models) == 16
    assert adapter.resolve_upstream_model("claude-opus-5-5") == "anthropic-claude-bedrock-opus5.5"
    assert adapter.resolve_upstream_model("anthropic-claude-bedrock-haiku5.5") == "anthropic-claude-bedrock-haiku5.5"
    assert adapter.resolve_upstream_model("gemini-3.1-pro") == "gemini-3"
    assert adapter.resolve_upstream_model("grok-4.6") == "grok-4.6-xai"
    assert adapter.resolve_upstream_model("gpt-6.1-terra") == "gpt-6.1-terra"
    assert adapter.resolve_upstream_model("unknown-model-xyz") == "anthropic-claude-bedrock-sonnet5.5"
    for pub_id in PUBLIC_MODEL_MAP:
        assert adapter.resolve_upstream_model(pub_id) == PUBLIC_MODEL_MAP[pub_id]


def test_payload_compiles_system_multiturn_and_merges_adjacent():
    adapter = Adapter({"provider": {"timezone": "Asia/Shanghai"}})
    req = ChatCompletionRequest(
        model="claude-haiku-5-5",
        messages=[
            ChatMessage(role="system", content="You are terse."),
            ChatMessage(role="user", content="Part 1"),
            ChatMessage(role="user", content="Part 2"),
            ChatMessage(role="assistant", content="Ack"),
            ChatMessage(role="user", content="Final question"),
        ],
    )
    payload = adapter._build_payload(req, stream=True)
    assert payload["model"] == "anthropic-claude-bedrock-haiku5.5"
    assert payload["mode"] == "qa"
    assert payload["readOnly"] is True
    assert payload["stream"] is True
    assert payload["message"] == "Final question"
    assert payload["timeZone"] == "Asia/Shanghai"
    assert payload["history"][0]["role"] == "user"
    assert "You are terse." in payload["history"][0]["content"]
    assert payload["history"][1]["role"] == "assistant"
    assert payload["history"][2] == {"role": "user", "content": "Part 1\n\nPart 2"}
    assert payload["history"][3] == {"role": "assistant", "content": "Ack"}


def test_think_tag_splitter_supports_thinking_across_chunks():
    sp = _SantaiThinkSplitter()
    out = []
    for chunk in ["<thin", "king>step 1", "</think", "ing>Answer 42"]:
        out.extend(sp.feed(chunk))
    out.extend(sp.flush())
    reasoning = "".join(t for f, t in out if f == "reasoning_content")
    content = "".join(t for f, t in out if f == "content")
    assert reasoning == "step 1"
    assert content == "Answer 42"


def test_cookie_helpers_and_error_classification():
    valid = "OmwLKHgpCnQdlZiX89ijrSMkPw8KHgdV.abcDEF1234567890_sig_value_here"
    assert _looks_like_session_cookie(valid) is True
    assert _looks_like_session_cookie(f"__Secure-better-auth.session_token={valid}; Path=/") is True
    assert _normalize_cookie_value(f"__Secure-better-auth.session_token={valid}; HttpOnly") == valid
    assert _looks_like_session_cookie("shortPass123") is False
    assert _looks_like_session_cookie("") is False

    assert _classify_sse_error_status("Sign in to ask questions") == 401
    assert _classify_sse_error_status("You're sending questions too quickly") == 429
    assert _classify_sse_error_status("Monthly cap reached") == 429
    assert _classify_sse_error_status("Something went wrong") == 502


def test_stream_and_nonstream_parse_usage_and_thinking():
    adapter = Adapter({})
    fake_cookie = "OmwLKHgpCnQdlZiX89ijrSMkPw8KHgdV.abcDEF1234567890_sig_value_here"
    acc = Account(id="u@test.com", email="u@test.com", password="pw", token=fake_cookie)
    req = ChatCompletionRequest(
        model="nova-pro",
        messages=[ChatMessage(role="user", content="2+2?")],
        stream=False,
    )

    async def fake_stream_post(*args, **kwargs):
        yield 'data: {"type":"agent","agent":null}'
        yield 'data: {"type":"chunk","content":"<thinking>2+2="}'
        yield 'data: {"type":"chunk","content":"4</thinking>4"}'
        yield 'data: {"type":"done","sources":[],"usage":{"costUsd":0.0001,"tokensIn":120,"tokensOut":15}}'

    with patch("providers.santai.UpstreamClient.stream_post", side_effect=fake_stream_post):
        resp = asyncio.run(adapter.chat_completion(req, acc))

    assert resp.choices[0].message.content == "4"
    assert resp.choices[0].message.reasoning_content == "2+2=4"
    assert resp.usage.prompt_tokens == 120
    assert resp.usage.completion_tokens == 15
    assert resp.usage.total_tokens == 135


def test_sse_error_frame_raises_upstream_http_error():
    adapter = Adapter({})
    fake_cookie = "OmwLKHgpCnQdlZiX89ijrSMkPw8KHgdV.abcDEF1234567890_sig_value_here"
    acc = Account(id="u@test.com", email="u@test.com", password="pw", token=fake_cookie)
    req = ChatCompletionRequest(
        model="claude-haiku-5-5",
        messages=[ChatMessage(role="user", content="hi")],
        stream=True,
    )

    async def fake_err_stream(*args, **kwargs):
        yield 'data: {"type":"agent","agent":null}'
        yield 'data: {"type":"error","content":"Monthly cap exceeded for this account"}'

    async def consume():
        with patch("providers.santai.UpstreamClient.stream_post", side_effect=fake_err_stream):
            async for _ in adapter.stream_chat_completion(req, acc):
                pass

    with pytest.raises(UpstreamHTTPError) as exc_info:
        asyncio.run(consume())
    assert exc_info.value.status_code == 429


def test_empty_token_auto_login_and_persists_to_accounts_file(tmp_path: Path):
    acc_file = tmp_path / "accounts.txt"
    acc_file.write_text("alice@example.com----secret123----\n", encoding="utf-8")
    cfg = {"pool": {"accounts_file": str(acc_file), "sticky_proxy": False}, "proxy": {"mode": "direct"}}
    pool = AccountPool(cfg)
    assert len(pool.accounts) == 1
    acc = pool.accounts[0]
    assert acc.email == "alice@example.com"
    assert acc.password == "secret123"
    assert acc.token == ""

    new_cookie = "Tok123456789012345678901234567890.SignedValue1234567890abcdef"
    adapter = Adapter(cfg)

    async def fake_refresh(account):
        account.token = new_cookie
        return True

    with patch("providers.santai.get_account_pool", return_value=pool), patch.object(
        adapter, "refresh_account", side_effect=fake_refresh
    ):
        cookie = asyncio.run(adapter._ensure_cookie(acc))

    assert cookie == new_cookie
    assert acc.token == new_cookie
    saved_text = acc_file.read_text(encoding="utf-8")
    assert f"alice@example.com----secret123----{new_cookie}" in saved_text


def test_run_bat_uses_crlf():
    bat = Path(__file__).resolve().parent.parent / "run.bat"
    raw = bat.read_bytes()
    assert b"\r\n" in raw
    assert b"\n" not in raw.replace(b"\r\n", b"")


def test_chunked_history_trim_preserves_cache_prefix_within_20_item_limit():
    """验证阶梯裁剪既满足上游 history<=20 硬限制，又在连续多轮内保持历史前缀静止以保住 Prompt Cache。"""
    adapter = Adapter({})

    def make_req(num_prior_pairs: int):
        msgs = [ChatMessage(role="system", content="Stable sys")]
        for i in range(num_prior_pairs):
            msgs.append(ChatMessage(role="user", content=f"U{i}"))
            msgs.append(ChatMessage(role="assistant", content=f"A{i}"))
        msgs.append(ChatMessage(role="user", content="Current"))
        return ChatCompletionRequest(model="claude-sonnet-5-5", messages=msgs)

    # 10, 11, 12 轮（convo 长度 20, 22, 24，均超出 budget=18）应共享完全相同的裁剪起点 U3，前缀连续 3 轮不变
    h10 = adapter._build_payload(make_req(10))["history"]
    h11 = adapter._build_payload(make_req(11))["history"]
    h12 = adapter._build_payload(make_req(12))["history"]

    assert len(h10) <= 20 and len(h11) <= 20 and len(h12) <= 20
    assert h10[0]["content"] == "Stable sys"
    assert h10[2]["content"] == "U3"
    assert h11[2]["content"] == "U3"
    assert h12[2]["content"] == "U3"
    # 前缀严格递增而非滑窗漂移
    assert h11[: len(h10)] == h10
    assert h12[: len(h11)] == h11


def test_empty_stream_raises_no_cooldown_so_single_account_never_503():
    """回归：上游 200 SSE 返回空流（安全拦截/模型静默拒答）时，必须标记 no_cooldown=True，绝不误拉健康账号入 30s 冷却。"""
    adapter = Adapter({})
    fake_cookie = "OmwLKHgpCnQdlZiX89ijrSMkPw8KHgdV.abcDEF1234567890_sig_value_here"
    acc = Account(id="u@test.com", email="u@test.com", password="pw", token=fake_cookie)
    req = ChatCompletionRequest(
        model="claude-opus-5-5",
        messages=[ChatMessage(role="user", content="hi")],
        stream=True,
    )

    async def fake_empty_done_stream(*args, **kwargs):
        yield 'data: {"type":"agent","agent":null}'
        yield 'data: {"type":"done","sources":[],"usage":{"costUsd":0.04,"tokensIn":12000,"tokensOut":0}}'

    async def consume():
        with patch("providers.santai.UpstreamClient.stream_post", side_effect=fake_empty_done_stream):
            async for _ in adapter.stream_chat_completion(req, acc):
                pass

    with pytest.raises(UpstreamHTTPError) as exc_info:
        asyncio.run(consume())
    assert exc_info.value.status_code == 502
    assert exc_info.value.no_cooldown is True


