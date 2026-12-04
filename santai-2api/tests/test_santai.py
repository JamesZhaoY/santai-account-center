"""santai-2api 离线单元测试与副作用断言。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from core.function_call import ToolStreamFilter, extract_tool_calls_from_text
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


def test_extract_tool_calls_supports_openai_native_shapes():
    allowed = {"get_weather"}
    nested = (
        '```json\n{"tool_calls": [{"id": "call_abc", "type": "function", '
        '"function": {"name": "get_weather", "arguments": "{\\"city\\": \\"Paris\\"}"}}]}\n```'
    )
    clean, calls = extract_tool_calls_from_text(nested, allowed)
    assert clean == ""
    assert len(calls) == 1
    assert calls[0]["id"] == "call_abc"
    assert calls[0]["function"]["name"] == "get_weather"
    assert json.loads(calls[0]["function"]["arguments"]) == {"city": "Paris"}

    _, calls = extract_tool_calls_from_text(
        '```json\n{"name": "get_weather", "parameters": {"city": "Paris"}}\n```', allowed
    )
    assert len(calls) == 1
    assert json.loads(calls[0]["function"]["arguments"]) == {"city": "Paris"}

    _, calls = extract_tool_calls_from_text(
        '```json\n{"function_call": {"name": "get_weather", "arguments": {"city": "Paris"}}}\n```',
        allowed,
    )
    assert len(calls) == 1
    assert calls[0]["function"]["name"] == "get_weather"

    clean, calls = extract_tool_calls_from_text(nested, {"other_tool"})
    assert calls == []
    assert "tool_calls" in clean


def test_tool_stream_filter_converts_nested_calls():
    async def run() -> list[str]:
        tool_block = (
            '```json\n{"tool_calls": [{"id": "call_abc", "type": "function", '
            '"function": {"name": "get_weather", "arguments": {"city": "Paris"}}}]}\n```'
        )

        async def upstream():
            yield 'data: {"id": "x", "model": "m", "choices": [{"delta": {"content": "Let me check."}, "finish_reason": null}]}\n\n'
            payload = json.dumps(
                {"id": "x", "model": "m", "choices": [{"delta": {"content": tool_block}, "finish_reason": "stop"}]},
                ensure_ascii=False,
            )
            yield f"data: {payload}\n\n"
            yield 'data: {"id": "x", "model": "m", "choices": [], "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}}\n\n'
            yield "data: [DONE]\n\n"

        flt = ToolStreamFilter(chunk_id="x", model="m", allowed_names={"get_weather"})
        return [chunk async for chunk in flt.filter_stream(upstream())]

    chunks = asyncio.run(run())
    joined = "".join(chunks)
    assert "Let me check." in joined
    assert '"tool_calls"' in joined
    assert "call_abc" in joined
    assert '"finish_reason": "tool_calls"' in joined or '"finish_reason":"tool_calls"' in joined

    payloads = [json.loads(c[6:].strip()) for c in chunks if c.startswith("data: {")]
    idx_tc = next(
        i for i, p in enumerate(payloads) if p.get("choices") and p["choices"][0]["delta"].get("tool_calls")
    )
    idx_finish = next(
        i
        for i, p in enumerate(payloads)
        if p.get("choices") and p["choices"][0].get("finish_reason") == "tool_calls"
    )
    idx_usage = next(i for i, p in enumerate(payloads) if p.get("usage"))
    assert idx_tc < idx_finish < idx_usage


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


def test_anthropic_and_responses_prompt_tool_calling(tmp_path):
    """验证 supports_native_tools=False 时，/v1/messages 与 /v1/responses 的非流式和流式工具调用均能正常注入与解析。"""
    from fastapi.testclient import TestClient

    from core.openai_schema import ChatCompletionResponse, Choice, ChoiceMessage, UsageInfo
    from core.server import create_app
    from core.sse import format_openai_chunk, sse_done

    class DummyPromptToolAdapter:
        name = "dummy-santai"
        models = ["claude-sonnet-5-5"]
        is_account_required = True
        supports_native_tools = False

        def __init__(self):
            self.seen_requests = []

        async def list_models(self):
            return list(self.models)

        async def chat_completion(self, request, account=None):
            self.seen_requests.append(request)
            text = (
                "正在查天气。\n"
                "```tool_call\n"
                '{"name": "get_weather", "arguments": {"city": "上海"}}\n'
                "```"
            )
            return ChatCompletionResponse(
                model=request.model,
                choices=[Choice(message=ChoiceMessage(role="assistant", content=text))],
                usage=UsageInfo(prompt_tokens=20, completion_tokens=15, total_tokens=35),
            )

        async def stream_chat_completion(self, request, account=None):
            self.seen_requests.append(request)
            cid = "chatcmpl-test"
            parts = [
                "先调用工具。\n",
                "```tool_call\n",
                '{"name": "get_weather", "arguments": {"city": "北京"}}\n',
                "```",
            ]
            for part in parts:
                yield format_openai_chunk(cid, request.model, content=part)
            yield format_openai_chunk(cid, request.model, finish_reason="stop")
            yield sse_done()

    acc_file = tmp_path / "accounts.txt"
    acc_file.write_text("u@test.com----pw----tok----2026-12-03 00:00:00\n", encoding="utf-8")
    cfg = {
        "server": {
            "host": "127.0.0.1",
            "port": 8787,
            "api_key": "",
            "errors_dir": str(tmp_path / "errors"),
            "usage_db_file": str(tmp_path / "usage.db"),
            "tasks_file": str(tmp_path / "tasks.json"),
        },
        "provider": {"name": "dummy-santai", "default_model": "claude-sonnet-5-5"},
        "pool": {"accounts_file": str(acc_file)},
    }
    pool = AccountPool(cfg)
    pool.load_accounts()
    adapter = DummyPromptToolAdapter()
    app = create_app(cfg, adapter, pool)
    client = TestClient(app)

    # 1. Anthropic /v1/messages (non-stream)
    r1 = client.post(
        "/v1/messages",
        json={
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "messages": [{"role": "user", "content": "查上海天气"}],
            "tools": [
                {
                    "name": "get_weather",
                    "description": "查询天气",
                    "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}},
                }
            ],
            "stream": False,
        },
    )
    assert r1.status_code == 200
    d1 = r1.json()
    assert d1["stop_reason"] == "tool_use"
    tool_blocks = [b for b in d1["content"] if b.get("type") == "tool_use"]
    assert len(tool_blocks) == 1
    assert tool_blocks[0]["name"] == "get_weather"
    assert tool_blocks[0]["input"] == {"city": "上海"}
    assert any("get_weather" in str(m.content) for m in adapter.seen_requests[-1].messages)

    # 2. Anthropic /v1/messages (stream)
    r2 = client.post(
        "/v1/messages",
        json={
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "messages": [{"role": "user", "content": "查北京天气"}],
            "tools": [
                {
                    "name": "get_weather",
                    "description": "查询天气",
                    "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}},
                }
            ],
            "stream": True,
        },
    )
    assert r2.status_code == 200
    events = []
    for block in r2.text.strip().split("\n\n"):
        ev_type, ev_data = "", ""
        for line in block.splitlines():
            if line.startswith("event: "):
                ev_type = line[7:].strip()
            elif line.startswith("data: "):
                ev_data = line[6:].strip()
        if ev_type and ev_data:
            events.append((ev_type, json.loads(ev_data)))
    # Ensure text block stops before tool_use block starts
    types_seq = [
        (t, d.get("content_block", {}).get("type") if t == "content_block_start" else d.get("delta", {}).get("stop_reason"))
        for t, d in events
    ]
    assert ("content_block_start", "tool_use") in types_seq
    assert ("message_delta", "tool_use") in types_seq
    # Verify text block was closed before tool_use started
    text_start_i = next(i for i, x in enumerate(types_seq) if x == ("content_block_start", "text"))
    tool_start_i = next(i for i, x in enumerate(types_seq) if x == ("content_block_start", "tool_use"))
    assert any(events[i][0] == "content_block_stop" for i in range(text_start_i + 1, tool_start_i))

    # 3. OpenAI Responses /v1/responses (non-stream)
    r3 = client.post(
        "/v1/responses",
        json={
            "model": "claude-sonnet-5-5",
            "input": "查上海天气",
            "tools": [
                {
                    "type": "function",
                    "name": "get_weather",
                    "description": "查询天气",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}},
                }
            ],
            "stream": False,
        },
    )
    assert r3.status_code == 200
    d3 = r3.json()
    fc_items = [item for item in d3["output"] if item.get("type") == "function_call"]
    assert len(fc_items) == 1
    assert fc_items[0]["name"] == "get_weather"
    assert json.loads(fc_items[0]["arguments"]) == {"city": "上海"}

    # 4. OpenAI Responses /v1/responses (stream)
    r4 = client.post(
        "/v1/responses",
        json={
            "model": "claude-sonnet-5-5",
            "input": "查北京天气",
            "tools": [
                {
                    "type": "function",
                    "name": "get_weather",
                    "description": "查询天气",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}},
                }
            ],
            "stream": True,
        },
    )
    assert r4.status_code == 200
    assert "response.function_call_arguments.done" in r4.text
    assert '"name": "get_weather"' in r4.text



