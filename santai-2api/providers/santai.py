"""适配器：santai-2api (Santai Hub)

对接上游: https://hub.sant.ai/api/ai/chat (纯 HTTP SSE 无状态直连)
认证方式: Better-Auth (__Secure-better-auth.session_token)，支持 email/password 纯协议自动登录与 401 无感换票。
"""

from __future__ import annotations

import json
import re
import uuid
from typing import Any, AsyncGenerator, Dict, List, Optional, Tuple

from core.adapter import BaseToApiAdapter
from core.openai_schema import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    Choice,
    ChoiceMessage,
    UsageInfo,
)
from core.pool import get_account_pool
from core.protocol import HAVE_CURL_CFFI, UpstreamClient, UpstreamHTTPError, get_browser_headers
from core.sse import ThinkTagSplitter, format_openai_chunk, sse_done

if HAVE_CURL_CFFI:
    from curl_cffi.requests import AsyncSession
else:
    import httpx

SANTAI_ORIGIN = "https://hub.sant.ai"
SANTAI_REFERER = "https://hub.sant.ai/build"
SANTAI_CHAT_URL = "https://hub.sant.ai/api/ai/chat"
SANTAI_SIGNIN_URL = "https://hub.sant.ai/api/auth/sign-in/email"
SANTAI_BILLING_URL = "https://hub.sant.ai/api/billing/me"
SESSION_COOKIE_NAME = "__Secure-better-auth.session_token"

# 16 个经真机实测全通的高级模型（暴露友好 ID -> Santai 上游真实 model ID）
PUBLIC_MODEL_MAP: Dict[str, str] = {
    "claude-sonnet-5-5": "anthropic-claude-bedrock-sonnet5.5",
    "claude-opus-5-5": "anthropic-claude-bedrock-opus5.5",
    "claude-haiku-5-5": "anthropic-claude-bedrock-haiku5.5",
    "gpt-6-sol": "gpt-6-sol",
    "gpt-6-luna": "gpt-6-luna",
    "gpt-6-astra": "gpt-6-astra",
    "gpt-6.1-terra": "gpt-6.1-terra",
    "gemini-3.1-pro": "gemini-3",
    "gemini-3.8-flash": "gemini-3.8-flash",
    "grok-4.6": "grok-4.6-xai",
    "glm-5": "glm-5-bedrock",
    "qwen3-coder-next": "qwen3-coder-next-bedrock",
    "minimax-m2.5": "minimax-m2.5-bedrock",
    "mistral-large-3": "mistral-large-3-bedrock",
    "deepseek-v3.2": "deepseek-v3.2-bedrock",
    "nova-pro": "novapro-bedrock",
}

# 额外别名兼容（含上游原生 Bedrock ID 与常见简写）
EXTRA_ALIAS_MAP: Dict[str, str] = {
    "anthropic-claude-bedrock-opus5.5": "anthropic-claude-bedrock-opus5.5",
    "anthropic-claude-bedrock-sonnet5.5": "anthropic-claude-bedrock-sonnet5.5",
    "anthropic-claude-bedrock-haiku5.5": "anthropic-claude-bedrock-haiku5.5",
    "claude-opus": "anthropic-claude-bedrock-opus5.5",
    "claude-sonnet": "anthropic-claude-bedrock-sonnet5.5",
    "claude-haiku": "anthropic-claude-bedrock-haiku5.5",
    "gpt-6": "gpt-6-sol",
    "gpt-6.1": "gpt-6.1-terra",
    "gemini-3": "gemini-3",
    "gemini-3-pro": "gemini-3",
    "grok-4.6-xai": "grok-4.6-xai",
    "grok": "grok-4.6-xai",
    "glm-5-bedrock": "glm-5-bedrock",
    "qwen3-coder-next-bedrock": "qwen3-coder-next-bedrock",
    "qwen3-coder": "qwen3-coder-next-bedrock",
    "minimax-m2.5-bedrock": "minimax-m2.5-bedrock",
    "mistral-large-3-bedrock": "mistral-large-3-bedrock",
    "deepseek-v3.2-bedrock": "deepseek-v3.2-bedrock",
    "deepseek": "deepseek-v3.2-bedrock",
    "novapro-bedrock": "novapro-bedrock",
}

ALL_MODEL_LOOKUP: Dict[str, str] = {
    **{k.lower(): v for k, v in PUBLIC_MODEL_MAP.items()},
    **{k.lower(): v for k, v in EXTRA_ALIAS_MAP.items()},
}

MAX_HISTORY_ITEMS = 20
HISTORY_TRIM_STRIDE = 6  # 超出上游 20 条硬上限时按 6 条(3 轮)阶梯整块前推，杜绝每轮滑窗削头击穿 Prompt Cache
MAX_ITEM_CHARS = 95_000


def _chunked_history_slice(
    convo: List[Dict[str, str]],
    budget: int,
    stride: int = HISTORY_TRIM_STRIDE,
) -> List[Dict[str, str]]:
    """缓存友好型阶梯裁剪（复利自 factory-2api）：
    1. 未超 budget 时原样零改动返回（前缀 100% 稳定，Prompt Cache 命中率可达 99%+）；
    2. 超限时按 stride 整数倍整块前推起点，使后续连续多轮前缀保持静止，而非每轮逐条削头毁缓存。
    """
    if budget <= 0 or not convo:
        return []
    n = len(convo)
    if n <= budget:
        return list(convo)
    step = max(2, min(stride, budget))
    overflow = n - budget
    drop = ((overflow + step - 1) // step) * step
    return list(convo[drop:])


_SantaiThinkSplitter = ThinkTagSplitter


def _extract_content_text(content: Any) -> str:
    """将字符串或多模态块列表提取为纯文本。"""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: List[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                t = item.get("type")
                if t in ("text", "input_text", "output_text"):
                    txt = item.get("text")
                    if isinstance(txt, str):
                        parts.append(txt)
                elif t in ("image_url", "input_image"):
                    parts.append("[Image attachment]")
                elif "text" in item and isinstance(item["text"], str):
                    parts.append(item["text"])
        return "\n".join(p for p in parts if p)
    return str(content)


def _normalize_cookie_value(raw_token: str) -> str:
    """从纯 cookie 值或完整 Cookie 头中提取 __Secure-better-auth.session_token 值。"""
    tok = str(raw_token or "").strip()
    if not tok:
        return ""
    m = re.search(r"__Secure-better-auth\.session_token=([^;\s]+)", tok)
    if m:
        return m.group(1).strip()
    if "=" in tok and ";" in tok:
        return tok.split(";", 1)[0].split("=", 1)[-1].strip()
    return tok


def _looks_like_session_cookie(raw_token: str) -> bool:
    """启发式判断字符串是否为 Better-Auth 签名 Session Cookie（而非明文密码或占位符）。"""
    tok = _normalize_cookie_value(raw_token)
    if not tok or tok.lower() in ("none", "pending", "empty", "null", "auto"):
        return False
    if SESSION_COOKIE_NAME in str(raw_token or ""):
        return True
    # Better-Auth session cookie 形如 "<32位token>.<43+位base64签名>"（URL 编码后含 . 和 % 或长度 >= 55）
    return "." in tok and len(tok) >= 48


def _extract_cookie_from_headers(headers: Any) -> str:
    """兼容单值/多值响应头提取 Set-Cookie 中的 session token。"""
    if not headers:
        return ""
    candidates: List[str] = []
    if hasattr(headers, "get_list"):
        try:
            candidates.extend(headers.get_list("set-cookie"))
        except Exception:
            pass
    if hasattr(headers, "multi_items"):
        try:
            for k, v in headers.multi_items():
                if str(k).lower() == "set-cookie":
                    candidates.append(str(v))
        except Exception:
            pass
    if not candidates and hasattr(headers, "get"):
        val = headers.get("set-cookie") or headers.get("Set-Cookie")
        if val:
            candidates.append(str(val))
    for item in candidates:
        m = re.search(r"__Secure-better-auth\.session_token=([^;\s,]+)", item)
        if m:
            return m.group(1).strip()
    return ""


def _classify_sse_error_status(message: str) -> int:
    """将上游 SSE 内嵌业务错误文本映射为准确的 HTTP 状态码。"""
    low = (message or "").lower()
    if any(k in low for k in ("sign in", "sign_in", "unauthorized", "unauthenticated", "session expired", "not authenticated")):
        return 401
    if any(k in low for k in ("too quickly", "rate limit", "too many", "monthly cap", "quota", "budget", "limit reached", "credit", "insufficient")):
        return 429
    if any(k in low for k in ("invalid model", "unsupported model", "validation", "bad request")):
        return 400
    return 502


class Adapter(BaseToApiAdapter):
    name = "santai"
    models = list(PUBLIC_MODEL_MAP.keys())
    is_account_required = True
    supports_native_tools = False

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        super().__init__(config)
        prov_cfg = self.config.get("provider", {})
        self.upstream_url = prov_cfg.get("upstream_url") or SANTAI_CHAT_URL
        self.signin_url = prov_cfg.get("signin_url") or SANTAI_SIGNIN_URL
        self.billing_url = prov_cfg.get("billing_url") or SANTAI_BILLING_URL
        self.default_model = prov_cfg.get("default_model") or "claude-sonnet-5-5"
        self.timeout = int(prov_cfg.get("timeout", 60))
        self.stream_timeout = int(prov_cfg.get("stream_timeout", 180))
        self.timezone = str(prov_cfg.get("timezone") or "UTC")

    def resolve_upstream_model(self, requested_model: str) -> str:
        """将客户端模型名解析为 Santai 上游真实模型 ID。"""
        key = (requested_model or "").strip().lower()
        if key in ALL_MODEL_LOOKUP:
            return ALL_MODEL_LOOKUP[key]
        fallback_key = self.default_model.strip().lower()
        return ALL_MODEL_LOOKUP.get(fallback_key, "anthropic-claude-bedrock-sonnet5.5")

    def _build_headers(self, cookie_val: str, *, accept_sse: bool = True) -> Dict[str, str]:
        headers = get_browser_headers(
            impersonate="chrome124",
            platform="Windows",
            accept_json=True,
            origin=SANTAI_ORIGIN,
            referer=SANTAI_REFERER,
        )
        headers["content-type"] = "application/json"
        headers["accept"] = "text/event-stream" if accept_sse else "application/json, text/plain, */*"
        if cookie_val:
            headers["cookie"] = f"{SESSION_COOKIE_NAME}={cookie_val}"
        return headers

    def _build_payload(self, request: ChatCompletionRequest, *, stream: bool = True) -> Dict[str, Any]:
        """将标准 OpenAI messages 编译为 Santai /api/ai/chat 请求体。"""
        system_parts: List[str] = []
        convo: List[Dict[str, str]] = []

        for msg in request.messages:
            role = (msg.role or "user").lower()
            text = _extract_content_text(msg.content).strip()

            if role in ("system", "developer"):
                if text:
                    system_parts.append(text)
                continue

            if role == "tool":
                tc_id = getattr(msg, "tool_call_id", None) or "tool"
                text = f"[Tool Result {tc_id}]\n{text}"
                norm_role = "user"
            elif role == "assistant":
                norm_role = "assistant"
                tool_calls = getattr(msg, "tool_calls", None)
                if tool_calls:
                    tc_str = json.dumps(tool_calls, ensure_ascii=False)
                    text = f"{text}\n{tc_str}".strip() if text else tc_str
            else:
                norm_role = "user"

            if not text:
                continue
            text = text[:MAX_ITEM_CHARS]

            if convo and convo[-1]["role"] == norm_role:
                convo[-1]["content"] = (convo[-1]["content"] + "\n\n" + text)[:MAX_ITEM_CHARS]
            else:
                convo.append({"role": norm_role, "content": text})

        if convo and convo[-1]["role"] == "user":
            current_message = convo.pop()["content"]
        else:
            current_message = "Continue."

        history: List[Dict[str, str]] = []
        if system_parts:
            merged_sys = "\n\n".join(system_parts)[:MAX_ITEM_CHARS]
            history.append({"role": "user", "content": merged_sys})
            history.append({"role": "assistant", "content": "好的，已明确上述协作规则与输出格式要求。请直接告诉我你的任务或问题。"})
            budget = max(0, MAX_HISTORY_ITEMS - 2)
            history.extend(_chunked_history_slice(convo, budget))
        else:
            history.extend(_chunked_history_slice(convo, MAX_HISTORY_ITEMS))

        return {
            "message": current_message,
            "mode": "qa",
            "readOnly": True,
            "stream": stream,
            "availableFiles": [],
            "history": history,
            "model": self.resolve_upstream_model(request.model),
            "timeZone": self.timezone,
        }

    def _prepare_account_credentials(self, account: Any) -> None:
        """防呆兼容：若用户仅写了两段 email----password，自动纠正字段归位。"""
        if account.email and not account.password and account.token and not _looks_like_session_cookie(account.token):
            account.password = account.token
            account.token = ""

    async def _ensure_cookie(self, account: Any) -> str:
        """确保账号具备可用 Session Cookie；空凭据时自动登录换票并原子持久化。"""
        self._prepare_account_credentials(account)
        cookie_val = _normalize_cookie_value(account.token)
        if cookie_val and _looks_like_session_cookie(cookie_val):
            return cookie_val

        ok = await self.refresh_account(account)
        if not ok:
            raise UpstreamHTTPError(401, "Santai account has no valid session cookie and auto sign-in failed")

        try:
            pool = get_account_pool(self.config)
            if any(a is account or a.id == account.id for a in pool.accounts):
                pool.update_account_token(account, account.token)
        except Exception:
            pass
        return _normalize_cookie_value(account.token)

    async def refresh_account(self, account: Any) -> bool:
        """通过 Better-Auth (/api/auth/sign-in/email) 纯协议自动登录换取 7 天有效 Session Cookie。"""
        self._prepare_account_credentials(account)
        if not account.email or not account.password:
            return False

        async with account._lock:
            headers = get_browser_headers(
                impersonate="chrome124",
                platform="Windows",
                accept_json=True,
                origin=SANTAI_ORIGIN,
                referer=SANTAI_REFERER,
            )
            headers["content-type"] = "application/json"
            payload = {
                "email": account.email,
                "password": account.password,
                "rememberMe": True,
            }
            proxies = {"http": account.assigned_proxy, "https": account.assigned_proxy, "all": account.assigned_proxy} if account.assigned_proxy else None

            try:
                if HAVE_CURL_CFFI:
                    async with AsyncSession(impersonate="chrome124", proxies=proxies, timeout=30) as session:
                        resp = await session.post(self.signin_url, headers=headers, json=payload)
                        if resp.status_code != 200:
                            return False
                        new_cookie = (
                            session.cookies.get(SESSION_COOKIE_NAME)
                            or resp.cookies.get(SESSION_COOKIE_NAME)
                            or _extract_cookie_from_headers(resp.headers)
                        )
                else:
                    async with httpx.AsyncClient(proxy=account.assigned_proxy, timeout=30) as client:
                        resp = await client.post(self.signin_url, headers=headers, json=payload)
                        if resp.status_code != 200:
                            return False
                        new_cookie = (
                            client.cookies.get(SESSION_COOKIE_NAME)
                            or resp.cookies.get(SESSION_COOKIE_NAME)
                            or _extract_cookie_from_headers(resp.headers)
                        )

                if not new_cookie:
                    return False

                account.token = str(new_cookie).strip()
                return True
            except Exception:
                return False

    async def fetch_billing(self, account: Any) -> Dict[str, Any]:
        """查询单个 Santai 账号的实时 $20 月度额度与消费明细。"""
        cookie_val = await self._ensure_cookie(account)
        headers = self._build_headers(cookie_val, accept_sse=False)
        client = UpstreamClient(proxy=account.assigned_proxy, impersonate="chrome124", timeout=20)
        resp = await client.get(self.billing_url, headers=headers, timeout=20)
        if resp.status_code >= 400:
            raise UpstreamHTTPError(resp.status_code, resp.text)
        return resp.json()

    async def stream_chat_completion(
        self,
        request: ChatCompletionRequest,
        account: Any,
    ) -> AsyncGenerator[str, None]:
        """流式调用 /api/ai/chat，原生解析 SSE 帧、分离思考标签并回传真实 usage。"""
        cookie_val = await self._ensure_cookie(account)
        headers = self._build_headers(cookie_val, accept_sse=True)
        payload = self._build_payload(request, stream=True)

        client = UpstreamClient(
            proxy=account.assigned_proxy,
            impersonate="chrome124",
            timeout=self.stream_timeout,
        )
        chunk_id = f"chatcmpl-{uuid.uuid4().hex[:12]}"
        splitter = _SantaiThinkSplitter()
        role_sent = False
        has_output = False
        usage_info: Optional[UsageInfo] = None

        async for raw_line in client.stream_post(
            self.upstream_url,
            headers=headers,
            json_data=payload,
            timeout=self.stream_timeout,
        ):
            line = raw_line.strip()
            if not line or not line.startswith("data:"):
                continue
            data_str = line[5:].strip()
            if not data_str or data_str == "[DONE]":
                continue

            try:
                ev = json.loads(data_str)
            except Exception:
                continue
            if not isinstance(ev, dict):
                continue

            ev_type = ev.get("type")
            if ev_type == "chunk":
                text = ev.get("content")
                if not isinstance(text, str) or not text:
                    continue
                for field, piece in splitter.feed(text):
                    if not piece:
                        continue
                    if not role_sent:
                        yield format_openai_chunk(chunk_id, request.model, role="assistant")
                        role_sent = True
                    has_output = True
                    yield format_openai_chunk(chunk_id, request.model, **{field: piece})
            elif ev_type == "done":
                raw_usage = ev.get("usage")
                if isinstance(raw_usage, dict):
                    p_tok = int(raw_usage.get("tokensIn") or 0)
                    c_tok = int(raw_usage.get("tokensOut") or 0)
                    if p_tok > 0 or c_tok > 0:
                        usage_info = UsageInfo(
                            prompt_tokens=p_tok,
                            completion_tokens=c_tok,
                            total_tokens=p_tok + c_tok,
                        )
            elif ev_type == "error":
                err_msg = str(ev.get("content") or ev.get("message") or ev.get("error") or "Upstream SSE error")
                status_code = _classify_sse_error_status(err_msg)
                raise UpstreamHTTPError(status_code, err_msg)

        for field, piece in splitter.flush():
            if not piece:
                continue
            if not role_sent:
                yield format_openai_chunk(chunk_id, request.model, role="assistant")
                role_sent = True
            has_output = True
            yield format_openai_chunk(chunk_id, request.model, **{field: piece})

        if not has_output:
            raise UpstreamHTTPError(
                502,
                f"Santai model '{request.model}' returned empty stream (likely upstream safety filter or prompt conflict; account remains active)",
                no_cooldown=True,
            )

        yield format_openai_chunk(chunk_id, request.model, finish_reason="stop")
        if usage_info is not None:
            yield format_openai_chunk(chunk_id, request.model, usage=usage_info)
        yield sse_done()

    async def chat_completion(
        self,
        request: ChatCompletionRequest,
        account: Any,
    ) -> ChatCompletionResponse:
        """非流式补全：通过流式端点聚合正文、思考内容与上游真实 usage。"""
        content_parts: List[str] = []
        reasoning_parts: List[str] = []
        usage_obj: Optional[UsageInfo] = None

        async for chunk in self.stream_chat_completion(request, account):
            if not chunk.startswith("data: "):
                continue
            raw_data = chunk[6:].strip()
            if not raw_data or raw_data == "[DONE]":
                continue
            try:
                parsed = json.loads(raw_data)
            except Exception:
                continue
            u = parsed.get("usage")
            if isinstance(u, dict):
                usage_obj = UsageInfo(**u)
            choices = parsed.get("choices") or []
            if choices:
                delta = choices[0].get("delta") or {}
                if delta.get("content"):
                    content_parts.append(str(delta["content"]))
                if delta.get("reasoning_content"):
                    reasoning_parts.append(str(delta["reasoning_content"]))

        full_content = "".join(content_parts)
        full_reasoning = "".join(reasoning_parts) or None
        return ChatCompletionResponse(
            model=request.model,
            choices=[
                Choice(
                    index=0,
                    message=ChoiceMessage(
                        role="assistant",
                        content=full_content,
                        reasoning_content=full_reasoning,
                    ),
                    finish_reason="stop",
                )
            ],
            usage=usage_obj or UsageInfo(prompt_tokens=0, completion_tokens=0, total_tokens=0),
        )

    async def check_health(self) -> Dict[str, Any]:
        return {
            "status": "ok",
            "provider": self.name,
            "upstream": self.upstream_url,
            "models_count": len(self.models),
        }
