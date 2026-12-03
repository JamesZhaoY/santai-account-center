"""F12 cURL 吸管录制器 (cURL to 2API Adapter Transcriber)。

将浏览器 F12 中 'Copy as cURL' 的请求指令一键解析为标准的 Python 2API 适配器代码。
自动提取 URL、Cookies、Headers、Payload 结构，并智能定位动态 Prompt 插槽。
"""

from __future__ import annotations

import json
import re
import shlex
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def parse_curl_command(curl_command: str) -> Dict[str, Any]:
    """词法与语法解析 cURL 命令字符串。"""
    # 清理多行拼接符号 (反斜杠换行与 PowerShell 的反引号换行)
    cleaned = curl_command.replace("\\\n", " ").replace("\\\r\n", " ")
    cleaned = cleaned.replace("`\n", " ").replace("`\r\n", " ").strip()

    # 使用 shlex 进行标准的命令行分词
    try:
        tokens = shlex.split(cleaned)
    except Exception:
        # 若 shlex 失败，退回简易正则拆分
        tokens = cleaned.split()

    url = ""
    method = "POST"
    headers: Dict[str, str] = {}
    cookies: Dict[str, str] = {}
    data_raw: Optional[str] = None

    idx = 0
    while idx < len(tokens):
        token = tokens[idx]
        if token.startswith("http://") or token.startswith("https://"):
            url = token
            idx += 1
            continue

        if token in ("-X", "--request") and idx + 1 < len(tokens):
            method = tokens[idx + 1].upper()
            idx += 2
            continue

        if token in ("-H", "--header") and idx + 1 < len(tokens):
            hdr = tokens[idx + 1]
            if ":" in hdr:
                k, v = hdr.split(":", 1)
                k_clean = k.strip()
                v_clean = v.strip()
                if k_clean.lower() == "cookie":
                    # 解析为 Cookie 字典
                    for cookie_part in v_clean.split(";"):
                        if "=" in cookie_part:
                            ck, cv = cookie_part.strip().split("=", 1)
                            cookies[ck] = cv
                else:
                    headers[k_clean] = v_clean
            idx += 2
            continue

        if token in ("-b", "--cookie") and idx + 1 < len(tokens):
            cookie_str = tokens[idx + 1]
            for cookie_part in cookie_str.split(";"):
                if "=" in cookie_part:
                    ck, cv = cookie_part.strip().split("=", 1)
                    cookies[ck] = cv
            idx += 2
            continue

        if token in ("-d", "--data", "--data-raw", "--data-binary") and idx + 1 < len(tokens):
            data_raw = tokens[idx + 1]
            idx += 2
            continue

        # 兜底识别 URL
        if not url and (token.startswith("'http") or token.startswith('"http')):
            url = token.strip("'\"")

        idx += 1

    # 尝试将 data_raw 解析为 JSON
    payload_json = None
    if data_raw:
        try:
            payload_json = json.loads(data_raw)
        except Exception:
            payload_json = data_raw

    return {
        "url": url,
        "method": method,
        "headers": headers,
        "cookies": cookies,
        "data_raw": data_raw,
        "payload_json": payload_json,
    }


def generate_adapter_code(provider_name: str, parsed: Dict[str, Any]) -> str:
    """根据解析结果智能生成 Python 适配器代码。"""
    url = parsed.get("url", "https://api.example.com/chat")
    headers = parsed.get("headers", {})
    cookies = parsed.get("cookies", {})
    payload_json = parsed.get("payload_json")

    # 过滤掉浏览器无意义的瞬态头
    filtered_headers = {}
    for k, v in headers.items():
        k_lower = k.lower()
        if k_lower in ("content-length", "host", "connection", "accept-encoding"):
            continue
        filtered_headers[k] = v

    # 格式化 Header 与 Cookie
    headers_repr = json.dumps(filtered_headers, ensure_ascii=False, indent=12)

    # 智能推导 Payload 组织逻辑
    if isinstance(payload_json, dict):
        payload_template = json.dumps(payload_json, ensure_ascii=False, indent=12)
        # 寻找 message 或 prompt 插槽
        payload_builder = f'''        payload = {payload_template}
        # 智能注入用户输入与模型
        user_msg = request.messages[-1].content if request.messages else ""
        if "messages" in payload and isinstance(payload["messages"], list):
            payload["messages"] = [{{"role": "user", "content": str(user_msg)}}]
        elif "prompt" in payload:
            payload["prompt"] = str(user_msg)
        elif "input" in payload:
            payload["input"] = str(user_msg)
        if "model" in payload:
            payload["model"] = request.model
'''
    else:
        payload_builder = '''        user_msg = request.messages[-1].content if request.messages else ""
        payload = {"message": str(user_msg), "model": request.model}
'''

    code = f'''"""由 F12 cURL 吸管自动转录生成的 2API 适配器：{provider_name}。

上游接口: {url}
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Any, AsyncGenerator, Dict, List

from core.adapter import BaseToApiAdapter
from core.openai_schema import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    Choice,
    ChoiceMessage,
    UsageInfo,
)
from core.protocol import UpstreamClient
from core.sse import format_openai_chunk, sse_done


class Adapter(BaseToApiAdapter):
    name = "{provider_name}"
    models = ["{provider_name}-default", "{provider_name}-pro"]
    is_account_required = True

    ENDPOINT = "{url}"

    def __init__(self, config: Dict[str, Any] | None = None):
        super().__init__(config)

    def _build_headers(self, account: Any) -> Dict[str, str]:
        headers = {headers_repr.strip()}
        # 动态绑定当前账号凭据 (Cookie / Bearer Token)
        if account and account.token:
            if "=" in account.token:
                headers["Cookie"] = account.token
            else:
                headers["Authorization"] = f"Bearer {{account.token}}"
        return headers

    def _build_payload(self, request: ChatCompletionRequest) -> Dict[str, Any]:
{payload_builder}
        return payload

    async def chat_completion(
        self, request: ChatCompletionRequest, account: Any
    ) -> ChatCompletionResponse:
        chunks: List[str] = []
        async for chunk_str in self.stream_chat_completion(request, account):
            if chunk_str.startswith("data: "):
                raw = chunk_str[6:].strip()
                if raw == "[DONE]":
                    break
                try:
                    payload = json.loads(raw)
                    delta = payload["choices"][0]["delta"]
                    c = delta.get("content")
                    if c:
                        chunks.append(c)
                except Exception:
                    pass

        full_text = "".join(chunks)
        return ChatCompletionResponse(
            model=request.model,
            choices=[Choice(index=0, message=ChoiceMessage(content=full_text))],
            usage=UsageInfo(prompt_tokens=20, completion_tokens=len(full_text)),
        )

    async def stream_chat_completion(
        self, request: ChatCompletionRequest, account: Any
    ) -> AsyncGenerator[str, None]:
        chunk_id = f"chatcmpl-{{uuid.uuid4().hex[:12]}}"
        yield format_openai_chunk(chunk_id, request.model, role="assistant")

        client = UpstreamClient(
            proxy=account.assigned_proxy if account else None,
            impersonate="chrome124",
            timeout=self.config.get("provider", {{}}).get("stream_timeout", 120),
        )

        headers = self._build_headers(account)
        payload = self._build_payload(request)

        async for line in client.stream_post(self.ENDPOINT, headers=headers, json_data=payload):
            if line.startswith("data: "):
                raw_data = line[6:].strip()
                if raw_data == "[DONE]":
                    break
                try:
                    ev = json.loads(raw_data)
                    # 尝试解析常见上游结构 (如 text, message, content, delta)
                    content_piece = (
                        ev.get("text")
                        or ev.get("content")
                        or ev.get("message")
                        or (ev.get("choices", [{{}}])[0].get("delta", {{}}).get("content"))
                    )
                    if content_piece:
                        yield format_openai_chunk(chunk_id, request.model, content=str(content_piece))
                except Exception:
                    pass

        yield format_openai_chunk(chunk_id, request.model, finish_reason="stop")
        yield sse_done()
'''
    return code


def import_curl_to_adapter(curl_command: str, name: str) -> str:
    """一键将 cURL 命令保存为 providers/<name>.py。"""
    clean_name = name.strip().lower().replace("-", "_")
    parsed = parse_curl_command(curl_command)
    code = generate_adapter_code(clean_name, parsed)

    target_path = Path("providers") / f"{clean_name}.py"
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(code, encoding="utf-8")
    return str(target_path)
