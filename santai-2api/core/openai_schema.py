"""OpenAI & Anthropic 数据结构定义。

使用 Pydantic v2 规范请求与响应，支持主流客户端（Cursor, Claude Code, Codex CLI, NextChat, LobeChat, Cherry Studio）。
"""

from __future__ import annotations

import json as _json
import time
import uuid
from typing import Any, Dict, List, Literal, Optional, Union
from pydantic import BaseModel, ConfigDict, Field, model_validator


# ==========================================
# 1. 基础消息模型
# ==========================================

class ChatMessage(BaseModel):
    role: Literal["system", "developer", "user", "assistant", "function", "tool"] = "user"
    content: Optional[Union[str, List[Dict[str, Any]]]] = ""
    name: Optional[str] = None
    tool_calls: Optional[List[Dict[str, Any]]] = None
    tool_call_id: Optional[str] = None
    reasoning_content: Optional[str] = None

    model_config = ConfigDict(extra="ignore")

    def get_image_urls(self) -> List[str]:
        """提取消息中的远程图片或 Base64 URL (多模态视觉)。"""
        if isinstance(self.content, list):
            urls = []
            for item in self.content:
                if isinstance(item, dict) and item.get("type") == "image_url":
                    img_info = item.get("image_url", {})
                    u = img_info.get("url") if isinstance(img_info, dict) else str(img_info)
                    if u:
                        urls.append(u)
            return urls
        return []


class StreamOptions(BaseModel):
    include_usage: Optional[bool] = False


class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[ChatMessage]
    temperature: Optional[float] = None
    top_p: Optional[float] = None
    n: Optional[int] = 1
    stream: Optional[bool] = False
    stop: Optional[Union[str, List[str]]] = None
    max_tokens: Optional[int] = None
    max_completion_tokens: Optional[int] = None
    presence_penalty: Optional[float] = None
    frequency_penalty: Optional[float] = None
    user: Optional[str] = None
    tools: Optional[List[Dict[str, Any]]] = None
    tool_choice: Optional[Union[str, Dict[str, Any]]] = None
    reasoning_effort: Optional[str] = None
    thinking: Optional[Dict[str, Any]] = None
    stream_options: Optional[StreamOptions] = None

    model_config = ConfigDict(extra="ignore")


# ==========================================
# 2. OpenAI 非流式响应模型
# ==========================================

class UsageInfo(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    prompt_tokens_details: Optional[Dict[str, Any]] = None


class ChoiceMessage(BaseModel):
    role: str = "assistant"
    content: str = ""
    reasoning_content: Optional[str] = None
    tool_calls: Optional[List[Dict[str, Any]]] = None


class Choice(BaseModel):
    index: int = 0
    message: ChoiceMessage
    finish_reason: Optional[str] = "stop"


class ChatCompletionResponse(BaseModel):
    id: str = Field(default_factory=lambda: f"chatcmpl-{uuid.uuid4().hex[:12]}")
    object: str = "chat.completion"
    created: int = Field(default_factory=lambda: int(time.time()))
    model: str
    choices: List[Choice]
    usage: UsageInfo = Field(default_factory=UsageInfo)


# ==========================================
# 3. OpenAI 流式响应 Chunk 模型
# ==========================================

class Delta(BaseModel):
    role: Optional[str] = None
    content: Optional[str] = None
    reasoning_content: Optional[str] = None
    tool_calls: Optional[List[Dict[str, Any]]] = None


class ChunkChoice(BaseModel):
    index: int = 0
    delta: Delta
    finish_reason: Optional[str] = None


class ChatCompletionChunk(BaseModel):
    id: str = Field(default_factory=lambda: f"chatcmpl-{uuid.uuid4().hex[:12]}")
    object: str = "chat.completion.chunk"
    created: int = Field(default_factory=lambda: int(time.time()))
    model: str
    choices: List[ChunkChoice] = Field(default_factory=list)
    usage: Optional[UsageInfo] = None


# ==========================================
# 4. 模型列表模型 (/v1/models)
# ==========================================

class ModelItem(BaseModel):
    id: str
    object: str = "model"
    created: int = Field(default_factory=lambda: int(time.time()))
    owned_by: str = "toapi"


class ModelList(BaseModel):
    object: str = "list"
    data: List[ModelItem]


# ==========================================
# 5. Anthropic 兼容模型 (/v1/messages)
# ==========================================

class AnthropicMessage(BaseModel):
    role: str
    content: Union[str, List[Dict[str, Any]]]


class AnthropicMessagesRequest(BaseModel):
    model: str
    messages: List[AnthropicMessage]
    system: Optional[Union[str, List[Dict[str, Any]]]] = None
    max_tokens: Optional[int] = 4096
    temperature: Optional[float] = None
    top_p: Optional[float] = None
    stream: Optional[bool] = False
    tools: Optional[List[Dict[str, Any]]] = None
    tool_choice: Optional[Union[str, Dict[str, Any]]] = None
    thinking: Optional[Dict[str, Any]] = None

    model_config = ConfigDict(extra="ignore")

    def to_openai_request(self) -> ChatCompletionRequest:
        """转换为标准 OpenAI ChatCompletionRequest（完整保留 tools / tool_use / tool_result）。"""
        openai_messages: List[ChatMessage] = []

        if self.system:
            if isinstance(self.system, str):
                sys_text = self.system
            else:
                sys_text = "\n".join(
                    b.get("text", "") for b in self.system if isinstance(b, dict) and b.get("type") == "text"
                )
            if sys_text:
                openai_messages.append(ChatMessage(role="system", content=sys_text))

        for msg in self.messages:
            c = msg.content
            if isinstance(c, list):
                text_parts: List[str] = []
                tool_calls: List[Dict[str, Any]] = []
                tool_results: List[ChatMessage] = []
                for item in c:
                    if not isinstance(item, dict):
                        continue
                    itype = item.get("type")
                    if itype == "text":
                        text_parts.append(str(item.get("text", "")))
                    elif itype == "tool_use":
                        tool_calls.append(
                            {
                                "id": str(item.get("id") or f"call_{uuid.uuid4().hex[:12]}"),
                                "type": "function",
                                "function": {
                                    "name": str(item.get("name") or ""),
                                    "arguments": _json.dumps(item.get("input") or {}, ensure_ascii=False),
                                },
                            }
                        )
                    elif itype == "tool_result":
                        rc = item.get("content", "")
                        if isinstance(rc, list):
                            rc = "\n".join(str(b.get("text", "")) for b in rc if isinstance(b, dict) and b.get("type") == "text")
                        tool_results.append(
                            ChatMessage(
                                role="tool",
                                tool_call_id=str(item.get("tool_use_id") or ""),
                                content=str(rc),
                            )
                        )
                if tool_calls or text_parts:
                    openai_messages.append(
                        ChatMessage(
                            role=msg.role,
                            content="\n".join(text_parts),
                            tool_calls=tool_calls or None,
                        )
                    )
                openai_messages.extend(tool_results)
            else:
                openai_messages.append(ChatMessage(role=msg.role, content=str(c)))

        converted_tools: Optional[List[Dict[str, Any]]] = None
        if self.tools:
            converted_tools = []
            for t in self.tools:
                if not isinstance(t, dict):
                    continue
                if t.get("type") == "function" and isinstance(t.get("function"), dict):
                    converted_tools.append(t)
                elif t.get("name"):
                    converted_tools.append(
                        {
                            "type": "function",
                            "function": {
                                "name": str(t["name"]),
                                "description": str(t.get("description") or ""),
                                "parameters": t.get("input_schema") or t.get("parameters") or {"type": "object", "properties": {}},
                            },
                        }
                    )

        converted_tc: Optional[Union[str, Dict[str, Any]]] = None
        if isinstance(self.tool_choice, dict):
            tct = self.tool_choice.get("type")
            if tct == "auto":
                converted_tc = "auto"
            elif tct == "any":
                converted_tc = "required"
            elif tct == "tool" and self.tool_choice.get("name"):
                converted_tc = {"type": "function", "function": {"name": str(self.tool_choice["name"])}}
        elif isinstance(self.tool_choice, str):
            converted_tc = self.tool_choice

        return ChatCompletionRequest(
            model=self.model,
            messages=openai_messages,
            temperature=self.temperature,
            top_p=self.top_p,
            max_tokens=self.max_tokens,
            stream=self.stream,
            tools=converted_tools or None,
            tool_choice=converted_tc,
            thinking=self.thinking,
            stream_options=StreamOptions(include_usage=True) if self.stream else None,
        )


# ==========================================
# 6. 图像生成模型 (/v1/images/generations)
# ==========================================

class ImageGenerationRequest(BaseModel):
    prompt: str
    model: Optional[str] = "dall-e-3"
    n: Optional[int] = 1
    quality: Optional[str] = "standard"
    response_format: Optional[Literal["url", "b64_json"]] = "url"
    size: Optional[str] = "1024x1024"
    style: Optional[str] = "vivid"
    user: Optional[str] = None
    async_: bool = False

    @model_validator(mode="before")
    @classmethod
    def _accept_async_alias(cls, values: Any):
        if isinstance(values, dict) and "async" in values and "async_" not in values:
            values = dict(values)
            values["async_"] = values.pop("async")
        return values

    model_config = ConfigDict(extra="ignore")


class ImageItem(BaseModel):
    url: Optional[str] = None
    b64_json: Optional[str] = None
    revised_prompt: Optional[str] = None


class ImageGenerationResponse(BaseModel):
    created: int = Field(default_factory=lambda: int(time.time()))
    data: List[ImageItem]


# ==========================================
# 7. OpenAI Responses API 模型 (/v1/responses)
# ==========================================

class ResponsesRequest(BaseModel):
    """OpenAI Responses API (POST /v1/responses) 请求模型 (Codex CLI 一等公民支持)。"""

    model: str = "default"
    input: Any = ""
    instructions: Optional[str] = None
    stream: bool = False
    timeout: Optional[int] = None
    max_output_tokens: Optional[int] = None
    temperature: Optional[float] = None
    top_p: Optional[float] = None
    tools: Optional[List[Dict[str, Any]]] = None
    tool_choice: Optional[Union[str, Dict[str, Any]]] = None
    reasoning: Optional[Dict[str, Any]] = None

    model_config = ConfigDict(extra="ignore")

    def to_chat_request(self) -> ChatCompletionRequest:
        """无损转译为标准 ChatCompletionRequest（扁平 Responses tools → 嵌套 Chat tools，完整保留 function_call/output）。"""
        messages: List[ChatMessage] = []
        if self.instructions:
            messages.append(ChatMessage(role="system", content=self.instructions))

        def _norm_content(raw: Any) -> Union[str, List[Dict[str, Any]]]:
            if raw is None:
                return ""
            if isinstance(raw, str):
                return raw
            if isinstance(raw, list):
                parts: List[Dict[str, Any]] = []
                for p in raw:
                    if isinstance(p, str):
                        parts.append({"type": "text", "text": p})
                    elif isinstance(p, dict):
                        pt = p.get("type")
                        if pt in ("input_text", "output_text", "text"):
                            parts.append({"type": "text", "text": str(p.get("text") or "")})
                        elif pt == "input_image":
                            url = p.get("image_url") or p.get("url") or ""
                            if url:
                                parts.append({"type": "image_url", "image_url": {"url": url} if isinstance(url, str) else url})
                        elif pt == "image_url":
                            parts.append(p)
                if all(x.get("type") == "text" for x in parts):
                    return "\n".join(x.get("text", "") for x in parts)
                return parts or ""
            return str(raw)

        if isinstance(self.input, str):
            if self.input:
                messages.append(ChatMessage(role="user", content=self.input))
        elif isinstance(self.input, list):
            for item in self.input:
                if isinstance(item, str):
                    messages.append(ChatMessage(role="user", content=item))
                elif isinstance(item, dict):
                    itype = item.get("type")
                    if itype == "function_call":
                        args = item.get("arguments", "{}")
                        if not isinstance(args, str):
                            args = _json.dumps(args, ensure_ascii=False)
                        tc = {
                            "id": str(item.get("call_id") or item.get("id") or f"call_{uuid.uuid4().hex[:12]}"),
                            "type": "function",
                            "function": {
                                "name": str(item.get("name") or ""),
                                "arguments": args,
                            },
                        }
                        if messages and messages[-1].role == "assistant":
                            messages[-1].tool_calls = list(messages[-1].tool_calls or []) + [tc]
                        else:
                            messages.append(ChatMessage(role="assistant", content="", tool_calls=[tc]))
                        continue
                    if itype == "function_call_output":
                        out_val = item.get("output")
                        if not isinstance(out_val, str):
                            out_val = _json.dumps(out_val, ensure_ascii=False) if out_val is not None else ""
                        messages.append(
                            ChatMessage(
                                role="tool",
                                tool_call_id=str(item.get("call_id") or ""),
                                content=out_val,
                            )
                        )
                        continue
                    if itype == "input_text":
                        messages.append(ChatMessage(role="user", content=str(item.get("text") or "")))
                        continue

                    role = str(item.get("role") or "user")
                    if role not in ("system", "developer", "user", "assistant", "function", "tool"):
                        role = "user"
                    content = _norm_content(item.get("content") if "content" in item else item.get("text", ""))
                    messages.append(ChatMessage(role=role, content=content))

        if not messages:
            messages.append(ChatMessage(role="user", content=""))

        converted_tools: Optional[List[Dict[str, Any]]] = None
        if self.tools:
            converted_tools = []
            for t in self.tools:
                if not isinstance(t, dict):
                    continue
                if t.get("type") == "function" and isinstance(t.get("function"), dict):
                    converted_tools.append(t)
                elif t.get("type") == "function" and t.get("name"):
                    converted_tools.append(
                        {
                            "type": "function",
                            "function": {
                                "name": str(t["name"]),
                                "description": str(t.get("description") or ""),
                                "parameters": t.get("parameters") or {"type": "object", "properties": {}},
                            },
                        }
                    )

        converted_tc: Optional[Union[str, Dict[str, Any]]] = None
        if isinstance(self.tool_choice, dict):
            if self.tool_choice.get("type") == "function" and isinstance(self.tool_choice.get("function"), dict):
                converted_tc = self.tool_choice
            elif self.tool_choice.get("type") == "function" and self.tool_choice.get("name"):
                converted_tc = {"type": "function", "function": {"name": str(self.tool_choice["name"])}}
        elif isinstance(self.tool_choice, str):
            converted_tc = self.tool_choice

        effort = None
        if isinstance(self.reasoning, dict) and self.reasoning.get("effort"):
            effort = str(self.reasoning["effort"])

        return ChatCompletionRequest(
            model=self.model,
            messages=messages,
            stream=self.stream,
            max_tokens=self.max_output_tokens,
            temperature=self.temperature,
            top_p=self.top_p,
            tools=converted_tools or None,
            tool_choice=converted_tc,
            reasoning_effort=effort,
            stream_options=StreamOptions(include_usage=True) if self.stream else None,
        )
