# -*- coding: utf-8 -*-
"""
2API-Template - Agent 多轮函数调用与流式前缀放行引擎 (Function Calling & Tool Stream Filter)
复利自 ufo2api 实战经验：
1. 自然参数抽取协议 (Natural Parameter Extraction Protocol)：规避机械的英文硬指令，防止上游安全分类器误判为注入。
2. 多轮历史平铺 (Multi-turn History Flattening)：将 role: 'tool' 及上一轮 assistant.tool_calls 自动转译为大模型原生可读上下文。
3. 流式前缀放行 (Streaming Prefix Passthrough)：工具调用前的大模型自然语言垫话（如“正在为您读取文件...”）实时流式吐出，精准截留 ```json 工具块。
4. 双模兼容：既可直接接收 ChatCompletionRequest 对象，也可接收原始 messages 列表。
"""

import json
import re
import uuid
from typing import Any, AsyncGenerator, AsyncIterator, Dict, Generator, List, Optional, Tuple, Union

from core.sse import format_openai_chunk, sse_done, sse_pack


NATURAL_TOOL_SYSTEM_PROMPT = """你是一个具备工具调用能力的 AI 助手。
当用户的任务需要外部工具支持时，请在回复中输出结构化调用指令。
你有以下工具可用：
{tools_doc}

【调用格式规范】
若决定调用工具，请在回复末尾严格使用以下 Markdown JSON 代码块输出（可先输出思考分析，然后输出工具调用块）：
```json
{{
  "name": "工具名称",
  "arguments": {{
    "参数名": "参数值"
  }}
}}
```
如果无需调用工具，请直接正常回答，严禁输出上述格式的 JSON 代码块。"""


def format_tools_to_text(tools: List[Any]) -> str:
    """将 OpenAI 标准 tools 规范转换为结构化可读文本（按工具名确定性排序并锁定 JSON 键序，防止抖动击穿 Prompt Cache）。"""
    parsed = []
    for t in tools:
        if hasattr(t, "function"):
            fn = getattr(t, "function")
            name = str(getattr(fn, "name", "unknown") or "unknown")
            desc = getattr(fn, "description", "无描述") or "无描述"
            params = getattr(fn, "parameters", {}) or {}
        elif isinstance(t, dict):
            fn = t.get("function", t)
            name = str(fn.get("name", "unknown") or "unknown")
            desc = fn.get("description", "无描述")
            params = fn.get("parameters", {})
        else:
            continue
        parsed.append((name, desc, params))

    parsed.sort(key=lambda item: item[0])

    lines = []
    for idx, (name, desc, params) in enumerate(parsed, 1):
        param_str = json.dumps(params, ensure_ascii=False, sort_keys=True) if isinstance(params, dict) else str(params)
        lines.append(f"{idx}. 工具名: `{name}`")
        lines.append(f"   说明: {desc}")
        lines.append(f"   参数定义: {param_str}")
    return "\n".join(lines)


def inject_tools_into_request(
    target: Any,
    tools: Optional[List[Dict[str, Any]]] = None,
    tool_choice: Any = "auto"
) -> Any:
    """
    将 tools 与多轮 role: 'tool' 消息平铺并注入上下文。
    - 支持直接传入 ChatCompletionRequest (返回修改后的 ChatCompletionRequest)
    - 支持传入 List[Dict] / List[ChatMessage] (返回处理后的 List[Dict])
    """
    # 延迟导入以避免循环依赖
    from core.openai_schema import ChatCompletionRequest, ChatMessage

    is_request_obj = isinstance(target, ChatCompletionRequest)
    if is_request_obj:
        req = target
        raw_msgs = req.messages
        active_tools = req.tools or tools
        active_tool_choice = req.tool_choice or tool_choice
    else:
        req = None
        raw_msgs = target
        active_tools = tools
        active_tool_choice = tool_choice

    flattened_messages: List[Dict[str, Any]] = []

    for item in raw_msgs:
        if isinstance(item, ChatMessage):
            role = item.role
            content = item.content or ""
            tool_calls = item.tool_calls
            tool_call_id = getattr(item, "tool_call_id", "") or ""
        elif isinstance(item, dict):
            role = item.get("role")
            content = item.get("content") or ""
            tool_calls = item.get("tool_calls")
            tool_call_id = item.get("tool_call_id", "")
        else:
            continue

        if role == "tool":
            # 多轮工具结果回显
            text_repr = f"[工具 {tool_call_id} 执行返回结果]:\n{content}"
            flattened_messages.append({
                "role": "user",
                "content": text_repr
            })
        elif role == "assistant" and tool_calls:
            # 上一轮的模型工具调用动作回显
            calls_list = []
            for tc in tool_calls:
                if isinstance(tc, dict):
                    fn = tc.get("function", {})
                    calls_list.append({
                        "name": fn.get("name"),
                        "arguments": fn.get("arguments")
                    })
                else:
                    fn = getattr(tc, "function", None)
                    calls_list.append({
                        "name": getattr(fn, "name", ""),
                        "arguments": getattr(fn, "arguments", "")
                    })
            combined_content = content
            if combined_content:
                combined_content += "\n\n"
            combined_content += f"```json\n{json.dumps(calls_list, ensure_ascii=False, indent=2)}\n```"
            flattened_messages.append({
                "role": "assistant",
                "content": combined_content
            })
        else:
            flattened_messages.append({"role": role, "content": content})

    if active_tools:
        tools_doc = format_tools_to_text(active_tools)
        tool_prompt = NATURAL_TOOL_SYSTEM_PROMPT.format(tools_doc=tools_doc)

        has_system = False
        injected: List[Dict[str, Any]] = []
        for msg in flattened_messages:
            if msg.get("role") == "system" and not has_system:
                injected.append({
                    "role": "system",
                    "content": f"{tool_prompt}\n\n{msg.get('content', '')}"
                })
                has_system = True
            else:
                injected.append(msg)

        if not has_system:
            injected.insert(0, {
                "role": "system",
                "content": tool_prompt
            })
        flattened_messages = injected

    if is_request_obj:
        req.messages = [ChatMessage(role=m["role"], content=m["content"]) for m in flattened_messages]
        return req
    return flattened_messages


def tool_names_of(tools: Optional[List[Any]]) -> Optional[set]:
    """提取请求中声明的工具名集合，用于过滤模型输出的非工具 JSON。"""
    if not tools:
        return None
    names = set()
    for t in tools:
        fn = t.get("function", {}) if isinstance(t, dict) else getattr(t, "function", None)
        name = fn.get("name") if isinstance(fn, dict) else getattr(fn, "name", None)
        if name:
            names.add(name)
    return names


def extract_tool_calls_from_text(
    text: str,
    allowed_names: Optional[set] = None,
    allow_bare: bool = True,
) -> Tuple[str, List[Dict[str, Any]]]:
    """
    从大模型回复文本中解析工具调用。
    支持 ```tool_call, ```function_call, ```json 代码块（可多个）及裸 JSON。
    兼容单工具对象 {"name": "...", "arguments": ...} 与批量对象 {"tool_calls": [...]}。
    allowed_names 非空时，只接受请求中声明过的工具名，普通 JSON 代码块原样保留在正文中。
    返回 (clean_text, tool_calls_list)；未解析出工具时 clean_text 为原文。
    """
    if not text:
        return "", []

    def split_call(item: Any) -> Optional[Tuple[str, Any, str]]:
        """兼容三种形态：{"name","arguments"}、OpenAI 原生 {"function":{"name","arguments"}}、
        以及部分模型使用的 parameters / input 参数键。返回 (name, args, id)。"""
        if not isinstance(item, dict):
            return None
        fn = item.get("function")
        if isinstance(fn, dict):
            name = fn.get("name") or item.get("name")
            args = fn.get("arguments", fn.get("parameters", fn.get("input")))
            call_id = str(item.get("id") or fn.get("id") or "")
        else:
            name = item.get("name")
            args = item.get("arguments", item.get("parameters", item.get("input")))
            call_id = str(item.get("id") or "")
        if not name:
            return None
        if args is None:
            args = {}
        return str(name), args, call_id

    def to_call(name: str, args: Any, call_id: str) -> Dict[str, Any]:
        args_str = json.dumps(args, ensure_ascii=False) if isinstance(args, dict) else str(args)
        return {
            "id": call_id or f"call_{uuid.uuid4().hex[:12]}",
            "type": "function",
            "function": {"name": name, "arguments": args_str},
        }

    def calls_from(data: Any) -> List[Dict[str, Any]]:
        if not isinstance(data, dict):
            return []
        if isinstance(data.get("tool_calls"), list):
            raw_items = data["tool_calls"]
        elif isinstance(data.get("function_call"), dict):
            raw_items = [{"function": data["function_call"]}]
        elif "name" in data or isinstance(data.get("function"), dict):
            raw_items = [data]
        else:
            return []
        parsed = [p for p in (split_call(c) for c in raw_items) if p]
        if not parsed:
            return []
        if allowed_names is not None and any(name not in allowed_names for name, _, _ in parsed):
            return []
        return [to_call(name, args, call_id) for name, args, call_id in parsed]

    # 正则支持 ```tool_call, ```json, ```function_call, ``` 等
    code_block_pattern = r"```(?:tool_call|function_call|json)?\s*\n?(\{[\s\S]*?\})\s*\n?```"
    tool_calls: List[Dict[str, Any]] = []
    kept: List[str] = []
    last = 0
    for m in re.finditer(code_block_pattern, text, re.IGNORECASE):
        try:
            calls = calls_from(json.loads(m.group(1).strip()))
        except ValueError:
            continue
        if calls:
            tool_calls.extend(calls)
            kept.append(text[last:m.start()])
            last = m.end()
    if tool_calls:
        kept.append(text[last:])
        return "".join(kept).strip(), tool_calls

    # 尝试匹配裸 JSON
    stripped = text.strip()
    if allow_bare and stripped.startswith("{") and stripped.endswith("}"):
        try:
            calls = calls_from(json.loads(stripped))
        except ValueError:
            calls = []
        if calls:
            return "", calls

    return text, []


class ToolStreamFilter:
    """
    流式前缀放行与工具代码块截留过滤器。
    - 模型在输出工具调用前常常会输出垫话（如“正在读取本地代码...”）；
    - 本过滤器实时向客户端放行垫话 token；
    - 一旦检测到疑似代码块前缀 ```，开始截留缓冲；
    - 最终根据代码块解析结果，决定是转换为 tool_calls 还是原样吐出。
    """

    def __init__(self, chunk_id: str = "", model: str = "", allowed_names: Optional[set] = None):
        self.chunk_id = chunk_id or f"chatcmpl-{uuid.uuid4().hex[:12]}"
        self.model = model
        self.allowed_names = allowed_names
        self.full_buffer = ""
        self.emitted_text = ""
        self.in_potential_block = False

    def feed(self, delta_text: str) -> List[Dict[str, Any]]:
        self.full_buffer += delta_text
        emitted_deltas = []

        fence_pos = self.full_buffer.find("```")
        if fence_pos == -1:
            # 末尾的 ` 可能是被 chunk 切断的半截围栏，暂扣不放行
            safe_end = len(self.full_buffer.rstrip("`"))
            to_emit = self.full_buffer[len(self.emitted_text):safe_end]
            if to_emit:
                self.emitted_text += to_emit
                emitted_deltas.append({"content": to_emit})
        else:
            if fence_pos > len(self.emitted_text):
                prefix_to_emit = self.full_buffer[len(self.emitted_text):fence_pos]
                self.emitted_text += prefix_to_emit
                emitted_deltas.append({"content": prefix_to_emit})
            self.in_potential_block = True

        return emitted_deltas

    def finalize(self) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        """返回 (tool_calls, 尚未放行的正文)。已放行部分不含围栏，因此只需解析剩余缓冲；裸 JSON 已作为正文放行，不再转换。"""
        unemitted = self.full_buffer[len(self.emitted_text):]
        clean_text, tool_calls = extract_tool_calls_from_text(unemitted, self.allowed_names, allow_bare=False)
        if tool_calls:
            return tool_calls, clean_text or None
        return None, unemitted or None

    async def filter_stream(self, stream: AsyncIterator[str]) -> AsyncGenerator[str, None]:
        """包装适配器输出的 OpenAI SSE 流：实时放行垫话与思考流，截留工具代码块，结束时转为 tool_calls。"""
        upstream_finish: Optional[str] = None
        saw_native_tool_calls = False
        pending_usage: List[str] = []
        async for chunk in stream:
            if not chunk.startswith("data: "):
                yield chunk
                continue
            raw = chunk[6:].strip()
            if raw == "[DONE]":
                # 继续消费到上游生成器自然结束，保证其后的成功上报等收尾逻辑执行
                continue
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                yield chunk
                continue
            choices = payload.get("choices") if isinstance(payload, dict) else None
            if not choices:
                # usage 块必须排在 tool_calls / finish_reason 之后，否则客户端可能在收到工具调用前就结束流
                if isinstance(payload, dict) and payload.get("usage"):
                    pending_usage.append(chunk)
                else:
                    yield chunk
                continue

            self.chunk_id = payload.get("id") or self.chunk_id
            self.model = payload.get("model") or self.model
            delta = choices[0].get("delta") or {}
            text = delta.pop("content", None)
            # 上游 finish_reason 暂扣到流末，由 finalize 结果决定最终值
            upstream_finish = choices[0].get("finish_reason") or upstream_finish
            choices[0]["finish_reason"] = None
            if delta.get("tool_calls"):
                saw_native_tool_calls = True
            if delta:
                yield sse_pack(payload)
            if text:
                for d in self.feed(text):
                    yield format_openai_chunk(self.chunk_id, self.model, content=d["content"])

        tool_calls, remaining = self.finalize()
        if remaining:
            yield format_openai_chunk(self.chunk_id, self.model, content=remaining)
        if tool_calls:
            indexed = [{"index": i, **tc} for i, tc in enumerate(tool_calls)]
            yield format_openai_chunk(self.chunk_id, self.model, tool_calls=indexed)
            finish = "tool_calls"
        elif saw_native_tool_calls:
            finish = "tool_calls"
        else:
            finish = upstream_finish or "stop"
        yield format_openai_chunk(self.chunk_id, self.model, finish_reason=finish)
        for usage_chunk in pending_usage:
            yield usage_chunk
        yield sse_done()
