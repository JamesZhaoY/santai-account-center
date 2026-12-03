"""通用多轮会话粘性路由与 Prompt Cache 稳定指纹引擎 (Sticky Session Engine)。

复利自 factory-2api 工业级 95%+ Prompt Caching 实战：
1. derive_session_identity：7 级稳定会话身份提取 + 确定性 UUIDv5 生成，避免多轮对话哈希漂移；
2. StickySessionStore：进程内滑动 TTL 账号粘性映射 (session_hash, model) -> (account_id, upstream_session_id)，
   在多账号池下让同一多轮对话稳定命中同一上游账号，大幅提升 Prompt Cache 命中率。
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

_SESSION_UUID_NS = uuid.UUID("7f3b8e62-5d4a-4b1e-9c2a-1e8d6f4a2b9c")

# 按优先级提取客户端显式会话标识（排除每轮变化的 request_id / message_id）
EXPLICIT_SESSION_HEADERS = (
    "x-claude-code-session-id",
    "x-session-id",
    "x-session-affinity",
    "session_id",
    "session-id",
    "conversation_id",
    "x-conversation-id",
    "x-opencode-session",
    "thread-id",
)

_METADATA_SESSION_RE = re.compile(r"(session_[a-zA-Z0-9_-]{4,128})")


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def derive_session_identity(
    headers: Optional[Dict[str, str]],
    body: Optional[Dict[str, Any]],
    model_id: str = "",
) -> Tuple[str, str]:
    """从请求头与请求体提取跨轮恒定的会话指纹，返回 (session_hash, stable_uuid)。

    优先级：
    1. 显式会话 Header（X-Claude-Code-Session-Id / X-Session-Id / conversation_id 等）
    2. 请求体显式 prompt_cache_key / conversation_id
    3. Anthropic metadata.user_id 中的 session_xxx 片段或完整 user_id
    4. 内容稳定前缀兜底哈希：仅取 model + 排序后 tools + system/instructions + 首条 user 消息
       （严格排除后续轮次，确保整场多轮对话哈希恒定不漂移）
    """
    norm_headers = {k.lower(): str(v).strip() for k, v in (headers or {}).items() if v and str(v).strip()}
    payload = body or {}

    seed = ""
    for h_name in EXPLICIT_SESSION_HEADERS:
        val = norm_headers.get(h_name)
        if val:
            seed = f"hdr:{h_name}:{val}"
            break

    if not seed:
        for field in ("prompt_cache_key", "conversation_id"):
            val = payload.get(field)
            if isinstance(val, str) and val.strip():
                seed = f"body:{field}:{val.strip()}"
                break

    if not seed:
        meta = payload.get("metadata")
        if isinstance(meta, dict):
            uid = str(meta.get("user_id") or "").strip()
            if uid:
                m = _METADATA_SESSION_RE.search(uid)
                seed = f"meta:{m.group(1)}" if m else f"meta:{uid}"

    if not seed:
        parts: List[str] = [f"model={model_id or payload.get('model', '')}"]

        tools = payload.get("tools")
        if isinstance(tools, list) and tools:
            tool_names = sorted(
                str((t.get("function") or {}).get("name") or t.get("name") or "")
                for t in tools
                if isinstance(t, dict)
            )
            parts.append(f"tools={_canonical_json(tool_names)}")

        if payload.get("instructions"):
            parts.append(f"instructions={str(payload['instructions'])[:4000]}")
        if payload.get("system"):
            parts.append(f"system={_canonical_json(payload['system'])[:4000]}")

        first_user = ""
        msgs = payload.get("messages")
        if isinstance(msgs, list):
            for msg in msgs:
                if not isinstance(msg, dict):
                    continue
                role = msg.get("role")
                if role in ("system", "developer"):
                    parts.append(f"sysmsg={_canonical_json(msg.get('content'))[:4000]}")
                elif role == "user" and not first_user:
                    first_user = _canonical_json(msg.get("content"))[:2000]
        elif payload.get("input") is not None:
            inp = payload.get("input")
            if isinstance(inp, str):
                first_user = inp[:2000]
            elif isinstance(inp, list):
                for item in inp:
                    if isinstance(item, dict) and item.get("role") == "user":
                        first_user = _canonical_json(item.get("content"))[:2000]
                        break
        if first_user:
            parts.append(f"first_user={first_user}")

        seed = "content:" + "|".join(parts)

    session_hash = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]
    stable_uuid = str(uuid.uuid5(_SESSION_UUID_NS, f"{session_hash}:{model_id}"))
    return session_hash, stable_uuid


@dataclass
class StickyEntry:
    """单条会话粘性绑定记录。"""

    account_id: str
    upstream_session_id: str
    expires_at: float


class StickySessionStore:
    """进程内滑动 TTL 粘性会话存储：(session_hash, model) -> StickyEntry。"""

    def __init__(self, ttl_seconds: int = 3600, max_entries: int = 4096):
        self.ttl_seconds = max(60, int(ttl_seconds))
        self.max_entries = max(128, int(max_entries))
        self._store: Dict[str, StickyEntry] = {}

    @staticmethod
    def _key(session_hash: str, model: str) -> str:
        return f"{session_hash}::{model}"

    def get(self, session_hash: str, model: str) -> Optional[StickyEntry]:
        if not session_hash:
            return None
        k = self._key(session_hash, model)
        entry = self._store.get(k)
        if not entry:
            return None
        now = time.time()
        if entry.expires_at <= now:
            self._store.pop(k, None)
            return None
        entry.expires_at = now + self.ttl_seconds
        return entry

    def bind(self, session_hash: str, model: str, account_id: str, upstream_session_id: str) -> None:
        if not session_hash or not account_id:
            return
        now = time.time()
        if len(self._store) >= self.max_entries:
            self._evict(now)
        self._store[self._key(session_hash, model)] = StickyEntry(
            account_id=account_id,
            upstream_session_id=upstream_session_id,
            expires_at=now + self.ttl_seconds,
        )

    def unbind(self, session_hash: str, model: str) -> None:
        if session_hash:
            self._store.pop(self._key(session_hash, model), None)

    def _evict(self, now: float) -> None:
        expired = [k for k, v in self._store.items() if v.expires_at <= now]
        for k in expired:
            self._store.pop(k, None)
        if len(self._store) >= self.max_entries:
            oldest = sorted(self._store.items(), key=lambda kv: kv[1].expires_at)[: max(1, len(self._store) // 4)]
            for k, _ in oldest:
                self._store.pop(k, None)

    def stats(self) -> Dict[str, Any]:
        now = time.time()
        active = sum(1 for v in self._store.values() if v.expires_at > now)
        return {"active_bindings": active, "ttl_seconds": self.ttl_seconds}
