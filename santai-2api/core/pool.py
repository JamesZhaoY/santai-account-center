"""工业级账号池管理器 (AccountPool)。

支持从 accounts.txt 动态加载凭据，实现多账号轮换、429 故障冷却、并发隔离与粘性 IP 绑定。
完全兼容 register-template 产出的 accounts.txt 格式。
"""

from __future__ import annotations

import asyncio
import os
import random
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncGenerator, Dict, List, Literal, Optional

from core.locks import atomic_write_text_safe, interprocess_file_lock
from core.proxy import get_proxy_manager


@dataclass
class Account:
    """单个上游账号或凭据实体。"""

    id: str
    token: str
    email: str = ""
    password: str = ""
    timestamp: str = ""
    status: Literal["active", "cooling_down", "dead"] = "active"
    cooldown_until: float = 0.0
    assigned_proxy: Optional[str] = None
    success_count: int = 0
    fail_count: int = 0
    in_flight: int = 0
    max_in_flight: int = 0
    extra: Dict[str, Any] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def is_available(self) -> bool:
        """检查账号当前是否可用于调度。"""
        if self.status == "dead":
            return False
        if self.max_in_flight > 0 and self.in_flight >= self.max_in_flight:
            return False
        if self.status == "cooling_down":
            if time.time() >= self.cooldown_until:
                # 冷却期已过，自动恢复激活状态
                self.status = "active"
                self.cooldown_until = 0.0
                return True
            return False
        return True


class AccountPool:
    """账号池管理类。"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}
        pool_cfg = self.config.get("pool", {})
        self.accounts_file = pool_cfg.get("accounts_file", "accounts.txt")
        self.strategy = pool_cfg.get("strategy", "round_robin")
        self.cooldown_on_429 = pool_cfg.get("cooldown_on_429", 120)
        self.cooldown_on_error = pool_cfg.get("cooldown_on_error", 30)
        self.sticky_proxy = pool_cfg.get("sticky_proxy", True)
        self.max_in_flight_per_account = pool_cfg.get("max_in_flight_per_account", 0)

        self.accounts: List[Account] = []
        self._rr_index = 0
        self._lock = asyncio.Lock()
        self.load_accounts()

    def load_accounts(self, file_path: Optional[str] = None) -> int:
        """从指定或默认 accounts.txt 解析加载账号。"""
        target_path = Path(file_path or self.accounts_file)
        if not target_path.exists():
            return 0

        proxy_mgr = get_proxy_manager(self.config)
        loaded: List[Account] = []

        with open(target_path, "r", encoding="utf-8", errors="ignore") as f:
            for line_idx, raw_line in enumerate(f):
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue

                email = ""
                password = ""
                token = ""
                ts = ""

                if "----" in line:
                    parts = line.split("----")
                    if len(parts) >= 4:
                        email, password, token, ts = parts[0], parts[1], parts[2], parts[3]
                    elif len(parts) == 3:
                        email, password, token = parts[0], parts[1], parts[2]
                    elif len(parts) == 2:
                        email, token = parts[0], parts[1]
                else:
                    # 纯 token 模式
                    token = line
                    email = f"user_{line_idx+1}"

                acc_id = email or token[:16]
                proxy = proxy_mgr.get_proxy_for_account(acc_id) if self.sticky_proxy else None

                loaded.append(
                    Account(
                        id=acc_id,
                        email=email,
                        password=password,
                        token=token,
                        timestamp=ts,
                        assigned_proxy=proxy,
                        max_in_flight=self.max_in_flight_per_account,
                    )
                )

        self.accounts = loaded
        self._rr_index = 0
        return len(loaded)

    async def get_account(
        self,
        is_required: bool = True,
        preferred_account_id: Optional[str] = None,
    ) -> Optional[Account]:
        """获取下一个可用账号。

        若指定 preferred_account_id 且该账号当前可用，优先命中以维持上游 Prompt Cache 粘性；
        若 is_required 为 False 且池为空，返回虚拟匿名账号。
        """
        async with self._lock:
            available = [acc for acc in self.accounts if acc.is_available()]
            if not available:
                if not is_required:
                    # 免登录适配器返回虚拟匿名账号
                    proxy_mgr = get_proxy_manager(self.config)
                    proxy = proxy_mgr.get_proxy_for_account("anonymous") if self.sticky_proxy else None
                    return Account(id="anonymous_user", token="none", assigned_proxy=proxy)
                return None

            if preferred_account_id:
                preferred = next((a for a in available if a.id == preferred_account_id), None)
                if preferred is not None:
                    return preferred

            if self.strategy == "random":
                return random.choice(available)
            elif self.strategy == "least_used":
                return min(available, key=lambda a: a.success_count)
            elif self.strategy == "least_inflight":
                # 削峰防封调度：优先分配在途并发最少、次优考虑成功次数
                return min(available, key=lambda a: (a.in_flight, a.success_count))
            else:
                # 默认 round_robin 轮询
                self._rr_index = (self._rr_index + 1) % len(available)
                return available[self._rr_index]

    @asynccontextmanager
    async def session_slot(self, account: Account) -> AsyncGenerator[Account, None]:
        """为单次请求建立在途槽位租约，确保异常或断连时安全回收并发计数。"""
        account.in_flight += 1
        try:
            yield account
        finally:
            account.in_flight = max(0, account.in_flight - 1)

    def update_account_token(self, account: Account, new_token: str):
        """更新账号凭据并持久化回写至 accounts.txt。"""
        account.token = new_token
        account.status = "active"
        account.fail_count = 0
        account.cooldown_until = 0.0
        self.save_accounts()

    def save_accounts(self, file_path: Optional[str] = None):
        """将当前内存账号池最新凭据通过跨进程原子锁安全回写到 accounts.txt。"""
        target_path = Path(file_path or self.accounts_file)
        lines = []
        for a in self.accounts:
            if a.email and a.password:
                lines.append(f"{a.email}----{a.password}----{a.token}----{a.timestamp or time.strftime('%Y-%m-%d %H:%M:%S')}")
            elif a.email:
                lines.append(f"{a.email}----{a.token}")
            else:
                lines.append(a.token)
        try:
            content = ("\n".join(lines) + "\n") if lines else ""
            with interprocess_file_lock(target_path):
                atomic_write_text_safe(target_path, content)
        except Exception:
            pass

    def add_account_runtime(
        self,
        *,
        token: str,
        email: str = "",
        password: str = "",
        extra: Optional[Dict[str, Any]] = None,
        persist: bool = True,
    ) -> Account:
        """运行时热添加或覆盖同 ID 账号，并可选持久化至 accounts.txt。"""
        clean_token = str(token or "").strip()
        clean_email = str(email or "").strip()
        acc_id = clean_email or (clean_token[:16] if clean_token else f"acc_{len(self.accounts) + 1}")
        proxy_mgr = get_proxy_manager(self.config)
        proxy = proxy_mgr.get_proxy_for_account(acc_id) if self.sticky_proxy else None
        ts = time.strftime("%Y-%m-%d %H:%M:%S")

        existing = next((a for a in self.accounts if a.id == acc_id), None)
        if existing:
            existing.token = clean_token
            existing.email = clean_email or existing.email
            existing.password = password or existing.password
            existing.timestamp = ts
            existing.status = "active"
            existing.cooldown_until = 0.0
            existing.fail_count = 0
            existing.assigned_proxy = proxy
            if extra:
                existing.extra.update(extra)
            acc = existing
        else:
            acc = Account(
                id=acc_id,
                email=clean_email,
                password=password,
                token=clean_token,
                timestamp=ts,
                assigned_proxy=proxy,
                max_in_flight=self.max_in_flight_per_account,
                extra=dict(extra or {}),
            )
            self.accounts.append(acc)

        if persist:
            self.save_accounts()
        return acc

    def remove_account_runtime(self, account_id: str, persist: bool = True) -> bool:
        """运行时热移除账号并可选回写 accounts.txt。"""
        before = len(self.accounts)
        self.accounts = [a for a in self.accounts if a.id != account_id]
        if len(self.accounts) == before:
            return False
        if persist:
            self.save_accounts()
        return True

    def reset_account_status(self, account_id: str) -> bool:
        """立即重置指定账号的冷却/失效状态为可用。"""
        target = next((a for a in self.accounts if a.id == account_id), None)
        if not target:
            return False
        target.status = "active"
        target.cooldown_until = 0.0
        target.fail_count = 0
        return True

    def set_account_status(
        self,
        account_id: str,
        status: str,
        cooldown_seconds: int = 0,
        extra: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """运行时设置账号状态（供额度轮转使用），不写入 accounts.txt。"""
        if status not in ("active", "cooling_down", "dead"):
            return False
        target = next((a for a in self.accounts if a.id == account_id), None)
        if not target:
            return False
        target.status = status
        if status == "cooling_down":
            target.cooldown_until = time.time() + max(0, int(cooldown_seconds or 0))
        else:
            target.cooldown_until = 0.0
        if status == "active":
            target.fail_count = 0
        if extra:
            target.extra.update(extra)
        return True

    def report_success(self, account: Account):
        """上报调用成功。"""
        account.success_count += 1
        account.fail_count = 0
        account.status = "active"

    def report_429(self, account: Account, cooldown_seconds: Optional[int] = None):
        """上报限流 (429 Too Many Requests)，置入冷却期。"""
        cd = cooldown_seconds or self.cooldown_on_429
        account.status = "cooling_down"
        account.cooldown_until = time.time() + cd
        account.fail_count += 1

    def report_error(self, account: Account, is_fatal: bool = False):
        """上报错误。若是严重鉴权失效 (如 401 彻底拉黑)，直接标记为 dead。"""
        account.fail_count += 1
        if is_fatal:
            account.status = "dead"
        else:
            account.status = "cooling_down"
            account.cooldown_until = time.time() + self.cooldown_on_error

    def get_stats(self) -> Dict[str, Any]:
        """统计账号池当前各状态数量。"""
        now = time.time()
        total = len(self.accounts)
        active = sum(1 for a in self.accounts if a.is_available())
        cooling = sum(1 for a in self.accounts if a.status == "cooling_down" and not a.is_available())
        dead = sum(1 for a in self.accounts if a.status == "dead")
        return {
            "total": total,
            "available": active,
            "cooling_down": cooling,
            "dead": dead,
            "accounts": [
                {
                    "id": a.id,
                    "status": a.status,
                    "cooldown_remaining": max(0, int(a.cooldown_until - now)) if a.status == "cooling_down" else 0,
                    "proxy": a.assigned_proxy,
                    "success": a.success_count,
                    "fail": a.fail_count,
                    "in_flight": a.in_flight,
                    "max_in_flight": a.max_in_flight,
                    "quota_exhausted": bool(a.extra.get("quota_exhausted")),
                }
                for a in self.accounts
            ],
        }


# 全局单例
_account_pool: Optional[AccountPool] = None


def get_account_pool(config: Optional[Dict[str, Any]] = None) -> AccountPool:
    global _account_pool
    if _account_pool is None:
        _account_pool = AccountPool(config)
    return _account_pool
