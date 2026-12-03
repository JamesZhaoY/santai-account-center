"""代理调度模块。

与中央 IP 调度中枢 (easy-proxies, D:\\Softwares\\easy-proxies) 保持完全调用契约一致：
1. 统一轮换池 (单次请求换 IP): http://127.0.0.1:2323
2. 多通道独享端口 (单号粘性防连坐): http://127.0.0.1:24000 ~ 24112 (113 个节点)
3. 直连模式 (direct) 与自定义代理 (custom)
"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, Optional


class ProxyManager:
    """代理管理器，支持根据账号哈希分配固定独享端口或走全局轮换池。"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        cfg = config or {}
        proxy_cfg = cfg.get("proxy", {})
        default_mode = "sticky" if cfg.get("pool", {}).get("sticky_proxy") else "pool"
        self.mode = proxy_cfg.get("mode", default_mode)  # pool | sticky | direct | custom
        self.custom_url = proxy_cfg.get("custom_url", "")
        easy = proxy_cfg.get("easy_proxies", {})
        self.pool_url = easy.get("pool_url", "http://127.0.0.1:2323")
        self.sticky_base = easy.get("sticky_base", "http://127.0.0.1:")
        self.start_port = int(easy.get("start_port", 24000))
        self.end_port = int(easy.get("end_port", 24112))
        self.total_channels = max(1, self.end_port - self.start_port + 1)

    def get_proxy_for_account(self, account_identifier: str) -> Optional[str]:
        """为特定账号分配代理 URL。

        若 mode == 'sticky'，使用哈希固定映射到 [24000, 24112] 某特定端口，
        保证该账号后续请求始终来自同一个出口 IP，避免因 IP 跳跃被风控拉黑。
        """
        if self.mode == "direct":
            return None
        if self.mode == "custom" and self.custom_url:
            return self.custom_url
        if self.mode == "sticky":
            # 根据标识符计算哈希槽位
            h = int(hashlib.md5(account_identifier.encode("utf-8")).hexdigest(), 16)
            port = self.start_port + (h % self.total_channels)
            return f"{self.sticky_base}{port}"
        # 默认 pool
        return self.pool_url


# 全局单例
_proxy_manager: Optional[ProxyManager] = None


def get_proxy_manager(config: Optional[Dict[str, Any]] = None) -> ProxyManager:
    global _proxy_manager
    if config:
        return ProxyManager(config)
    if _proxy_manager is None:
        _proxy_manager = ProxyManager(config)
    return _proxy_manager
