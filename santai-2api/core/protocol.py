"""网络与协议层驱动 (基于 curl_cffi 异步 TLS 指纹拟真)。

负责对上游 Web 接口执行拟真 HTTP/SSE 请求，伪装 Chrome 124 浏览器指纹，绕过 Cloudflare 与 Akamai WAF。
"""

from __future__ import annotations

import asyncio
from typing import Any, AsyncGenerator, Dict, Optional

try:
    from curl_cffi.requests import AsyncSession
    HAVE_CURL_CFFI = True
except ImportError:
    HAVE_CURL_CFFI = False
    import httpx


class UpstreamHTTPError(RuntimeError):
    """上游返回 >= 400。server 据 status_code 触发 401 换票 / 429 冷却；body 只写入黑匣子，不进异常消息以免泄露给客户端。
    若 no_cooldown=True（如上游 200 SSE 模型安全拦截空流），仅落黑匣子并向客户端报错，绝不冷却健康账号。
    """

    def __init__(self, status_code: int, body: str = "", *, no_cooldown: bool = False):
        self.status_code = status_code
        self.body = body
        self.no_cooldown = no_cooldown
        super().__init__(f"Upstream HTTP {status_code}")


class UpstreamClient:
    """上游 HTTP / SSE 异步通信客户端。"""

    def __init__(
        self,
        proxy: Optional[str] = None,
        impersonate: str = "chrome124",
        timeout: int = 60,
    ):
        self.proxy = proxy
        self.impersonate = impersonate
        self.timeout = timeout

    def _get_proxies_dict(self) -> Optional[Dict[str, str]]:
        if not self.proxy:
            return None
        return {"http": self.proxy, "https": self.proxy, "all": self.proxy}

    async def post(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[Any] = None,
        timeout: Optional[int] = None,
    ) -> Any:
        """非流式 POST 请求。"""
        t = timeout or self.timeout
        if HAVE_CURL_CFFI:
            async with AsyncSession(
                impersonate=self.impersonate,
                proxies=self._get_proxies_dict(),
                timeout=t,
            ) as session:
                resp = await session.post(url, headers=headers, json=json_data, data=data)
                return resp
        else:
            # httpx fallback
            async with httpx.AsyncClient(proxy=self.proxy, timeout=t) as client:
                resp = await client.post(url, headers=headers, json=json_data, data=data)
                return resp

    async def get(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[int] = None,
    ) -> Any:
        """非流式 GET 请求。"""
        t = timeout or self.timeout
        if HAVE_CURL_CFFI:
            async with AsyncSession(
                impersonate=self.impersonate,
                proxies=self._get_proxies_dict(),
                timeout=t,
            ) as session:
                resp = await session.get(url, headers=headers)
                return resp
        else:
            async with httpx.AsyncClient(proxy=self.proxy, timeout=t) as client:
                resp = await client.get(url, headers=headers)
                return resp

    async def delete(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[int] = None,
    ) -> Any:
        """DELETE 请求 (会话阅后即焚)。"""
        t = timeout or self.timeout
        if HAVE_CURL_CFFI:
            async with AsyncSession(
                impersonate=self.impersonate,
                proxies=self._get_proxies_dict(),
                timeout=t,
            ) as session:
                return await session.delete(url, headers=headers)
        else:
            async with httpx.AsyncClient(proxy=self.proxy, timeout=t) as client:
                return await client.delete(url, headers=headers)

    async def stream_post(
        self,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        timeout: Optional[int] = None,
    ) -> AsyncGenerator[str, None]:
        """流式 POST 请求，逐行产生上游原始 SSE 文本帧。"""
        t = timeout or self.timeout
        if HAVE_CURL_CFFI:
            session = AsyncSession(
                impersonate=self.impersonate,
                proxies=self._get_proxies_dict(),
                timeout=t,
            )
            try:
                resp = await session.post(
                    url,
                    headers=headers,
                    json=json_data,
                    stream=True,
                )
                if resp.status_code >= 400:
                    raise UpstreamHTTPError(resp.status_code, await resp.atext())
                async for chunk in resp.aiter_lines():
                    if chunk:
                        if isinstance(chunk, bytes):
                            line = chunk.decode("utf-8", errors="replace")
                        else:
                            line = str(chunk)
                        yield line
            finally:
                await session.close()
        else:
            async with httpx.AsyncClient(proxy=self.proxy, timeout=t) as client:
                async with client.stream("POST", url, headers=headers, json=json_data) as resp:
                    if resp.status_code >= 400:
                        await resp.aread()
                        raise UpstreamHTTPError(resp.status_code, resp.text)
                    async for line in resp.aiter_lines():
                        if line:
                            yield line


def get_browser_headers(
    impersonate: str = "chrome124",
    platform: str = "Windows",
    accept_json: bool = True,
    origin: Optional[str] = None,
    referer: Optional[str] = None,
) -> Dict[str, str]:
    """生成与 curl_cffi TLS 拟真版本 100% 对齐的现代浏览器 Client-Hints 头部。

    防止 Cloudflare / Akamai WAF 因 TLS JA3/JA4 与 HTTP 头部版本脱节而标记拦截。
    """
    version = "124"
    if "120" in impersonate:
        version = "120"
    elif "110" in impersonate:
        version = "110"

    headers = {
        "sec-ch-ua": f'"Chromium";v="{version}", "Google Chrome";v="{version}", "Not-A.Brand";v="99"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": f'"{platform}"',
        "upgrade-insecure-requests": "1",
        "user-agent": f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{version}.0.0.0 Safari/537.36",
        "accept": "application/json, text/plain, */*" if accept_json else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "sec-fetch-site": "same-origin",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
        "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
    }
    if origin:
        headers["origin"] = origin
    if referer:
        headers["referer"] = referer
    return headers
