"""上游 WAF 与全链路深度探测针 (Upstream WAF & Protocol Prober)。

拒绝半截探针：
1. 原生 Python OpenSSL vs Chrome 124 BoringSSL (TLS JA3/JA4) 握手对比
2. 真实 POST / OPTIONS 预检穿透测试：精准识别目标站是否“GET 畅通但 POST 上盾”
3. Cloudflare 5s / Turnstile / Akamai / Datadome / AWS WAF 深度指纹识别
4. 智能推荐 2API 架构选型与破局策略
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from colorama import Fore, Style, init

init(autoreset=True)


async def probe_upstream(url: str, proxy: Optional[str] = None) -> Dict[str, Any]:
    """执行拒绝半截探针的深度全链路探测。"""
    parsed = urlparse(url)
    domain = parsed.netloc or url
    print(f"\n{Fore.CYAN}{'='*70}")
    print(f"{Fore.CYAN}  2API 上游 WAF 与全链路深度探测针 (Deep Protocol Prober)")
    print(f"{Fore.CYAN}  目标地址: {Fore.YELLOW}{url}")
    print(f"{Fore.CYAN}{'='*70}\n")

    results: Dict[str, Any] = {
        "url": url,
        "domain": domain,
        "waf": "None",
        "waf_headers": {},
        "python_ssl_ok": False,
        "chrome124_ssl_ok": False,
        "post_status_code": 0,
        "get_pass_post_shield": False,
        "recommendation": "",
    }

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/json,text/event-stream,*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Content-Type": "application/json",
        "Origin": f"{parsed.scheme}://{parsed.netloc}" if parsed.netloc else "https://example.com",
    }

    # 1. 测试原生 Python SSL 客户端 (httpx) - 探测基础 TLS 拦截
    print(f"[*] [探测 1/4] 原生 Python SSL 握手探测 (标准 CPython OpenSSL)...")
    get_py_status = 0
    try:
        import httpx
        t0 = time.time()
        kwargs = {"timeout": 6.0, "follow_redirects": True}
        if proxy:
            kwargs["proxy"] = proxy
        async with httpx.AsyncClient(**kwargs) as client:
            resp_py = await client.get(url, headers=headers)
            py_cost = (time.time() - t0) * 1000
            get_py_status = resp_py.status_code
            results["python_ssl_ok"] = resp_py.status_code in (200, 204, 301, 302, 404, 405)
            print(f"    - 原生握手状态码: HTTP {resp_py.status_code} | 耗时: {py_cost:.1f}ms")
            if resp_py.status_code == 403:
                print(f"    {Fore.RED}[!] 原生 Python 触发 HTTP 403 Forbidden (TLS 指纹直接被 WAF 绞杀)！")
    except Exception as e:
        print(f"    {Fore.YELLOW}[!] 原生 Python 握手失败/超时: {e}")

    # 2. 测试 Chrome 124 TLS 拟真客户端 (curl_cffi) - GET 基础通道
    print(f"\n[*] [探测 2/4] Chrome 124 BoringSSL TLS 指纹拟真 GET 探测 (curl_cffi)...")
    get_cffi_status = 0
    resp_headers = {}
    try:
        from core.protocol import UpstreamClient
        client = UpstreamClient(proxy=proxy, impersonate="chrome124", timeout=8)
        t0 = time.time()
        resp_cffi = await client.get(url, headers=headers)
        cffi_cost = (time.time() - t0) * 1000

        get_cffi_status = getattr(resp_cffi, "status_code", 0)
        resp_headers = getattr(resp_cffi, "headers", {})
        results["chrome124_ssl_ok"] = get_cffi_status in (200, 204, 301, 302, 404, 405)
        print(f"    - 拟真 GET 状态码: {Fore.GREEN}HTTP {get_cffi_status}{Style.RESET_ALL} | 耗时: {cffi_cost:.1f}ms")
    except Exception as e:
        print(f"    {Fore.RED}[!] 拟真 GET 探测异常: {e}")

    # 3. 拒绝半截探针：真实 POST / OPTIONS 业务预检探测
    print(f"\n[*] [探测 3/4] 真实 POST 业务预检探测 (识别'GET 畅通但 POST 上盾')...")
    post_cffi_status = 0
    try:
        client = UpstreamClient(proxy=proxy, impersonate="chrome124", timeout=8)
        t0 = time.time()
        # 发送空探测 payload 与常见聊天参数结构
        probe_payload = {"messages": [{"role": "user", "content": "ping"}], "stream": True}
        resp_post = await client.post(url, headers=headers, json_data=probe_payload)
        post_cost = (time.time() - t0) * 1000

        post_cffi_status = getattr(resp_post, "status_code", 0)
        post_headers = getattr(resp_post, "headers", {})
        results["post_status_code"] = post_cffi_status
        print(f"    - 拟真 POST 状态码: HTTP {post_cffi_status} | 耗时: {post_cost:.1f}ms")

        # 核心判定：“GET 畅通但 POST 上盾”
        # 当 GET 处于放行状态 (200~302)，但 POST 突然变为 403 Forbidden / 503 Service Unavailable / 401 盾页
        if get_cffi_status in (200, 204, 301, 302) and post_cffi_status in (403, 503):
            results["get_pass_post_shield"] = True
            print(f"    {Fore.RED}{Style.BRIGHT}[!] 【深度预警】检测到“GET 畅通但 POST 上盾”现象！")
            print(f"    {Fore.YELLOW}    根因: 目标站对写入方法 (POST) 挂载了 Cloudflare JS Challenge、Turnstile 或 CSRF 强风控。")
        elif post_cffi_status in (400, 422):
            print(f"    {Fore.GREEN}[+] 良好信号: 目标站后端已放行请求并进入参数校验阶段 (HTTP {post_cffi_status})，WAF 未拦截 POST！")
        elif post_cffi_status == 401:
            print(f"    {Fore.GREEN}[+] 良好信号: 接口顺利穿透 WAF，仅需在请求头提供合法 Token / Cookie (HTTP 401)！")
        elif post_cffi_status == 200:
            print(f"    {Fore.GREEN}[+] 极佳信号: 目标接口 POST 完全开放通畅 (HTTP 200)！")

        # 补充合并 Headers 识别
        resp_headers.update(post_headers)
    except Exception as e:
        print(f"    {Fore.YELLOW}[!] POST 业务预检异常: {e}")

    # 4. 深度识别 WAF 盾特征
    print(f"\n[*] [探测 4/4] 上游 WAF 指纹与安全盾深度特征分析...")
    waf_detected = []
    h_lower = {k.lower(): v for k, v in resp_headers.items()}

    # Cloudflare 识别
    if "cf-ray" in h_lower or "cloudflare" in h_lower.get("server", "").lower():
        waf_detected.append("Cloudflare (WAF/CDN)")
        results["waf_headers"]["cf-ray"] = h_lower.get("cf-ray")
        if "cf-mitigated" in h_lower or "cf_clearance" in str(resp_headers) or results["get_pass_post_shield"]:
            waf_detected.append("Cloudflare 5s / Turnstile 人机挑战盾")

    # Akamai 识别
    if "x-akamai-request-id" in h_lower or "akamai" in str(resp_headers).lower():
        waf_detected.append("Akamai Edge Security")

    # Datadome 识别
    if "x-datadome" in h_lower or "datadome" in str(resp_headers).lower():
        waf_detected.append("DataDome Bot Protection")

    # AWS WAF 识别
    if "x-amzn-requestid" in h_lower or "x-amz-cf-id" in h_lower:
        waf_detected.append("AWS CloudFront / WAF")

    results["waf"] = " + ".join(waf_detected) if waf_detected else "无明显公有云 WAF (直连或自建网关)"
    print(f"    - 识别防御盾: {Fore.MAGENTA}{results['waf']}")
    print(f"    - Server 标识: {h_lower.get('server', 'Hidden')}")
    print(f"    - Content-Type: {h_lower.get('content-type', 'Unknown')}")

    # 5. 输出架构选型建议
    print(f"\n{Fore.CYAN}{'-'*70}")
    print(f"{Fore.WHITE}  2API 架构选型与破局推荐 (Architecture Recommendation)")
    print(f"{Fore.CYAN}{'-'*70}")

    if results["get_pass_post_shield"]:
        rec = "【重点攻关】检测到 POST 专属盾：不可使用普通协议发包。推荐使用 cf_bridge 模式（通过无头浏览器完成一次 POST 取票缓存 cf_clearance）+ 绑定粘性独享 IP 端口 (mode='sticky') 破局。"
    elif "Cloudflare 5s" in results["waf"] or "Turnstile" in results["waf"]:
        rec = "推荐架构: CF 桥接或粘性独享 IP 模式 (mode='sticky')，结合浏览器提取 cf_clearance 缓存"
    elif not results["python_ssl_ok"] and results["chrome124_ssl_ok"]:
        rec = "推荐架构: 纯协议拟真模式 (UpstreamClient + impersonate='chrome124')，原生 Python 会被封禁"
    elif "duckduckgo" in domain.lower() or "pollinations" in domain.lower():
        rec = "推荐架构: 零登录免账号模式 (is_account_required=False，零 Token / 零鉴权开箱即用)"
    else:
        rec = "推荐架构: 标准会话转译模式 (SessionKey / Cookie 注入 + 临时会话阅后即焚)"

    results["recommendation"] = rec
    print(f"{Fore.GREEN}{rec}")
    print(f"{Fore.CYAN}{'='*70}\n")
    return results
