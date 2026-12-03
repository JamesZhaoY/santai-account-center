"""战前极速体检针 (Doctor)。

对运行环境、核心依赖、easy-proxies 代理连通性、本地服务端口与账号池进行一键体检诊断。
"""

from __future__ import annotations

import socket
import sys
import urllib.request
from pathlib import Path
from typing import Any, Dict

from colorama import Fore, Style, init

init(autoreset=True)


def check_port(host: str, port: int) -> bool:
    """检查端口是否被占用 (True 表示空闲可用)。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        res = s.connect_ex((host, port))
        return res != 0


def check_url(url: str, timeout: float = 1.5) -> bool:
    """检查 HTTP 服务连通性。"""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "2api-Doctor/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status in (200, 204, 301, 302, 403, 404, 405)
    except Exception:
        return False


def run_doctor(config: Dict[str, Any]) -> bool:
    """运行完整体检诊断。"""
    print(f"\n{Fore.CYAN}{'='*60}")
    print(f"{Fore.CYAN}  2API 战前极速体检针 (Pre-flight Doctor)")
    print(f"{Fore.CYAN}{'='*60}\n")

    all_ok = True

    # 1. Python 环境与核心依赖
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    print(f"[*] Python 运行环境: {py_ver} ... {Fore.GREEN}OK")

    deps = ["fastapi", "uvicorn", "pydantic", "httpx"]
    for dep in deps:
        try:
            __import__(dep)
            print(f"[*] 核心依赖 [{dep}]: ... {Fore.GREEN}OK")
        except ImportError:
            print(f"[!] 缺失核心依赖 [{dep}]: ... {Fore.RED}FAIL (请运行 pip install {dep})")
            all_ok = False

    try:
        import curl_cffi
        print(f"[*] TLS 指纹拟真库 [curl_cffi]: ... {Fore.GREEN}OK (支持 Chrome/Safari 指纹对抗)")
    except ImportError:
        print(f"[?] TLS 指纹拟真库 [curl_cffi]: ... {Fore.YELLOW}WARN (将降级使用 httpx)")

    # 2. 本地端口可用性
    srv_cfg = config.get("server", {})
    host = srv_cfg.get("host", "0.0.0.0")
    port = int(srv_cfg.get("port", 8000))
    # 绑定检测
    target_host = "127.0.0.1" if host in ("0.0.0.0", "") else host
    port_free = check_port(target_host, port)
    if port_free:
        print(f"[*] 服务监听端口 [:{port}]: ... {Fore.GREEN}OK (端口空闲)")
    else:
        print(f"[?] 服务监听端口 [:{port}]: ... {Fore.YELLOW}OCCUPIED (可能有已运行实例)")

    # 3. easy-proxies 中央 IP 调度中枢
    proxy_cfg = config.get("proxy", {})
    mode = proxy_cfg.get("mode", "pool")
    easy = proxy_cfg.get("easy_proxies", {})
    pool_url = easy.get("pool_url", "http://127.0.0.1:2323")
    sticky_test = f"{easy.get('sticky_base', 'http://127.0.0.1:')}{easy.get('start_port', 24000)}"

    if mode in ("pool", "sticky"):
        print(f"\n[*] 检查中央 IP 调度中枢 (easy-proxies @ D:\\Softwares\\easy-proxies):")
        pool_ok = check_url(pool_url)
        if pool_ok:
            print(f"    - 统一轮换池 ({pool_url}): ... {Fore.GREEN}ONLINE")
        else:
            print(f"    - 统一轮换池 ({pool_url}): ... {Fore.YELLOW}OFFLINE (如需代理请启动 easy-proxies)")

        sticky_ok = check_url(sticky_test)
        if sticky_ok:
            print(f"    - 粘性多通道 (:24000~24112): ... {Fore.GREEN}ONLINE")
        else:
            print(f"    - 粘性多通道 (:24000~24112): ... {Fore.YELLOW}OFFLINE")
    else:
        print(f"[*] 代理模式: {mode} (直连或自定义)")

    # 4. 账号池状态检查
    provider_name = config.get("provider", {}).get("name", "mock_demo")
    adapter_cls = None
    adapter_inst = None
    try:
        mod = __import__(f"providers.{provider_name}", fromlist=["Adapter"])
        adapter_cls = getattr(mod, "Adapter", None)
        if adapter_cls:
            adapter_inst = adapter_cls(config)
    except Exception:
        pass

    is_acc_req = getattr(adapter_inst, "is_account_required", True)

    acc_file = config.get("pool", {}).get("accounts_file", "accounts.txt")
    acc_path = Path(acc_file)
    print(f"\n[*] 检查账号池配置 [{acc_file}]:")
    if not is_acc_req:
        print(f"    - 免登适配器模式 ({provider_name}): ... {Fore.GREEN}OK (零账号成本，开箱即用)")
    elif acc_path.exists():
        from core.pool import get_account_pool
        pool = get_account_pool(config)
        stats = pool.get_stats()
        print(f"    - 账号总量: {stats['total']} 个")
        print(f"    - 可用账号: {Fore.GREEN}{stats['available']} 个")
        print(f"    - 冷却中:   {Fore.YELLOW}{stats['cooling_down']} 个")
        print(f"    - 已失效:   {Fore.RED}{stats['dead']} 个")
        if stats["available"] == 0:
            print(f"    {Fore.YELLOW}[!] 当前无可用账号，请先在 accounts.txt 填充凭据！")
    else:
        print(f"    {Fore.RED}[!] 账号池文件不存在，请从 register-template 导出或创建 accounts.txt！")
        all_ok = False

    # 5. 提供商适配器加载检查
    print(f"\n[*] 检查适配器 [providers/{provider_name}.py]:")
    if adapter_cls and adapter_inst:
        print(f"    - 适配器类: {adapter_cls.__name__} ... {Fore.GREEN}OK")
        print(f"    - 支持模型: {adapter_inst.models}")
    else:
        print(f"    {Fore.RED}[!] providers/{provider_name}.py 加载失败或未定义 Adapter 类！")
        all_ok = False

    print(f"\n{Fore.CYAN}{'='*60}")
    if all_ok:
        print(f"{Fore.GREEN}  体检结论: 状态健康，随时可执行 python main.py --serve 启动服务！")
    else:
        print(f"{Fore.YELLOW}  体检结论: 存在警告或缺失项，请参考上述提示处理。")
    print(f"{Fore.CYAN}{'='*60}\n")
    return all_ok
