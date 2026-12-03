"""2api-template 主入口 (CLI 统一驱动)。

用法示例：
    python main.py --doctor                               # 战前极速体检
    python main.py --serve                                # 启动 2API 服务 (默认 :8000)
    python main.py --web                                  # 启动可视化控制台与演练场 (默认 :19999)
    python main.py --probe https://duckduckgo.com         # 上游 WAF 与全链路探测针
    python main.py --import-curl --curl-name my_chat      # F12 cURL 吸管一键转录适配器
    python main.py --test-chat --prompt "你好"            # 终端流式对话验活
    python main.py --verify-pool                          # 检查账号池健康状态
    python main.py --scaffold grok --upstream https://... # 派生独立项目
    python main.py --sync-accounts <path_to_accounts.txt> # 同步/导入 register-template 产出
    python main.py --compound <site>                      # 复利回哺核验与 Milestone 附注打标
    python main.py --tidy <site> [--apply]                # 子工程根目录游离脚本收拢至 scratch/
    python main.py --share-zip <project_dir>              # 一键脱敏打包导出至桌面 ZIP
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import sys
from pathlib import Path

# 将当前目录加入模块搜索路径
sys.path.insert(0, str(Path(__file__).resolve().parent))

from core.doctor import run_doctor
from core.pool import get_account_pool
from core.scaffold import scaffold_project
from core.tester import test_chat


def load_config(config_path: str = "config.json") -> dict:
    """加载配置文件，若不存在则回退至 config.example.json。"""
    p = Path(config_path)
    if not p.exists():
        example_p = Path("config.example.json")
        if example_p.exists():
            shutil.copy2(example_p, p)
        else:
            raise FileNotFoundError("未找到 config.json 或 config.example.json")
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)


def load_adapter(provider_name: str, config: dict):
    """动态加载 providers/<provider_name>.py 中的 Adapter 类。"""
    try:
        mod = __import__(f"providers.{provider_name}", fromlist=["Adapter"])
    except ImportError as e:
        sys.exit(
            f"[!] 找不到提供商适配器 providers/{provider_name}.py\n"
            f"    提示: 请检查 providers/ 目录或运行 python main.py --scaffold 创建\n"
            f"    原始错误: {e}"
        )
    cls = getattr(mod, "Adapter", None)
    if not cls:
        sys.exit(f"[!] providers/{provider_name}.py 中未定义 Adapter 类")
    return cls(config)


def main() -> int:
    parser = argparse.ArgumentParser(description="2api-template: 通用 2API 母港框架")
    parser.add_argument("--config", default="config.json", help="配置文件路径 (默认 config.json)")
    parser.add_argument("--doctor", action="store_true", help="执行战前极速体检针")
    parser.add_argument("--serve", action="store_true", help="启动 FastAPI 2API 服务")
    parser.add_argument("--web", action="store_true", help="启动可视化管理大盘与实时演练场 (默认 :19999)")
    parser.add_argument("--host", default="", help="覆盖监听主机 (如 0.0.0.0)")
    parser.add_argument("--port", type=int, default=0, help="覆盖监听端口 (serve: 8000, web: 19999)")
    parser.add_argument("--provider", default="", help="覆盖使用的提供商适配器名称 (如 duckduckgo / mock_demo)")
    parser.add_argument("--probe", default="", help="深度探测目标上游 WAF、TLS 指纹与协议支持 (如 --probe https://duckduckgo.com)")
    parser.add_argument("--import-curl", nargs="?", const="interactive", help="F12 cURL 吸管一键转录适配器 (可交互式输入或传字符串)")
    parser.add_argument("--curl-file", default="", help="从指定文件读取 cURL 命令内容进行转录")
    parser.add_argument("--curl-name", default="custom_ai", help="配合 --import-curl 指定生成的适配器名称")
    parser.add_argument("--test-chat", action="store_true", help="在终端执行对话测试")
    parser.add_argument("--prompt", default="你好！请用一句话介绍你自己并写一首极简五言绝句", help="对话测试提示词")
    parser.add_argument("--model", default="", help="指定测试调用的模型名称")
    parser.add_argument("--no-stream", action="store_true", help="对话测试使用非流式响应")
    parser.add_argument("--verify-pool", action="store_true", help="查看账号池各账号状态与统计")
    parser.add_argument("--scaffold", default="", help="派生独立 2API 项目 (如 --scaffold grok)")
    parser.add_argument("--upstream", default="", help="配合 --scaffold 指定目标上游地址")
    parser.add_argument("--sync-accounts", default="", help="从指定文件同步/追加账号至本工程 accounts.txt")
    parser.add_argument("--sync-from-register", default="", help="从 register-template 注册母港或派生子工程自动同步账号凭据")
    parser.add_argument("--audit", action="store_true", help="执行 2API 项目专属漏洞排查与逻辑优化审计")
    parser.add_argument("--audit-tests", action="store_true", help="配合 --audit 在母港模式下同步执行 pytest 离线回归测试")
    parser.add_argument("--compound", default="", help="复利回哺核验与 Milestone 打标 (如 --compound factory)")
    parser.add_argument("--tag-version", default="v1.0", help="配合 --compound 指定标签版本后缀 (默认 v1.0)")
    parser.add_argument("--tidy", default="", help="扫描子工程根目录游离调试脚本 (默认只读预览，加 --apply 移入 scratch/)")
    parser.add_argument("--apply", action="store_true", help="配合 --tidy 实际执行移动")
    parser.add_argument("--share-zip", default="", help="将指定 2API 子工程安全脱敏打包导出至桌面 ZIP")
    parser.add_argument("--zip-out", default="", help="配合 --share-zip 指定自定义 ZIP 输出路径")
    parser.add_argument("--include-auth", action="store_true", help="配合 --share-zip（仅用户明确授权时）保留账号凭据但仍剥离日志与数据库")
    parser.add_argument("--keep-readme", action="store_true", help="配合 --share-zip 保留原工程 README.md")

    args = parser.parse_args()

    # 0. 自动化审计执行
    if args.audit:
        root_dir = Path(__file__).resolve().parent
        audit_script = root_dir / ".agents" / "skills" / "2api-project-audit" / "scripts" / "audit.py"
        if audit_script.exists():
            import subprocess
            cmd = [sys.executable, str(audit_script), str(root_dir)]
            if args.audit_tests:
                cmd.append("--run-tests")
            return subprocess.call(cmd)
        else:
            print(f"[!] 未找到审计脚本: {audit_script}")
            return 1

    # 0.1 复利回哺与 Milestone 打标 (--compound)
    if args.compound:
        from core.compound import run_compound_backfeed
        return run_compound_backfeed(args.compound, tag_version=args.tag_version)

    # 0.2 子工程根目录洁癖收拢 (--tidy)
    if args.tidy:
        from core.compound import run_tidy_subproject
        return run_tidy_subproject(args.tidy, apply=args.apply)

    # 0.3 安全脱敏打包导出至桌面 ZIP (--share-zip)
    if args.share_zip:
        root_dir = Path(__file__).resolve().parent
        zip_script = root_dir / ".agents" / "skills" / "2api-share-zip" / "scripts" / "export_share_zip.py"
        if not zip_script.exists():
            print(f"[!] 未找到打包脚本: {zip_script}")
            return 1
        import subprocess
        cmd = [sys.executable, str(zip_script), "--project", args.share_zip]
        if args.zip_out:
            cmd.extend(["--output", args.zip_out])
        if args.include_auth:
            cmd.append("--include-auth")
        if args.keep_readme:
            cmd.append("--keep-readme")
        return subprocess.call(cmd)

    # 1. 深度链路与 WAF 探测针
    if args.probe:
        from core.probe import probe_upstream
        cfg = load_config(args.config)
        proxy = cfg.get("proxy", {}).get("custom_url") or None
        asyncio.run(probe_upstream(args.probe, proxy=proxy))
        return 0

    # 2. cURL 吸管一键转录
    if args.import_curl or args.curl_file:
        from core.curl_parser import import_curl_to_adapter
        curl_text = ""
        if args.curl_file:
            p = Path(args.curl_file)
            if not p.exists():
                print(f"[!] 找不到 cURL 文件: {p}")
                return 1
            curl_text = p.read_text(encoding="utf-8")
        elif args.import_curl == "interactive":
            print("\n[*] 请粘贴浏览器 F12 的 'Copy as cURL' 内容，输入完成后回车并在新行按 Ctrl+Z (Windows) 或 Ctrl+D 结束：")
            curl_text = sys.stdin.read()
        else:
            curl_text = args.import_curl

        if not curl_text.strip():
            print("[!] 未检测到有效的 cURL 输入")
            return 1

        out_path = import_curl_to_adapter(curl_text, args.curl_name)
        print(f"\n[+] 成功通过 cURL 吸管生成适配器: {out_path}")
        print(f"[*] 立即测试命令: python main.py --provider {args.curl_name} --doctor\n")
        return 0

    # 3. 派生独立项目
    if args.scaffold:
        scaffold_project(args.scaffold, args.upstream)
        return 0

    # 加载配置
    cfg = load_config(args.config)

    # 覆盖配置项
    if args.provider:
        cfg.setdefault("provider", {})["name"] = args.provider
    if args.host:
        cfg.setdefault("server", {})["host"] = args.host

    # 4. 体检针
    if args.doctor:
        run_doctor(cfg)
        return 0

    # 5. 同步账号池
    if args.sync_accounts:
        src = Path(args.sync_accounts)
        dest = Path(cfg.get("pool", {}).get("accounts_file", "accounts.txt"))
        if not src.exists():
            print(f"[!] 源账号文件不存在: {src}")
            return 1
        with open(src, "r", encoding="utf-8", errors="ignore") as f_in:
            content = f_in.read()
        with open(dest, "a", encoding="utf-8") as f_out:
            f_out.write("\n" + content)
        print(f"[+] 成功从 {src} 同步账号数据至 {dest}")
        return 0

    # 5.1 自动化注册工程闭环同步 (--sync-from-register)
    if args.sync_from_register:
        from core.sync import sync_accounts_from_register
        acc_file = cfg.get("pool", {}).get("accounts_file", "accounts.txt")
        result = sync_accounts_from_register(args.sync_from_register, acc_file)
        if not result["success"]:
            print(f"[!] 闭环同步失败: {result['error']}")
            return 1
        print(f"\n[+] 成功从注册工程闭环同步凭据至: {result['dest_file']}")
        print(f"    - 来源文件: {result['source_file']}")
        print(f"    - 扫描账号: {result['scanned']} 个")
        print(f"    - 成功上号: {result['added']} 个")
        print(f"    - 自动去重: {result['duplicates']} 个")

        # 触发热重载与粘性代理更新
        pool = get_account_pool(cfg)
        pool.load_accounts()
        stats = pool.get_stats()
        print(f"\n[*] 2API 账号池热重载完成: 当前共 {stats['total']} 个账号 (可用: {stats['available']})")
        return 0

    # 6. 检查账号池
    if args.verify_pool:
        pool = get_account_pool(cfg)
        stats = pool.get_stats()
        print("\n================== 账号池健康台账 ==================")
        print(f"账号总量: {stats['total']} | 可用: {stats['available']} | 冷却中: {stats['cooling_down']} | 失效: {stats['dead']}")
        print("---------------------------------------------------")
        for acc in stats["accounts"]:
            print(f"[{acc['status'].upper():12}] ID: {acc['id']:<24} 成功: {acc['success']:<4} 失败: {acc['fail']:<4} 代理: {acc['proxy']}")
        print("===================================================\n")
        return 0

    provider_name = cfg.get("provider", {}).get("name", "mock_demo")
    adapter = load_adapter(provider_name, cfg)
    pool = get_account_pool(cfg)

    # 7. 对话测试
    if args.test_chat:
        stream_mode = not args.no_stream
        asyncio.run(test_chat(adapter, pool, prompt=args.prompt, model=args.model, stream=stream_mode))
        return 0

    # 8. 可视化 Web 控制台与演练场
    if args.web:
        from web.server import start_web_server
        web_port = args.port if args.port > 0 else 19999
        start_web_server(cfg, adapter, pool, port=web_port)
        return 0

    # 9. 启动核心 2API 服务 (默认动作或 --serve)
    if args.serve or len(sys.argv) == 1:
        import uvicorn
        from core.server import create_app

        srv_cfg = cfg.get("server", {})
        host = args.host or os.environ.get("HOST") or srv_cfg.get("host", "0.0.0.0")
        port = args.port if args.port > 0 else int(os.environ.get("PORT") or srv_cfg.get("port", 8000))
        workers = int(srv_cfg.get("workers", 1))

        app = create_app(cfg, adapter, pool)

        print(f"\n=======================================================")
        print(f"  登记控制台 + 2API 已合并为单进程")
        print(f"  - 监听地址: http://{host}:{port}")
        print(f"  - 适配提供商: {adapter.name} (模型: {adapter.models})")
        print(f"  - 账号池状态: {pool.get_stats()['available']}/{pool.get_stats()['total']} 个可用")
        print(f"  - 登记控制台: http://127.0.0.1:{port}/")
        print(f"  - 网关控制台: http://127.0.0.1:{port}/gw/")
        print(f"  - API 端点: http://127.0.0.1:{port}/v1/chat/completions")
        print(f"  - Responses 端点: http://127.0.0.1:{port}/v1/responses")
        print(f"  - 模型列表: http://127.0.0.1:{port}/v1/models")
        print(f"  - Anthropic 兼容端点: http://127.0.0.1:{port}/v1/messages")
        print(f"  - 生图接口: http://127.0.0.1:{port}/v1/images/generations")
        print(f"=======================================================\n")

        uvicorn.run(app, host=host, port=port, workers=workers)
        return 0

    return 0


if __name__ == "__main__":
    sys.exit(main())
