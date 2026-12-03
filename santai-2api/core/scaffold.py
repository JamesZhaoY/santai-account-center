"""一键派生脚手架 (Scaffolder)。

支持从母港 2api-template 一键派生独立的 2API 项目至 D:\\VsCodeProjects\\<name>-2api/。
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from colorama import Fore, init

init(autoreset=True)


def scaffold_project(name: str, upstream_url: str = "") -> str:
    """派生新独立工程。"""
    site_clean = name.strip().lower().replace("_", "-")
    if not site_clean.endswith("-2api"):
        site_name = f"{site_clean}-2api"
    else:
        site_name = site_clean

    target_dir = Path("D:/VsCodeProjects") / site_name
    if target_dir.exists():
        print(f"{Fore.YELLOW}[!] 目标目录已存在: {target_dir}")
        return str(target_dir)

    mother_root = Path(__file__).resolve().parent.parent
    print(f"\n{Fore.CYAN}[*] 正在派生独立 2API 项目至: {target_dir}")

    # 1. 创建基础目录结构
    for sub in ["core", "providers", "web", "tests", "scratch", "results/errors", "results/logs"]:
        (target_dir / sub).mkdir(parents=True, exist_ok=True)
    (target_dir / "scratch" / "README.md").write_text(
        "# 临时调试脚本隔离区\n抓包样本、探针与一次性调试脚本统一放这里，严禁散落在工程根目录。\n",
        encoding="utf-8",
    )

    # 2. 复制 core 文件与内置单屏控制台 (web/console.html)
    src_core = mother_root / "core"
    for f in src_core.glob("*.py"):
        shutil.copy2(f, target_dir / "core" / f.name)
    src_console = mother_root / "web" / "console.html"
    if src_console.exists():
        shutil.copy2(src_console, target_dir / "web" / "console.html")

    # 3. 复制公共基础文件与专属审计 Skill
    for base_file in [".gitignore", "requirements.txt", "accounts.example.txt"]:
        src_f = mother_root / base_file
        if src_f.exists():
            shutil.copy2(src_f, target_dir / base_file)

    for skill_name in ("2api-project-audit", "2api-compound"):
        src_skill = mother_root / ".agents" / "skills" / skill_name
        if src_skill.exists():
            dst_skill = target_dir / ".agents" / "skills" / skill_name
            dst_skill.parent.mkdir(parents=True, exist_ok=True)
            if dst_skill.exists():
                shutil.rmtree(dst_skill)
            shutil.copytree(src_skill, dst_skill)

    # 4. 生成新适配器 providers/<name>.py
    clean_provider_name = site_clean.replace("-2api", "").replace("-", "_")
    provider_code = f'''"""适配器：{site_name}

对接上游: {upstream_url or "https://target-upstream.com"}
"""

from __future__ import annotations

import time
import uuid
from typing import Any, AsyncGenerator, Dict, List
from core.adapter import BaseToApiAdapter
from core.openai_schema import ChatCompletionRequest, ChatCompletionResponse, Choice, ChoiceMessage, UsageInfo
from core.protocol import UpstreamClient
from core.sse import format_openai_chunk, sse_done


class Adapter(BaseToApiAdapter):
    name = "{clean_provider_name}"
    models = ["{clean_provider_name}-latest", "{clean_provider_name}-pro"]

    def __init__(self, config: Dict[str, Any] | None = None):
        super().__init__(config)
        self.upstream_url = "{upstream_url or 'https://api.upstream.com/v1/chat'}"

    async def chat_completion(
        self, request: ChatCompletionRequest, account: Any
    ) -> ChatCompletionResponse:
        """非流式调用示例。"""
        # client = UpstreamClient(proxy=account.assigned_proxy)
        # TODO: 组织真实上游 Payload 与鉴权头 (account.token)
        answer = f"[{clean_provider_name}] 账号 {{account.id}} 成功响应: {{request.messages[-1].content}}"
        return ChatCompletionResponse(
            model=request.model,
            choices=[Choice(index=0, message=ChoiceMessage(content=answer))],
            usage=UsageInfo(prompt_tokens=10, completion_tokens=20, total_tokens=30),
        )

    async def stream_chat_completion(
        self, request: ChatCompletionRequest, account: Any
    ) -> AsyncGenerator[str, None]:
        """流式调用示例 (包含会话阅后即焚防堆积闭环)。"""
        conv_id = f"conv_{{uuid.uuid4().hex[:12]}}"
        chunk_id = f"chatcmpl-{{uuid.uuid4().hex[:12]}}"
        try:
            yield format_openai_chunk(chunk_id, request.model, role="assistant")

            # 示例流式输出
            sample_text = f"你好！这是来自 {clean_provider_name} 的流式响应。使用账号: {{account.id}}"
            for word in sample_text:
                yield format_openai_chunk(chunk_id, request.model, content=word)

            yield format_openai_chunk(chunk_id, request.model, finish_reason="stop")
            yield sse_done()
        finally:
            # 阅后即焚：物理销毁远端临时会话，防止在目标站堆积导致账号被风控封禁
            # await self._destroy_conversation(conv_id, account)
            pass
'''
    (target_dir / "providers" / f"{clean_provider_name}.py").write_text(provider_code, encoding="utf-8")
    (target_dir / "providers" / "__init__.py").write_text("", encoding="utf-8")

    # 5. 生成项目专用 config.json
    cfg = {
        "server": {
            "host": "0.0.0.0",
            "port": 8000,
            "api_key": "",
            "workers": 1,
            "cors_origins": ["*"],
            "heartbeat_interval": 15
        },
        "provider": {
            "name": clean_provider_name,
            "upstream_url": upstream_url,
            "timeout": 60,
            "stream_timeout": 120
        },
        "pool": {
            "accounts_file": "accounts.txt",
            "strategy": "least_inflight",
            "cooldown_on_429": 120,
            "cooldown_on_error": 30,
            "max_retries": 3,
            "sticky_proxy": True,
            "sticky_session": True
        },
        "proxy": {
            "mode": "pool",
            "custom_url": "",
            "easy_proxies": {
                "pool_url": "http://127.0.0.1:2323",
                "sticky_base": "http://127.0.0.1:",
                "start_port": 24000,
                "end_port": 24112
            }
        }
    }
    with open(target_dir / "config.json", "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)

    # 6. 生成主入口 main.py
    shutil.copy2(mother_root / "main.py", target_dir / "main.py")

    # 7. 生成独立运行脚本 run.bat (强制 CRLF，避免 cmd.exe 语法错位)
    run_bat_content = (
        "@echo off\r\n"
        "chcp 65001 >nul\r\n"
        f"title {site_name} Service\r\n"
        "echo ========================================================\r\n"
        f"echo   Starting {site_name} (FastAPI Server on :8000)\r\n"
        "echo ========================================================\r\n"
        "python main.py --serve\r\n"
        "pause\r\n"
    )
    (target_dir / "run.bat").write_bytes(run_bat_content.encode("utf-8"))

    # 8. 生成专用 README.md
    readme_content = f"""# {site_name}

基于 2api-template 派生的独立 2API 服务，将 {clean_provider_name} 逆向转化为标准 OpenAI / Anthropic / Responses 接口，并内置单屏监控控制台。

## 快速上手
1. 配置 accounts.txt（免登站点可跳过）
2. 运行体检: `python main.py --doctor`
3. 启动服务: `python main.py --serve` (或双击 run.bat)
4. 浏览器打开 `http://127.0.0.1:8000/` 进入内置监控控制台（实时滚动调用流、趋势图、账号测活/换票、黑匣子与热配置）
5. 测试对话: `python main.py --test-chat --prompt "Hello"`
"""
    (target_dir / "README.md").write_text(readme_content, encoding="utf-8")

    # 9. 生成子项目 AI 指南 (AGENTS.md 给 Codex，CLAUDE.md 引用同一份给 Claude Code)
    agents_content = f"""# {site_name} AI 指南

派生自 `2api-template` 母港的独立 2API 工程。上游：{upstream_url or "待填写"}

## 1. 边界
- 只改 `providers/{clean_provider_name}.py` 与本工程配置；`core/` 是派生时的母港副本。
- 通用能力（新协议转译、新风控对抗）回母港 `{mother_root}` 实现并补测试，不要只修本地副本。
- 抓包样本、探针、一次性脚本放 `scratch/`；根目录只保留 `main.py`、`config.json`、`run.bat`。

## 2. 适配器必做项
1. 继承 `BaseToApiAdapter`，实现 `chat_completion` 与 `stream_chat_completion`。
2. 上游会创建远端会话 → 在 `finally` 中物理删除（阅后即焚），防止会话堆积触发封号。
3. 凭据会过期 → 实现 `refresh_account(account)`；server 捕获 401 后自动换票、回写 `accounts.txt` 并重试。
4. 免登上游 → `is_account_required = False`。
5. 上游正文混入 `<think>`/`<thought>` → 用 `core.sse.ThinkTagSplitter` 拆成 `reasoning_content`。
6. 上游请求统一走 `core.protocol.UpstreamClient(proxy=account.assigned_proxy)`，保持账号粘性 IP。

## 3. 常用命令
```bash
python main.py --doctor                         # 依赖 / 代理 / 账号池体检
python main.py --test-chat --prompt "Hello"     # 终端流式对话 (--no-stream 测非流式)
python main.py --serve                          # 启动服务 :8000 (或双击 run.bat)
python main.py --audit                          # 子项目专属审计
```

## 4. 排障与跑通后自动复利（收工门禁）
- 失败现场自动落盘 `results/errors/<timestamp>_<provider>/error.json`，先看黑匣子再改代码。
- **跑通闭环后必须自动回母港完成真复利四部曲才算收工**：
  1. `python main.py --tidy {clean_provider_name} --apply`（收拢临时脚本进 `scratch/`）；
  2. 将跨站通用能力按「1记➔2抽➔3锁」反哺至 `{mother_root}/core/` 并补单测；
  3. 精炼登记 1 行战例至 `{mother_root}/docs/CASE_STUDIES.md`；
  4. 运行 `python main.py --compound {clean_provider_name}` 完成量化核验与 Milestone 打标。
"""
    (target_dir / "AGENTS.md").write_text(agents_content, encoding="utf-8")
    (target_dir / "CLAUDE.md").write_text("@AGENTS.md\n", encoding="utf-8")

    print(f"{Fore.GREEN}[+] 成功派生项目: {target_dir}")
    print(f"[*] 运行指令: cd /d {target_dir} && python main.py --doctor\n")
    return str(target_dir)
