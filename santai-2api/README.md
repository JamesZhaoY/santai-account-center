# santai-2api 快速上手指南

本项目是基于 `2api-template` 构建的独立多协议 2API 网关（提供 OpenAI Chat、Anthropic Messages、OpenAI Responses 接口与内置单屏监控控制台）。

---

## 1. 环境准备
- Python 3.10+（推荐 3.11 / 3.12）
- 安装依赖：
  ```bash
  pip install -r requirements.txt
  ```

## 2. 配置账号与代理
- **账号配置**：请先在根目录编辑 `accounts.txt` 填入你的账号凭据（参考 `accounts.example.txt`，免登站点可跳过）。
- **代理配置**：如目标站需海外网络，打开 `config.json` 修改 `proxy` 段：
  - 使用本地代理软件（如 Clash / Mihomo）：`"mode": "custom"`, `"custom_url": "http://127.0.0.1:7897"`
  - 无需代理直连：`"mode": "direct"`

## 3. 一键启动
- **Windows**：直接双击根目录 `run.bat`
- **命令行**：
  ```bash
  python main.py --serve
  ```

## 4. 使用方式
- **内置监控控制台**：浏览器打开 `http://127.0.0.1:8787/gw/`（可查看实时调用流、模型列表、账号测活/换票、在线演练场与热配置）
- **账号管理中心**：浏览器打开 `http://127.0.0.1:8787/`
- **客户端接入（Cherry Studio / Cursor / Claude Code / Codex CLI）**：
  - OpenAI Base URL：`http://127.0.0.1:8787/v1`
  - Anthropic Base URL：`http://127.0.0.1:8787`
  - API Key：若未在控制台设置访问密钥，任意填非空字符串即可（例如 `sk-local`）。

## 5. 常用排查
```bash
python main.py --doctor
python main.py --test-chat --prompt "Hello"
```
如遇上游异常，可在控制台「故障黑匣子」直接查看原始响应。
