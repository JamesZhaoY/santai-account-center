# Santai 账号管理中心

本地网页控制台：从 Maildesk（`http://127.0.0.1:7777`）读取 hotmail 邮箱列表，每个邮箱后面有一个「自动注册」按钮，点一下就把该邮箱登记到 `hub.sant.ai`。Cloudflare Turnstile 需要真人点一次复选框，其余步骤（填表、读验证码、验证邮箱、登录、取会话）全部自动完成。

登记控制台与 santai-2api 网关已经合并成**一个 Python 进程、一个端口**：登记页面、注册接口、OpenAI / Anthropic API、2api 原生控制台都从同一个地址进入，没有反向代理，也没有内部的 8086 端口。

## 架构

```
python main.py --serve --port 8787
└── FastAPI（santai-2api/core/server.py）
    ├── /                 登记控制台（public/，由 core/console.py 提供）
    ├── /api/*            邮箱列表、注册任务、额度、调度
    ├── /gw/              santai-2api 原生控制台
    ├── /v1/*             OpenAI / Anthropic / Responses 兼容 API
    └── /admin/*          账号池、用量、设置
```

- 注册任务在同一个进程的后台线程里串行执行；浏览器自动化使用 Playwright Python + 本机 Chrome。
- 额度查询和自动轮转直接操作进程内的账号池，不再通过 HTTP 调用 `/admin/*`。
- 旧的 Node 版本和 Docker 文件只保留在本地 `legacy/`，不参与启动；本项目只使用本地启动。

## 环境要求

- Python 3.10+（开发时用的是 3.12）
- 本机装有 Google Chrome（注册流程使用 `channel="chrome"`）
- Maildesk 已在 `127.0.0.1:7777` 运行，且目标邮箱账号有读取邮件的 token

## 启动

在项目根目录执行：

```bash
python3 -m venv santai-2api/.venv
santai-2api/.venv/bin/pip install -r santai-2api/requirements.txt
santai-2api/.venv/bin/pip install -r santai-2api/requirements-console.txt
cp -n santai-2api/config.example.json santai-2api/config.json
cp -n santai-2api/accounts.example.txt santai-2api/accounts.txt
npm start
```

`config.json` 和 `accounts.txt` 只在首次运行时复制，之后不要覆盖；注册成功的账号会自动写入 `accounts.txt`。

依赖已经装过时只需 `npm start`；也可以直接运行：

```bash
santai-2api/.venv/bin/python santai-2api/main.py --serve --host 127.0.0.1 --port 8787
```

打开 `http://127.0.0.1:8787` 即可。

如果 8787 被其他程序占用，换端口：

```bash
PORT=8788 npm start
```

## 单端口入口

| 用途 | 地址 |
| --- | --- |
| 登记控制台 | `http://127.0.0.1:8787/` |
| API 网关页 | 顶栏「API 网关」 |
| 2api 原生控制台 | `http://127.0.0.1:8787/gw/` |
| OpenAI Base URL | `http://127.0.0.1:8787/v1` |
| Anthropic Base URL | `http://127.0.0.1:8787` |
| API Key | 未设 `server.api_key` 时任意非空，例如 `sk-local` |

## 使用流程

1. 页面加载 Maildesk 里的全部邮箱（36k+ 条，前端分页 50 条/页，支持搜索和状态筛选）。
2. 在某个邮箱行尾点「自动注册」。
3. 服务器先做预检：请求一次密码重置，看邮箱是否已有 Santai 账号。
   - **已有账号** → 自动走「密码重置」流程，无需人机验证。
   - **新邮箱** → 打开一个可见的 Chrome 窗口，自动填好邮箱和随机密码，切到 Sign Up。
4. 页面顶部出现橙色提示条，状态变为「等待人工验证」。到 Chrome 窗口里点一下 Turnstile 的「Verify you are human」。
5. 通过后程序自动点击 Create Account、读取 Maildesk 里的验证码完成邮箱验证，再用刚设的密码登录，拿到 session。
6. 任务完成，右侧任务单里能看到邮箱、密码、验证码、账号信息、会话过期时间和截图。

任务串行执行（一次一个），其余排队。任务状态和日志存在 `data/jobs.json`，服务重启后未完成的任务会标记为「已暂停」，原密码保留，点「继续任务」即可从检查账号步骤重新开始。

注册时生成的随机密码固定为 18 位（`Santai` + 12 位随机串），保证至少包含一个字母和一个数字，满足 Santai 的密码规则。

## 界面说明

- **顶栏计数器**：邮箱总数 / 已登记 / 进行中 / 待人工验证；Maildesk 连接状态每 15 秒探测一次。
- **表格**：左侧色条表示状态（橙=待人工/已暂停，绿=成功，红=失败，深色=进行中）；行尾按钮随状态在「自动注册 / 取消 / 重试 / 继续 / 查看」之间切换。
- **筛选**：全部 / 未登记 / 进行中 / 已登记 / 失败。
- **任务单**：五步时间线（检查账号 → 人机验证 → 创建账号/重置密码 → 邮箱验证 → 登录），实时日志，密码和验证码可一键复制；注册成功会附上 Chrome 截图和 API 入池状态。服务重启后未完成的任务显示「已暂停」，点「继续任务」保留原密码从检查账号重新开始。
- **人工验证**：Chrome 窗口会自动置前；等待期间任务单每 60 秒记录一次已等待时长，超时前 1 分钟提醒。
- **API 网关页**：网关在线状态、账号池（测活 / 换票 / 每个账号的剩余额度条）、24 小时用量、客户端接入地址、同步全部已登记。
- **调度条**：显示当前调度策略、会话粘性 TTL、粘性绑定数、额度轮转周期和额度重置日期。

## 可配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT` | `8787` | 唯一对外端口 |
| `HOST` | `127.0.0.1` | 监听地址 |
| `MAILDESK` | `http://127.0.0.1:7777` | Maildesk 地址 |
| `TOKEN_WAIT_MS` | `600000` | 等待人工完成 Turnstile 的最长时间（10 分钟） |
| `PRELIGHT_WAIT_MS` | `10000` | 预检阶段等重置邮件的时间，用来判断账号是否已存在 |
| `MAIL_WAIT_MS` | `90000` | 等待验证码/重置码邮件的超时 |
| `DISABLE_REGISTER` | `0` | `1` 时关闭浏览器注册，只保留网关功能 |
| `QUOTA_ROUTING` | `1` | `0` 时只显示额度，不按额度自动冷却账号 |
| `QUOTA_POLL_MS` | `300000` | 后台查询额度的间隔（毫秒，最小 60000） |
| `SANT2API_DIR` | 项目内 `santai-2api/` | 仅用于定位 `config.json` / `accounts.txt`，一般不用改 |

## 账号自动入池

- 每次登记任务成功（含新注册和密码重置）后，服务端把 `email----password----session----时间` 写入 `santai-2api/accounts.txt`，同邮箱覆盖旧行。
- 写入后立即调用进程内 `AccountPool.load_accounts()` 热重载，无需重启。
- 任务单显示「已写入 accounts.txt · 网关已重载」，并提供「重新同步」。
- 同步时如果当前任务还有登录 Cookie，会一并写入，2api 首次调用无需登录；服务重启后补同步的账号只带邮箱密码，401 时自动换票。

## 剩余额度、会话粘性与自动轮转

- 控制台按账号的邮箱密码登录 Santai，调用 `GET /api/billing/me` 读取每个账号的 `limits.monthlyCapUsd`、`monthlySpend`、`creditBalanceUsd` 和 `allowanceResetsAt`，算出剩余额度。结果缓存 2 分钟，最多 3 个账号并发查询；会话 Cookie 缓存 30 分钟，过期才重新登录。
- 「API 网关」页的账号表格显示每个账号的「剩余 / 总额」进度条，顶部有全部账号的剩余额度合计和额度用尽数量。点「刷新额度」立即重新读取。
- 会话粘性沿用 2api 内置的 `sticky_session`：同一会话身份（请求头 / metadata / 内容前缀）与同一模型优先落到同一账号，TTL 默认 3600 秒；调度条里能看到当前策略和粘性绑定数。
- 额度轮转每 `QUOTA_POLL_MS`（默认 5 分钟）检查一次：某账号剩余额度 ≤ 0 或 `aiDisabled` 时，直接把账号置为 `cooling_down`，冷却到 `allowanceResetsAt`，期间不再接收新请求；额度恢复后自动置回 `active`。该状态只存在内存里，不写回 `accounts.txt`。
- 相关实现：`santai-2api/core/console.py` 的 `QuotaService`，以及 `santai-2api/core/pool.py` 的 `set_account_status()`。

## 本地接口

- `GET /api/health` — 控制台与 Maildesk 状态，`register` 表示是否允许浏览器注册
- `GET /api/accounts[?refresh=1]` — 邮箱列表（服务端缓存 2 分钟）
- `GET /api/jobs` — 全部任务与当前活动任务
- `POST /api/register` `{ "email": "..." }` — 入队一个登记任务
- `POST /api/jobs/:id/cancel` — 请求取消
- `POST /api/jobs/:id/resume` — 继续一个暂停/失败的任务（保留原密码）
- `POST /api/jobs/:id/reload-page` — 等待人工验证时刷新 Chrome 里的验证页面
- `GET /api/gateway` — 2api 状态、账号池、24h 用量、调度策略
- `GET /api/gateway/quotas[?refresh=1]` — 各账号剩余额度、合计与额度用尽数量
- `POST /api/gateway/sync` `{ "all": true }` 或 `{ "email": "..." }` — 同步账号并重载
- `POST /api/gateway/reload` — 重载账号池
- `POST /api/gateway/account-action` `{ "accountId": "...", "action": "test" | "refresh" }` — 测活 / 换票
- `GET /shots/:file` — 任务截图

## 安全

- `santai-2api/accounts.txt`（真实账号密码 / Cookie）、`santai-2api/config.json`、`data/`、`santai-2api/results/` 和浏览器 profile 都已加入 `.gitignore`，不会提交到仓库。
- 发布或分享前，请用 `git status` / `git ls-files` 再确认一次，仓库里不应出现真实邮箱、密码、会话 Cookie、任务截图或个人路径。

## 数据目录

```
data/
  jobs.json      # 最近 300 个任务
  shots/         # 注册成功时的页面截图
  profiles/      # 每个邮箱一个持久化 Chrome profile

santai-2api/
  accounts.txt   # 账号池
  results/       # 用量库、错误现场、媒体
```

## 已知限制

- **Turnstile 必须人工点一次**。无头/自动化点击拿不到 token，这是本工具做成半自动的原因；点完复选框后不需要再操作。遇到 `The human check couldn't run` 时工具会按 Cloudflare 的提示自动刷新两次；仍失败可点任务单里的「重新加载验证页」。遇到 `Verification failed` 时不会自动刷新，避免打断你的点击。
- **网络限流**：如果日志出现 `Too many accounts were created from this network today`，或 Turnstile 一直判定验证失败，说明 Santai / Cloudflare 已对当前网络限流。这不是点击方式的问题，需要等限制重置或联系 Santai 支持；工具不会绕过这层限制。
- Santai 的 OTP 接口有速率限制（约 3 次/分钟），预检遇到 429 会等 20 秒重试，连续失败会直接尝试注册。
- 任务一次只跑一个；人工验证窗口会一直开着，直到通过或 10 分钟超时。
- 只应使用你自己的 Maildesk 邮箱；页面会把生成的密码明文显示在任务单里，注意不要截图外传。
- 邮箱若已存在但密码未知，会自动改密，旧密码随之失效。
- 2api 的模型调用受其 `config.json` 代理设置影响；本地 7897 代理未启动时「测活」会失败。

## 排错

- **页面提示 Maildesk 未连接**：确认 `http://127.0.0.1:7777/api/accounts` 可访问。
- **启动报找不到 config.json**：确认在 `santai-2api/` 目录或用 `--config` 指向它；`npm start` 已处理工作目录。
- **Chrome 没有弹出**：确认本机装了 Chrome，且没有其他程序占用同一个 Chrome profile。
- **一直停在「等待人工验证」**：到 Chrome 窗口点 Turnstile 复选框；超过 10 分钟任务会超时失败，可重试。
- **失败信息是「未收到验证码邮件」**：Maildesk 里没有对应邮件或延迟太长，可重试，或调大 `MAIL_WAIT_MS`。

## 许可证与免责声明

- 代码以 **MIT License** 发布，全文见 [LICENSE](LICENSE)。
- 使用前请阅读 [DISCLAIMER.md](DISCLAIMER.md)。本项目仅用于你本人拥有或已获授权的邮箱与账号；Turnstile 必须由真人完成；请遵守 Santai、Cloudflare、Microsoft 的服务条款和当地法律。
- 本项目与 Santai、Cloudflare、Microsoft 无关联，也未获得其认可或背书。
