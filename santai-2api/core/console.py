"""登记控制台：与 2api 网关运行在同一个 FastAPI 进程里。

提供 Maildesk 邮箱列表、半自动 Santai 注册任务、账号入池、剩余额度与调度面板。
所有接口路径和返回结构与原 Node 版保持一致，前端 public/ 无需改动。
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import httpx
from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse

SANT = "https://hub.sant.ai"
MAILDESK = os.environ.get("MAILDESK", "http://127.0.0.1:7777").rstrip("/")
DISABLE_REGISTER = os.environ.get("DISABLE_REGISTER") == "1"
QUOTA_ROUTING = os.environ.get("QUOTA_ROUTING") != "0"
QUOTA_POLL_MS = max(60000, int(os.environ.get("QUOTA_POLL_MS") or 300000))
TOKEN_WAIT_MS = int(os.environ.get("TOKEN_WAIT_MS") or 600000)
PRELIGHT_WAIT_MS = int(os.environ.get("PRELIGHT_WAIT_MS") or 10000)
MAIL_WAIT_MS = int(os.environ.get("MAIL_WAIT_MS") or 90000)

STEP_KEYS = ["check", "verify", "signup", "email", "login"]
ACTIVE_STATUS = {"queued", "running", "checking", "awaiting_human", "signing_up", "verifying"}
INTERRUPTED_STATUS = ACTIVE_STATUS - {"queued"}

_APP_DIR = Path(__file__).resolve().parents[1]
_PROJECT_ROOT = _APP_DIR.parent if (_APP_DIR.parent / "public").is_dir() else _APP_DIR
PUBLIC_DIR = _PROJECT_ROOT / "public"
DATA_DIR = _PROJECT_ROOT / "data"
SHOTS_DIR = DATA_DIR / "shots"
PROFILES_DIR = DATA_DIR / "profiles"
JOBS_FILE = DATA_DIR / "jobs.json"

for _d in (DATA_DIR, SHOTS_DIR, PROFILES_DIR):
    _d.mkdir(parents=True, exist_ok=True)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _sha1(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:16]


def _json_error(status: int, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": message})


def _set_cookie_pairs(resp: httpx.Response) -> list[str]:
    return [c.split(";")[0] for c in resp.headers.get_list("set-cookie") if "=" in c]


def _reverse_proxy_fetch(*_args, **_kwargs):  # 兼容旧引用，单进程下不再使用
    raise RuntimeError("单进程模式不提供反向代理")


# ---------------------------------------------------------------- job store


class JobStore:
    def __init__(self) -> None:
        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.active_id: Optional[str] = None
        self._queue: "list[str]" = []
        self._pending_start: "list[str]" = []
        self._lock = threading.RLock()
        self._worker: Optional[threading.Thread] = None
        self._load()

    # -- persistence

    def _load(self) -> None:
        try:
            raw = json.loads(JOBS_FILE.read_text("utf-8"))
        except Exception:
            return
        if not isinstance(raw, list):
            return
        for job in raw:
            if not isinstance(job, dict):
                continue
            job_id = job.get("id") or uuid.uuid4().hex
            job["id"] = job_id
            status = job.get("status")
            if status == "queued":
                self._pending_start.append(job_id)
            elif status in INTERRUPTED_STATUS:
                # 浏览器上下文随进程结束而消失，保留任务和密码，等用户点「继续任务」重跑。
                job["status"] = "paused"
                job["error"] = "服务重启，任务已暂停；点「继续任务」可保留原密码重跑"
                steps = job.setdefault("steps", {})
                for key in STEP_KEYS:
                    if steps.get(key) == "active":
                        steps[key] = "error"
            self.jobs[job_id] = job

    def _save(self) -> None:
        with self._lock:
            rows = []
            for job in list(self.jobs.values())[-300:]:
                rows.append(
                    {
                        "id": job.get("id"),
                        "email": job.get("email"),
                        "status": job.get("status"),
                        "mode": job.get("mode"),
                        "steps": job.get("steps"),
                        "password": job.get("password"),
                        "code": job.get("code"),
                        "user": job.get("user"),
                        "session": job.get("session"),
                        "error": job.get("error"),
                        "logs": (job.get("logs") or [])[-120:],
                        "api": job.get("api"),
                        "createdAt": job.get("createdAt"),
                        "updatedAt": job.get("updatedAt"),
                        "finishedAt": job.get("finishedAt"),
                        "screenshot": job.get("screenshot"),
                        "canceled": bool(job.get("canceled")),
                    }
                )
            tmp = JOBS_FILE.with_suffix(JOBS_FILE.suffix + f".tmp-{os.getpid()}")
            tmp.write_text(json.dumps(rows, ensure_ascii=False, indent=2), "utf-8")
            os.replace(tmp, JOBS_FILE)

    # -- public views

    @staticmethod
    def public_job(job: Dict[str, Any]) -> Dict[str, Any]:
        screenshot = job.get("screenshot")
        return {
            "id": job.get("id"),
            "email": job.get("email"),
            "status": job.get("status"),
            "mode": job.get("mode"),
            "steps": job.get("steps") or {},
            "password": job.get("password") or None,
            "code": job.get("code") or None,
            "user": job.get("user") or None,
            "session": job.get("session") or None,
            "error": job.get("error") or None,
            "logs": (job.get("logs") or [])[-80:],
            "createdAt": job.get("createdAt"),
            "updatedAt": job.get("updatedAt"),
            "finishedAt": job.get("finishedAt") or None,
            "screenshot": f"/shots/{screenshot}" if screenshot else None,
            "api": job.get("api") or None,
        }

    def list_public(self) -> list[Dict[str, Any]]:
        with self._lock:
            rows = sorted(self.jobs.values(), key=lambda j: j.get("createdAt") or "", reverse=True)
            return [self.public_job(j) for j in rows]

    @property
    def queued(self) -> int:
        with self._lock:
            return sum(1 for j in self.jobs.values() if j.get("status") == "queued")

    def log(self, job: Dict[str, Any], message: str) -> None:
        entry = {"t": _now_iso(), "msg": str(message)}
        with self._lock:
            job.setdefault("logs", []).append(entry)
            if len(job["logs"]) > 200:
                job["logs"].pop(0)
            job["updatedAt"] = entry["t"]
        print(f"[{job.get('email')}] {message}", flush=True)
        self._save()

    def set_status(self, job: Dict[str, Any], status: str) -> None:
        job["status"] = status
        job["updatedAt"] = _now_iso()
        self._save()

    def set_step(self, job: Dict[str, Any], key: str, state: str) -> None:
        job.setdefault("steps", {})[key] = state
        job["updatedAt"] = _now_iso()
        self._save()

    # -- enqueue / cancel / worker

    def enqueue(self, email: str) -> Dict[str, Any]:
        with self._lock:
            for job in self.jobs.values():
                if job.get("email") == email and job.get("status") in ACTIVE_STATUS:
                    return job
            job = {
                "id": str(uuid.uuid4()),
                "email": email,
                "status": "queued",
                "mode": None,
                "steps": {key: "pending" for key in STEP_KEYS},
                "password": _gen_password(),
                "code": None,
                "user": None,
                "session": None,
                "logs": [],
                "createdAt": _now_iso(),
                "updatedAt": _now_iso(),
                "finishedAt": None,
            }
            self.jobs[job["id"]] = job
            self._queue.append(job["id"])
        self.log(job, "已加入队列")
        self._ensure_worker()
        return job

    def cancel(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            job = self.jobs.get(job_id)
            if not job:
                return None
            job["canceled"] = True
            if job["id"] in self._queue:
                self._queue.remove(job["id"])
            active = self.active_id == job_id
        if not active:
            self.set_status(job, "canceled")
            self.log(job, "任务已取消")
        return job

    def start_pending(self) -> None:
        """服务启动时把上次仍在排队的任务重新交给 worker。"""
        with self._lock:
            pending, self._pending_start = self._pending_start, []
            for job_id in pending:
                job = self.jobs.get(job_id)
                if job and job.get("status") == "queued" and job_id not in self._queue:
                    self._queue.append(job_id)
        if self._queue:
            self._ensure_worker()

    def resume(self, job_id: str) -> Optional[Dict[str, Any]]:
        """保留原密码，从检查账号步骤重跑一个暂停/失败的任务。"""
        with self._lock:
            job = self.jobs.get(job_id)
            if not job:
                return None
            if job.get("status") in ACTIVE_STATUS or job.get("status") == "success":
                return None
            job["status"] = "queued"
            job["canceled"] = False
            job["error"] = None
            job["finishedAt"] = None
            job["mode"] = None
            job["code"] = None
            job["steps"] = {key: "pending" for key in STEP_KEYS}
            job["screenshot"] = None
            job["updatedAt"] = _now_iso()
            if job_id not in self._queue:
                self._queue.append(job_id)
        self.log(job, "继续任务：保留原密码，从检查账号步骤重新开始")
        self._ensure_worker()
        return job

    def _ensure_worker(self) -> None:
        with self._lock:
            if self._worker and self._worker.is_alive():
                return
            self._worker = threading.Thread(target=self._worker_loop, name="register-worker", daemon=True)
            self._worker.start()

    def _worker_loop(self) -> None:
        while True:
            with self._lock:
                job_id = self._queue.pop(0) if self._queue else None
            if not job_id:
                time.sleep(0.5)
                continue
            job = self.jobs.get(job_id)
            if not job or job.get("status") != "queued" or job.get("canceled"):
                continue
            self.active_id = job_id
            try:
                self.run_job(job)
            except Exception as exc:  # 兜底，run_job 内部已处理
                print(f"[register-worker] {exc}", flush=True)
            finally:
                self.active_id = None

    # -- one job

    def run_job(self, job: Dict[str, Any]) -> None:
        self.set_status(job, "checking")
        self.set_step(job, "check", "active")
        self.log(job, f"开始处理 {job['email']}")
        try:
            self.log(job, "检查是否已有 Santai 账号…")
            self.log(job, f"请求密码重置邮件，最多等待 {PRELIGHT_WAIT_MS // 1000} 秒判断账号是否已存在…")
            existing = _request_reset_mail(job, PRELIGHT_WAIT_MS, self.log)
            if job.get("canceled"):
                raise RuntimeError("任务已取消")

            if existing:
                self.log(job, "检测到已有账号，使用邮件验证码登录（无需人机验证）")
                _reset_flow(job, existing, self.log, self.set_step)
            else:
                self.log(job, "未收到重置邮件，按新邮箱注册；Create Account 时仍会检测重复")
                self.set_step(job, "check", "done")
                _signup_flow(job, self.log, self.set_status, self.set_step)

            job["finishedAt"] = _now_iso()
            self.set_status(job, "success")
            self.log(job, "任务完成")
            _gateway_sync_job(job, self.log)
        except Exception as exc:
            job["error"] = str(exc) or exc.__class__.__name__
            if job.get("canceled"):
                self.set_status(job, "canceled")
                self.log(job, "任务已取消")
            else:
                self.set_status(job, "failed")
                self.log(job, f"失败：{job['error']}")
            for key in STEP_KEYS:
                if (job.get("steps") or {}).get(key) == "active":
                    self.set_step(job, key, "error")
            time.sleep(1)
        finally:
            _close_page(job)


# ---------------------------------------------------------------- accounts


_accounts_cache: Dict[str, Any] = {"at": 0, "list": None}


def _maildesk_accounts(force: bool = False) -> Dict[str, Any]:
    now = time.time() * 1000
    if not force and _accounts_cache["list"] is not None and now - _accounts_cache["at"] < 120000:
        return _accounts_cache
    # 本机 Maildesk 不能被系统代理接管（macOS 上 httpx 默认会读系统代理，可能返回 502）
    resp = httpx.get(f"{MAILDESK}/api/accounts", timeout=30, trust_env=False)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, dict) and isinstance(data.get("accounts"), list):
        rows = data["accounts"]
    elif isinstance(data, list):
        rows = data
    else:
        rows = []
    _accounts_cache.update({"at": int(now), "list": rows})
    return _accounts_cache


# ---------------------------------------------------------------- gateway data


def _gateway_dir() -> Path:
    return Path(os.environ.get("SANT2API_DIR") or _APP_DIR)


def _accounts_file(cfg: Dict[str, Any]) -> Path:
    raw = str((cfg.get("pool") or {}).get("accounts_file") or "accounts.txt")
    path = Path(raw)
    return path if path.is_absolute() else _gateway_dir() / path


def _read_creds(pool) -> Dict[str, Dict[str, str]]:
    creds: Dict[str, Dict[str, str]] = {}
    for acc in list(pool.accounts):
        email = str(getattr(acc, "email", "") or "")
        password = str(getattr(acc, "password", "") or "")
        token = str(getattr(acc, "token", "") or "")
        if email:
            creds[email.lower()] = {"email": email, "password": password, "token": token}
    return creds


def _upsert_account(cfg: Dict[str, Any], email: str, password: str, token: str) -> Dict[str, Any]:
    path = _accounts_file(cfg)
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    line = "----".join([email, password or "", token or "", stamp])
    lines: list[str] = []
    if path.exists():
        lines = path.read_text("utf-8").splitlines()
    while lines and not lines[-1].strip():
        lines.pop()

    target = email.lower()
    replaced = False
    for idx, raw in enumerate(lines):
        current = raw.strip()
        if not current or current.startswith("#"):
            continue
        head = current.split("----")[0].strip().lower() if "----" in current else ""
        if head == target:
            lines[idx] = line
            replaced = True
            break
    if not replaced:
        lines.append(line)

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp-{os.getpid()}-{time.time_ns()}")
    tmp.write_text("\n".join(lines) + "\n", "utf-8")
    os.replace(tmp, path)
    return {"file": str(path), "replaced": replaced}


def _gateway_sync_job(job: Dict[str, Any], log) -> Dict[str, Any]:
    if not job.get("email") or not job.get("password"):
        return {"ok": False, "error": "账号缺少密码，无法写入 API 池"}
    state = _CONSOLE_STATE
    try:
        result = _upsert_account(state.cfg, job["email"], job["password"], job.get("loginToken") or "")
        job["api"] = {
            "status": "synced",
            "at": _now_iso(),
            "file": result["file"],
            "replaced": result["replaced"],
            "reloaded": False,
        }
        log(job, f"已写入 API 账号池{'（覆盖旧记录）' if result['replaced'] else ''}：{Path(result['file']).name}")
        count = 0
        try:
            count = state.pool.load_accounts()
            job["api"]["reloaded"] = True
            log(job, f"API 网关已重载账号池（{count} 个账号）")
        except Exception as exc:
            log(job, f"账号池重载失败：{exc}")
        job["updatedAt"] = _now_iso()
        return {"ok": True, **job["api"]}
    except Exception as exc:
        job["api"] = {"status": "failed", "at": _now_iso(), "error": str(exc)}
        log(job, f"写入 API 账号池失败：{exc}")
        return {"ok": False, "error": str(exc)}


# ---------------------------------------------------------------- santai http


def _sant_api(path: str, body: Dict[str, Any]) -> httpx.Response:
    return httpx.post(
        SANT + path,
        json=body,
        headers={"Content-Type": "application/json", "Origin": SANT, "Referer": f"{SANT}/"},
        timeout=30,
    )


def _session_from_cookie(cookie: str) -> Optional[Dict[str, Any]]:
    try:
        resp = httpx.get(
            f"{SANT}/api/auth/get-session",
            headers={"cookie": cookie.split(";")[0], "Origin": SANT, "Referer": f"{SANT}/"},
            timeout=20,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _gen_password() -> str:
    letters = "".join(
        chr(code) for code in range(ord("A"), ord("Z") + 1) if chr(code) not in ("I", "O")
    ) + "abcdefghijkmnopqrstuvwxyz"
    digits = "23456789"
    alphabet = letters + digits
    chars = [random.choice(letters), random.choice(digits)]
    chars.extend(random.choice(alphabet) for _ in range(10))
    random.shuffle(chars)
    return "Santai" + "".join(chars)


def _extract_code(text: str) -> Optional[str]:
    match = re.search(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{8}\b", text)
    return match.group(0) if match else None


def _inbox(email: str, top: int = 20) -> Dict[str, Any]:
    url = (
        "https://graph.microsoft.com/v1.0/me/mailFolders/inbox/messages"
        f"?$select=id,subject,from,receivedDateTime,body&$top={top}&$orderby=receivedDateTime%20desc"
    )
    resp = httpx.post(f"{MAILDESK}/api/mail", json={"email": email, "url": url}, timeout=25, trust_env=False)
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else {"value": []}


def _wait_for_mail(email: str, kind: str, since_ms: float, timeout_ms: int) -> Optional[Dict[str, Any]]:
    deadline = time.time() + timeout_ms / 1000
    while time.time() < deadline:
        try:
            for item in _inbox(email, 20).get("value") or []:
                stamp = str(item.get("receivedDateTime") or "")
                try:
                    ts = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp() * 1000
                except Exception:
                    continue
                if ts < since_ms - 90000:
                    continue
                sender = str(((item.get("from") or {}).get("emailAddress") or {}).get("address") or "").lower()
                if "sant.ai" not in sender:
                    continue
                subject = str(item.get("subject") or "").lower()
                wanted = "verification code" if kind == "verify" else "password reset code"
                if wanted not in subject:
                    continue
                body = re.sub(r"<[^>]+>", " ", str((item.get("body") or {}).get("content") or ""))
                body = re.sub(r"\s+", " ", body)
                code = _extract_code(body)
                if code:
                    return {"code": code, "subject": item.get("subject"), "at": item.get("receivedDateTime")}
        except Exception:
            pass
        time.sleep(2.5)
    return None


def _request_reset_mail(job: Dict[str, Any], wait_ms: int, log) -> Optional[Dict[str, Any]]:
    for _ in range(3):
        since = time.time() * 1000
        try:
            resp = _sant_api("/api/auth/email-otp/request-password-reset", {"email": job["email"]})
            status, text = resp.status_code, resp.text
        except Exception as exc:
            status, text = 0, str(exc)
        if status == 200:
            return _wait_for_mail(job["email"], "reset", since, wait_ms)
        if status == 429:
            log(job, "重置接口被限流，20 秒后重试")
            time.sleep(20)
            continue
        log(job, f"重置预检返回 {status}：{str(text or '')[:100]}")
        return None
    return None


def _confirm_login(job: Dict[str, Any], log, set_step) -> None:
    set_step(job, "login", "active")
    log(job, "验证密码登录…")
    resp = _sant_api("/api/auth/sign-in/email", {"email": job["email"], "password": job["password"]})
    if resp.status_code != 200:
        raise RuntimeError(f"密码登录失败：{resp.text[:160]}")
    try:
        payload = resp.json()
    except Exception:
        payload = {}
    job["user"] = payload.get("user") or job.get("user")
    cookie = (_set_cookie_pairs(resp) or [""])[0]
    if cookie and "=" in cookie:
        job["loginToken"] = cookie.split("=", 1)[1]
    session = _session_from_cookie(cookie) if cookie else None
    job["session"] = {
        "expiresAt": ((session or {}).get("session") or {}).get("expiresAt"),
        "userId": (job.get("user") or {}).get("id"),
        "emailVerified": bool((job.get("user") or {}).get("emailVerified")),
    }
    log(job, "密码登录验证通过")
    set_step(job, "login", "done")


def _reset_flow(job: Dict[str, Any], mail: Dict[str, Any], log, set_step) -> None:
    job["mode"] = "reset"
    set_step(job, "check", "done")
    set_step(job, "verify", "skipped")
    set_step(job, "signup", "active")
    log(job, f"使用邮件验证码重置密码（{mail['code']}）…")
    resp = _sant_api(
        "/api/auth/email-otp/reset-password",
        {"email": job["email"], "otp": mail["code"], "password": job["password"]},
    )
    payload = {}
    try:
        payload = resp.json()
    except Exception:
        pass
    if resp.status_code != 200 or not payload.get("success"):
        raise RuntimeError(f"重置密码失败：{resp.text[:160]}")
    job["code"] = mail["code"]
    log(job, "密码已重置")
    set_step(job, "signup", "done")
    set_step(job, "email", "skipped")
    _confirm_login(job, log, set_step)


# ---------------------------------------------------------------- browser flow


def _set_banner(page, text: str, tone: str = "signal") -> None:
    bg = "#1B7F5A" if tone == "ok" else "#B3261E" if tone == "fail" else "#D9480F"
    try:
        page.evaluate(
            """({ text, bg }) => {
                let el = document.getElementById('sant-console-banner');
                if (!el) {
                    el = document.createElement('div');
                    el.id = 'sant-console-banner';
                    document.documentElement.appendChild(el);
                }
                el.textContent = text;
                el.style.cssText = 'position:fixed;left:0;right:0;top:0;z-index:2147483647;background:' + bg +
                    ';color:#fff;font:600 14px/1.45 -apple-system,BlinkMacSystemFont,"PingFang SC",system-ui,sans-serif;' +
                    'padding:11px 18px;text-align:center;letter-spacing:.2px;box-shadow:0 3px 14px rgba(0,0,0,.28)';
            }""",
            {"text": text, "bg": bg},
        )
    except Exception:
        pass


def _focus(page) -> None:
    try:
        page.bring_to_front()
    except Exception:
        pass


def _open_signup(page) -> None:
    _focus(page)
    page.goto(f"{SANT}/", wait_until="domcontentloaded", timeout=60000)
    page.get_by_text("Sign In / Up", exact=False).first.click(timeout=25000)
    page.wait_for_timeout(700)
    page.get_by_role("button", name="Sign Up", exact=True).click(timeout=15000)
    page.wait_for_timeout(600)


def _fill_signup(page, email: str, password: str) -> None:
    page.locator('input[type="email"]').last.fill(email)
    page.locator('input[type="password"]').last.fill(password)


def _wait_for_token(job: Dict[str, Any], page, log) -> str:
    from playwright.sync_api import Error as PWError

    started = time.time()
    deadline = started + TOKEN_WAIT_MS / 1000
    last_beat = started
    last_fail = 0.0
    last_reload = 0.0
    reloads = 0
    warned = False

    def reload_signup(reason: str) -> None:
        log(job, reason)
        try:
            _open_signup(page)
            _fill_signup(page, job["email"], job["password"])
            _set_banner(page, f"为 {job['email']} 注册 · 请点击「Verify you are human」")
            _focus(page)
        except Exception as exc:
            log(job, f"刷新验证页失败：{exc}")

    while time.time() < deadline:
        if job.get("canceled"):
            raise RuntimeError("任务已取消")
        try:
            token = page.locator('input[name="cf-turnstile-response"]').first.input_value(timeout=1000)
        except (PWError, Exception):
            token = ""
        if token:
            return token
        now = time.time()
        if job.pop("reload_requested", False):
            reload_signup("手动刷新验证页面…")
            last_fail = 0.0
            time.sleep(2)
            continue
        if now - last_beat >= 60:
            waited = int(now - started)
            log(job, f"仍在等待人工验证（已等待 {waited} 秒），{int(TOKEN_WAIT_MS / 1000)} 秒后超时")
            _set_banner(page, f"请点击「Verify you are human」· 已等待 {waited} 秒")
            _focus(page)
            last_beat = now
        if not warned and deadline - now <= 60:
            warned = True
            log(job, "人机验证还剩不到 1 分钟，超时后可点「继续任务」重试")
        try:
            text = page.locator("body").inner_text(timeout=2000)
        except Exception:
            text = ""
        low = text.lower()
        if "couldn't run" in low:
            # Cloudflare 明确提示「Refresh the page and try again」，自动刷新两次。
            if reloads < 2 and now - last_reload >= 3:
                reloads += 1
                last_reload = now
                reload_signup("Cloudflare 验证组件未能运行，按提示刷新页面重试…")
                time.sleep(2)
                continue
            if now - last_fail >= 30:
                last_fail = now
                log(
                    job,
                    "验证组件连续无法运行。请确认本机网络能访问 challenges.cloudflare.com；"
                    "若当前网络今日注册过多，Cloudflare 会拒绝加载人机验证。",
                )
        elif "verification failed" in low:
            if now - last_fail >= 30:
                last_fail = now
                log(
                    job,
                    "Cloudflare 判定验证失败（通常是当前网络今日注册过多，或验证组件卡住）。"
                    "请点验证组件右上角的刷新图标重试，或点任务单里的「重新加载验证页」。",
                )
        else:
            last_fail = 0.0
        # 0.5s 轮询，验证一通过就立刻接管
        time.sleep(0.5)
    raise RuntimeError("等待人机验证超时（可点「继续任务」保留原密码重试）")


def _close_page(job: Dict[str, Any]) -> None:
    ctx = job.pop("ctx", None)
    job.pop("page", None)
    if ctx is not None:
        try:
            ctx.close()
        except Exception:
            pass


def _signup_flow(job: Dict[str, Any], log, set_status, set_step) -> None:
    from playwright.sync_api import TimeoutError as PWTimeout
    from playwright.sync_api import sync_playwright
    from playwright_stealth import Stealth

    job["mode"] = "signup"
    profile_dir = PROFILES_DIR / _sha1(job["email"])
    profile_dir.mkdir(parents=True, exist_ok=True)
    log(job, "启动 Chrome 窗口…")

    with sync_playwright() as pw:
        ctx = pw.chromium.launch_persistent_context(
            str(profile_dir),
            channel="chrome",
            headless=False,
            viewport={"width": 1280, "height": 920},
            locale="en-US",
            args=["--disable-blink-features=AutomationControlled", "--no-first-run", "--no-default-browser-check"],
        )
        job["ctx"] = ctx
        try:
            Stealth().apply_stealth_sync(ctx)
            page = ctx.pages[0] if ctx.pages else ctx.new_page()
            job["page"] = page

            _open_signup(page)
            _fill_signup(page, job["email"], job["password"])
            _set_banner(page, f"为 {job['email']} 注册 · 请点击「Verify you are human」")

            set_status(job, "awaiting_human")
            log(job, "窗口已打开：请完成人机验证，通过后自动继续")

            _wait_for_token(job, page, log)
            log(job, "人机验证已通过")
            set_step(job, "verify", "done")
            set_status(job, "signing_up")
            set_step(job, "signup", "active")
            _set_banner(page, "验证通过，正在创建账号…", "ok")

            data: Optional[Dict[str, Any]] = None
            resp = None
            try:
                with page.expect_response(
                    lambda r: "/api/auth/sign-up/email" in r.url and r.request.method == "POST",
                    timeout=45000,
                ) as info:
                    page.get_by_role("button", name="Create Account", exact=True).click(timeout=15000)
                resp = info.value
                try:
                    data = resp.json()
                except Exception:
                    data = None
            except PWTimeout:
                resp = None

            if resp is not None and resp.status == 200 and (data or {}).get("user"):
                job["user"] = data["user"]
                log(job, f"账号已创建：{data['user'].get('email')}")
            else:
                code = str((data or {}).get("code") or "")
                message = str((data or {}).get("message") or "")
                if re.search(r"ALREADY", code, re.I) or re.search(r"already exists", message, re.I):
                    log(job, "邮箱已存在，转入密码重置流程")
                    set_step(job, "verify", "skipped")
                    set_step(job, "signup", "skipped")
                    _close_page(job)
                    mail = _request_reset_mail(job, MAIL_WAIT_MS, log)
                    if not mail:
                        raise RuntimeError("未收到重置验证码邮件")
                    _reset_flow(job, mail, log, set_step)
                    return
                status_text = f"HTTP {resp.status}" if resp is not None else "无响应"
                raise RuntimeError(f"注册失败：{message or status_text}")

            set_step(job, "signup", "done")

            try:
                browser_session = page.evaluate(
                    """async () => {
                        try { const r = await fetch('/api/auth/get-session'); return await r.json(); }
                        catch { return null; }
                    }"""
                )
                if isinstance(browser_session, dict) and browser_session.get("user"):
                    job["user"] = browser_session["user"]
            except Exception:
                pass

            time.sleep(1.2)
            job["screenshot"] = f"{job['id']}.png"
            try:
                page.screenshot(path=str(SHOTS_DIR / job["screenshot"]), full_page=False)
            except Exception:
                pass
            _set_banner(page, "账号已创建 · 正在读取邮箱验证码…", "ok")

            set_status(job, "verifying")
            set_step(job, "email", "active")
            log(job, "等待邮箱验证码…")
            mail = _wait_for_mail(job["email"], "verify", time.time() * 1000 - 180000, MAIL_WAIT_MS)
            if mail:
                job["code"] = mail["code"]
                verify = _sant_api(
                    "/api/auth/email-otp/verify-email",
                    {"email": job["email"], "otp": mail["code"]},
                )
                if verify.status_code == 200:
                    log(job, "邮箱验证完成")
                elif re.search(r"already verified", verify.text, re.I):
                    log(job, "邮箱此前已验证")
                else:
                    log(job, f"邮箱验证返回 {verify.status_code}：{verify.text[:120]}")
            else:
                log(job, "暂未收到验证码邮件（账号已登录，可稍后补验证）")
            set_step(job, "email", "done")

            _confirm_login(job, log, set_step)

            _set_banner(page, "注册完成，窗口即将关闭", "ok")
            time.sleep(1.8)
        finally:
            _close_page(job)


# ---------------------------------------------------------------- quota


class QuotaService:
    def __init__(self, pool, cfg: Dict[str, Any]) -> None:
        self.pool = pool
        self.cfg = cfg
        self.lock = threading.Lock()
        self.cache: Optional[Dict[str, Any]] = None
        self.cache_at = 0.0
        self.cookies: Dict[str, Dict[str, Any]] = {}
        self.cookie_name = ""
        self.marked: set[str] = set()
        self.warned = False

    # -- http helpers

    def _billing(self, cookie: str) -> httpx.Response:
        return httpx.get(
            f"{SANT}/api/billing/me",
            headers={"cookie": cookie, "Origin": SANT, "Referer": f"{SANT}/"},
            timeout=15,
        )

    def _sign_in(self, email: str, password: str) -> str:
        if not email or not password:
            raise RuntimeError("缺少邮箱或密码")
        resp = httpx.post(
            f"{SANT}/api/auth/sign-in/email",
            json={"email": email, "password": password, "rememberMe": True},
            headers={"Content-Type": "application/json", "Origin": SANT, "Referer": f"{SANT}/"},
            timeout=20,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"登录失败 HTTP {resp.status_code}")
        pairs = _set_cookie_pairs(resp)
        if not pairs:
            raise RuntimeError("登录未返回会话 Cookie")
        self.cookie_name = pairs[0].split("=", 1)[0]
        return pairs[0]

    def _account_quota(self, acc) -> Dict[str, Any]:
        creds = {"email": str(getattr(acc, "email", "") or ""), "password": str(getattr(acc, "password", "") or ""), "token": str(getattr(acc, "token", "") or "")}
        base = {"id": acc.id, "status": acc.status, "quota_exhausted": bool(acc.extra.get("quota_exhausted"))}
        try:
            key = creds["email"].lower()
            cached = self.cookies.get(key)
            cookie = cached["cookie"] if cached and time.time() - cached["at"] < 1800 else ""
            if not cookie and creds["token"] and self.cookie_name:
                cookie = f"{self.cookie_name}={creds['token']}"
            resp = self._billing(cookie) if cookie else None
            if resp is None or resp.status_code in (401, 403):
                cookie = self._sign_in(creds["email"], creds["password"])
                self.cookies[key] = {"cookie": cookie, "at": time.time()}
                resp = self._billing(cookie)
            if resp.status_code != 200:
                raise RuntimeError(f"额度接口 HTTP {resp.status_code}")
            data = resp.json() or {}
            limits = data.get("limits") or {}
            cap = float((data.get("overrides") or {}).get("monthlyCapOverrideUsd") or limits.get("monthlyCapUsd") or 0)
            spend = float(data.get("monthlySpend") or 0)
            credit = float(data.get("creditBalanceUsd") or limits.get("creditBalanceUsd") or 0)
            return {
                **base,
                "ok": True,
                "capUsd": round(cap, 2),
                "spendUsd": round(spend, 2),
                "remainingUsd": max(0.0, round(cap - spend, 2)),
                "creditUsd": round(credit, 2),
                "tier": str(limits.get("tier") or ""),
                "resetsAt": data.get("allowanceResetsAt"),
                "activeSessions": int(data.get("activeSessions") or 0),
                "maxSessions": int(limits.get("maxConcurrentSessions") or 0),
                "aiDisabled": bool(data.get("aiDisabled")),
                "fetchedAt": _now_iso(),
            }
        except Exception as exc:
            return {**base, "ok": False, "error": str(exc)}

    # -- cache

    def get(self, force: bool = False) -> Dict[str, Any]:
        with self.lock:
            if not force and self.cache and time.time() - self.cache_at < 120:
                return self.cache
            accounts = list(self.pool.accounts)
            rows: list[Dict[str, Any]] = []
            lock = threading.Lock()

            def work(acc) -> None:
                row = self._account_quota(acc)
                with lock:
                    rows.append(row)

            threads = []
            cursor = 0
            while cursor < len(accounts):
                batch = accounts[cursor:cursor + 3]
                cursor += 3
                batch_threads = [threading.Thread(target=work, args=(acc,), daemon=True) for acc in batch]
                for thread in batch_threads:
                    thread.start()
                threads.extend(batch_threads)
                for thread in batch_threads:
                    thread.join()
            rows.sort(key=lambda item: str(item.get("id")))
            ok_rows = [row for row in rows if row.get("ok")]
            totals = {
                "accounts": len(accounts),
                "ok": len(ok_rows),
                "capUsd": round(sum(row["capUsd"] for row in ok_rows), 2),
                "spendUsd": round(sum(row["spendUsd"] for row in ok_rows), 2),
                "remainingUsd": round(sum(row["remainingUsd"] for row in ok_rows), 2),
                "creditUsd": round(sum(row["creditUsd"] for row in ok_rows), 2),
                "exhausted": sum(1 for row in ok_rows if row.get("aiDisabled") or row["remainingUsd"] <= 0.01),
            }
            data = {"reachable": True, "at": _now_iso(), "accounts": rows, "totals": totals}
            self.cache = data
            self.cache_at = time.time()
            return data

    def apply(self, data: Optional[Dict[str, Any]]) -> None:
        if not QUOTA_ROUTING or not data or not data.get("reachable"):
            return
        for row in data.get("accounts") or []:
            if not row.get("ok"):
                continue
            account = next((acc for acc in list(self.pool.accounts) if acc.id == row.get("id")), None)
            if account is None:
                continue
            exhausted = bool(row.get("aiDisabled")) or float(row.get("remainingUsd") or 0) <= 0.01
            if exhausted:
                if account.status == "cooling_down" and account.extra.get("quota_exhausted") and account.id in self.marked:
                    continue
                seconds = 3600
                resets = row.get("resetsAt")
                if resets:
                    try:
                        target = datetime.fromisoformat(str(resets).replace("Z", "+00:00")).timestamp()
                        seconds = max(60, min(2592000, int(target - time.time())))
                    except Exception:
                        pass
                if self.pool.set_account_status(account.id, "cooling_down", seconds, {"quota_exhausted": True}):
                    if account.id not in self.marked:
                        print(f"[quota] {account.id} 额度耗尽，已冷却 {round(seconds / 60)} 分钟", flush=True)
                    self.marked.add(account.id)
            elif account.id in self.marked or account.extra.get("quota_exhausted"):
                if self.pool.set_account_status(account.id, "active", 0, {"quota_exhausted": False}):
                    self.marked.discard(account.id)
                    print(f"[quota] {account.id} 额度恢复，重新启用", flush=True)

    def start(self) -> None:
        def loop() -> None:
            time.sleep(8)
            while True:
                try:
                    self.apply(self.get(True))
                except Exception:
                    pass
                time.sleep(QUOTA_POLL_MS / 1000)

        threading.Thread(target=loop, name="quota-loop", daemon=True).start()


# ---------------------------------------------------------------- app state


class ConsoleState:
    def __init__(self) -> None:
        self.cfg: Dict[str, Any] = {}
        self.adapter = None
        self.pool = None
        self.sticky_store = None
        self.usage_store = None
        self.jobs = JobStore()
        self.quota: Optional[QuotaService] = None


_CONSOLE_STATE = ConsoleState()


def register_console_routes(app: FastAPI, *, config: Dict[str, Any], adapter, pool, sticky_store, usage_store) -> None:
    """把登记控制台挂到 2api 的 FastAPI app 上（单进程、无反向代理）。"""
    state = _CONSOLE_STATE
    state.cfg = config
    state.adapter = adapter
    state.pool = pool
    state.sticky_store = sticky_store
    state.usage_store = usage_store
    state.quota = QuotaService(pool, config)
    state.quota.start()
    if not DISABLE_REGISTER:
        state.jobs.start_pending()

    api_key = str((config.get("server") or {}).get("api_key") or "").strip()
    server_cfg = config.get("server") or {}

    def routing() -> Dict[str, Any]:
        pool_cfg = config.get("pool") or {}
        return {
            "strategy": pool_cfg.get("strategy") or "round_robin",
            "sticky": pool_cfg.get("sticky_session", True) is not False,
            "stickyTtl": int(pool_cfg.get("sticky_session_ttl") or 3600),
            "cooldown429": int(pool_cfg.get("cooldown_on_429") or 0),
            "cooldownError": int(pool_cfg.get("cooldown_on_error") or 0),
            "maxRetries": int(pool_cfg.get("max_retries") or 0),
            "maxInFlight": int(pool_cfg.get("max_in_flight_per_account") or 0),
            "quotaRouting": QUOTA_ROUTING,
            "quotaPollMs": QUOTA_POLL_MS,
        }

    # -- console pages & static

    @app.get("/", include_in_schema=False)
    async def console_index():
        target = PUBLIC_DIR / "index.html"
        if target.is_file():
            return FileResponse(target, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})
        return JSONResponse({"error": "console UI not found"}, status_code=404)

    @app.get("/styles.css", include_in_schema=False)
    async def console_css():
        return FileResponse(PUBLIC_DIR / "styles.css", media_type="text/css; charset=utf-8")

    @app.get("/app.js", include_in_schema=False)
    async def console_js():
        return FileResponse(PUBLIC_DIR / "app.js", media_type="text/javascript; charset=utf-8")

    @app.get("/shots/{name}", include_in_schema=False)
    async def console_shot(name: str):
        target = SHOTS_DIR / Path(name).name
        if not target.is_file():
            return JSONResponse({"error": "not found"}, status_code=404)
        return FileResponse(target, media_type="image/png", headers={"Cache-Control": "no-cache"})

    # -- console api

    @app.get("/api/health")
    async def api_health():
        def maildesk_ok() -> bool:
            try:
                return httpx.get(f"{MAILDESK}/api/accounts", timeout=4, trust_env=False).status_code == 200
            except Exception:
                return False

        reachable = await run_in_threadpool(maildesk_ok)
        return {
            "ok": True,
            "maildesk": reachable,
            "activeJobId": state.jobs.active_id,
            "queued": state.jobs.queued,
            "register": not DISABLE_REGISTER,
        }

    @app.get("/api/accounts")
    async def api_accounts(refresh: int = 0):
        try:
            cache = await run_in_threadpool(_maildesk_accounts, bool(refresh))
        except Exception as exc:
            return JSONResponse({"error": f"Maildesk 返回 {exc}"}, status_code=502)
        return {"accounts": cache["list"], "fetchedAt": cache["at"]}

    @app.get("/api/jobs")
    async def api_jobs():
        return {"jobs": state.jobs.list_public(), "activeJobId": state.jobs.active_id, "queued": state.jobs.queued}

    @app.post("/api/register")
    async def api_register(request: Request):
        if DISABLE_REGISTER:
            return JSONResponse({"error": "当前部署已关闭浏览器注册（DISABLE_REGISTER=1）"}, status_code=503)
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        email = str(body.get("email") or "").strip().lower()
        if not re.match(r"^[^\s@]+@[^\s@]+\.[^\s@]+$", email):
            return JSONResponse({"error": "邮箱格式不正确"}, status_code=400)
        job = await run_in_threadpool(state.jobs.enqueue, email)
        return {"job": state.jobs.public_job(job)}

    @app.post("/api/jobs/{job_id}/cancel")
    async def api_cancel(job_id: str):
        job = state.jobs.cancel(job_id)
        if job is None:
            return JSONResponse({"error": "任务不存在"}, status_code=404)
        return {"job": state.jobs.public_job(job)}

    @app.post("/api/jobs/{job_id}/reload-page")
    async def api_reload_page(job_id: str):
        job = state.jobs.jobs.get(job_id)
        if job is None:
            return JSONResponse({"error": "任务不存在"}, status_code=404)
        if job.get("status") != "awaiting_human":
            return JSONResponse({"error": "只有等待人工验证的任务可以刷新页面"}, status_code=409)
        job["reload_requested"] = True
        return {"ok": True}

    @app.post("/api/jobs/{job_id}/resume")
    async def api_resume(job_id: str):
        if DISABLE_REGISTER:
            return JSONResponse({"error": "当前部署已关闭浏览器注册（DISABLE_REGISTER=1）"}, status_code=503)
        if job_id not in state.jobs.jobs:
            return JSONResponse({"error": "任务不存在"}, status_code=404)
        job = await run_in_threadpool(state.jobs.resume, job_id)
        if job is None:
            return JSONResponse({"error": "任务正在运行或已完成，无法继续"}, status_code=409)
        return {"job": state.jobs.public_job(job)}

    @app.get("/api/gateway")
    async def api_gateway():
        stats = state.pool.get_stats()
        stats["sticky_sessions"] = state.sticky_store.stats()
        models = await state.adapter.list_models()
        try:
            usage = state.usage_store.get_summary(range_key="24h")
        except Exception:
            usage = {}
        health_pool = {
            key: stats.get(key) for key in ("total", "available", "cooling_down", "dead")
        }
        return {
            "url": f"http://{server_cfg.get('host') or '127.0.0.1'}:{server_cfg.get('port') or 8787}",
            "dir": str(_gateway_dir()),
            "accountsFile": str(_accounts_file(config)),
            "auth": bool(api_key),
            "routing": routing(),
            "reachable": True,
            "health": {"status": "healthy", "provider": state.adapter.name, "pool": health_pool},
            "pool": stats,
            "usage": usage,
            "config": {
                "server": {
                    "port": int(server_cfg.get("port") or 8787),
                    "auth_enabled": bool(api_key),
                    "max_context_chars": int(server_cfg.get("max_context_chars") or 0),
                },
                "provider": {
                    "name": state.adapter.name,
                    "default_model": (config.get("provider") or {}).get("default_model"),
                },
                "models": [{"id": model, "owned_by": state.adapter.name} for model in models],
            },
            "adminError": None,
        }

    @app.get("/api/gateway/quotas")
    async def api_quota(refresh: int = 0):
        data = await run_in_threadpool(state.quota.get, bool(refresh))
        if refresh:
            await run_in_threadpool(state.quota.apply, data)
        return data

    @app.post("/api/gateway/reload")
    async def api_gateway_reload():
        try:
            count = await run_in_threadpool(state.pool.load_accounts)
            return {"ok": True, "count": count, "pool": state.pool.get_stats()}
        except Exception as exc:
            return JSONResponse({"error": f"账号池重载失败：{exc}"}, status_code=502)

    @app.post("/api/gateway/sync")
    async def api_gateway_sync(request: Request):
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        ready = [job for job in list(state.jobs.jobs.values()) if job.get("status") == "success" and job.get("password")]
        email = str(body.get("email") or "").strip().lower()
        targets = ready if body.get("all") else [job for job in ready if job.get("email") == email]
        if not targets:
            return JSONResponse({"error": "没有可同步的已登记账号"}, status_code=404)
        results = []
        for job in targets:
            result = await run_in_threadpool(_gateway_sync_job, job, state.jobs.log)
            results.append({"email": job.get("email"), **result})
        reloaded = False
        try:
            await run_in_threadpool(state.pool.load_accounts)
            reloaded = True
            for job in targets:
                if (job.get("api") or {}).get("status") == "synced":
                    job["api"]["reloaded"] = True
            for item in results:
                if item.get("ok"):
                    item["reloaded"] = True
            state.jobs._save()
        except Exception:
            pass
        return {"ok": True, "synced": sum(1 for item in results if item.get("ok")), "reloaded": reloaded, "results": results}

    @app.post("/api/gateway/account-action")
    async def api_gateway_account_action(request: Request):
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        account_id = str(body.get("accountId") or "").strip()
        action = str(body.get("action") or "").strip()
        if not account_id or action not in ("test", "refresh"):
            return JSONResponse({"error": "参数不正确"}, status_code=400)
        target = next((acc for acc in list(state.pool.accounts) if acc.id == account_id), None)
        if target is None:
            return JSONResponse({"error": f"未找到账号: {account_id}"}, status_code=404)

        if action == "refresh":
            try:
                ok = await state.adapter.refresh_account(target)
                detail = "" if ok else "当前适配器不支持换票或凭据无效"
            except Exception as exc:
                ok = False
                detail = str(exc)
            if not ok:
                return JSONResponse({"error": f"换票失败：{detail}"}, status_code=502)
            state.pool.update_account_token(target, target.token)
            return {"ok": True, "account_id": target.id, "pool": state.pool.get_stats()}

        from core.openai_schema import ChatCompletionRequest, ChatMessage

        models = await state.adapter.list_models()
        model = str((body or {}).get("model") or (config.get("provider") or {}).get("default_model") or (models[0] if models else "default"))
        req = ChatCompletionRequest(
            model=model,
            messages=[ChatMessage(role="user", content="Reply OK")],
            max_tokens=32,
            stream=False,
        )
        started = time.perf_counter()
        try:
            async with state.pool.session_slot(target):
                resp = await state.adapter.chat_completion(req, target)
            state.pool.report_success(target)
            reply = ""
            if resp.choices and resp.choices[0].message:
                reply = str(resp.choices[0].message.content or "").strip()[:120]
            return {
                "ok": True,
                "account_id": target.id,
                "model": model,
                "latency_ms": round((time.perf_counter() - started) * 1000, 1),
                "reply": reply,
            }
        except Exception as exc:
            return {
                "ok": False,
                "account_id": target.id,
                "model": model,
                "latency_ms": round((time.perf_counter() - started) * 1000, 1),
                "error": str(exc),
            }
