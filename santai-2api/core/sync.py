"""从 register-template 注册母港或派生子工程同步账号凭据流水线 (Register Sync Pipeline)。

支持：
1. 智能目录与文件探测 (探测工程根、results/accounts.txt 等)；
2. 规范解析标准 4 列格式: email----password----token/cookie----timestamp；
3. 动态去重防插重，安全追加写入 2API 的 accounts.txt；
4. 联动中央 IP 中枢 (Easy Proxies)，重新为新上号分配专属粘性端口 (:24000~:24112)。
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from core.locks import atomic_write_text_safe, interprocess_file_lock


def resolve_register_accounts_file(source: str | Path) -> Path | None:
    """智能解析注册工程或文件的真实 accounts 路径。"""
    p = Path(source).resolve()
    if p.is_file():
        return p

    if p.is_dir():
        # 常见注册工程路径优先级
        candidates = [
            p / "results" / "accounts.txt",
            p / "accounts.txt",
            p / "results" / "accounts_valid.txt",
            p / "results" / "valid_accounts.txt",
        ]
        for c in candidates:
            if c.exists() and c.is_file():
                return c

        # 模糊查找
        matches = list(p.glob("**/accounts*.txt"))
        if matches:
            return matches[0]

    return None


def parse_account_line(line: str) -> Tuple[str, str, str, str]:
    """解析一行账号，返回 (email, password, token, timestamp)。"""
    clean = line.strip()
    if not clean or clean.startswith("#"):
        return "", "", "", ""

    if "----" in clean:
        parts = clean.split("----")
        if len(parts) >= 4:
            return parts[0].strip(), parts[1].strip(), parts[2].strip(), parts[3].strip()
        elif len(parts) == 3:
            return parts[0].strip(), parts[1].strip(), parts[2].strip(), ""
        elif len(parts) == 2:
            return parts[0].strip(), "", parts[1].strip(), ""
    else:
        # 纯 Token 模式
        return "", "", clean, ""

    return "", "", "", ""


def sync_accounts_from_register(
    source: str | Path,
    dest_file: str | Path = "accounts.txt",
) -> Dict[str, Any]:
    """从注册工程同步账号至 2API 目标 accounts.txt。"""
    resolved_src = resolve_register_accounts_file(source)
    if not resolved_src or not resolved_src.exists():
        return {
            "success": False,
            "error": f"未找到有效账号源文件: {source}",
            "scanned": 0,
            "added": 0,
            "duplicates": 0,
        }

    dest_path = Path(dest_file).resolve()
    existing_tokens: Set[str] = set()
    existing_emails: Set[str] = set()
    new_lines: List[str] = []
    scanned_count = 0
    dup_count = 0

    with interprocess_file_lock(dest_path):
        existing_raw = ""
        # 1. 扫描现有账号防插重
        if dest_path.exists():
            existing_raw = dest_path.read_text(encoding="utf-8", errors="ignore")
            for line in existing_raw.splitlines():
                em, _, tok, _ = parse_account_line(line)
                if tok:
                    existing_tokens.add(tok)
                if em:
                    existing_emails.add(em)

        # 2. 扫描待同步源文件
        with open(resolved_src, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                em, pwd, tok, ts = parse_account_line(line)
                if not tok:
                    continue

                scanned_count += 1

                # 校验去重 (Token 相同或 Email 相同均视为重复)
                if tok in existing_tokens or (em and em in existing_emails):
                    dup_count += 1
                    continue

                # 格式规整：优先标准 4 列
                timestamp_val = ts or time.strftime("%Y-%m-%d %H:%M:%S")
                if em and pwd:
                    formatted_line = f"{em}----{pwd}----{tok}----{timestamp_val}"
                elif em:
                    formatted_line = f"{em}--------{tok}----{timestamp_val}"
                else:
                    formatted_line = f"{tok}"

                new_lines.append(formatted_line)
                existing_tokens.add(tok)
                if em:
                    existing_emails.add(em)

        # 3. 原子合并回写目标文件
        if new_lines:
            prefix = existing_raw
            if prefix and not prefix.endswith("\n"):
                prefix += "\n"
            atomic_write_text_safe(dest_path, prefix + "\n".join(new_lines) + "\n")

    return {
        "success": True,
        "source_file": str(resolved_src),
        "dest_file": str(dest_path),
        "scanned": scanned_count,
        "added": len(new_lines),
        "duplicates": dup_count,
    }
