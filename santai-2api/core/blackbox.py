"""黑匣子与异常物证落盘模块 (Blackbox Dump)。

当上游接口变动、WAF 盾拦截或解析失败时，完整固化网络现场供定点排查。
"""

from __future__ import annotations

import json
import os
import time
import traceback
from pathlib import Path
from typing import Any, Dict, Optional


def dump_error(
    provider_name: str,
    account_id: str,
    error: Exception,
    request_data: Optional[Dict[str, Any]] = None,
    upstream_response_text: Optional[str] = None,
    status_code: Optional[int] = None,
    errors_dir: str = "results/errors",
) -> str:
    """将异常物证写入 <errors_dir>/<timestamp>_<provider>/"""
    ts = time.strftime("%Y%m%d_%H%M%S")
    base_dir = Path(errors_dir) / f"{ts}_{provider_name}"
    base_dir.mkdir(parents=True, exist_ok=True)

    data = {
        "timestamp": ts,
        "provider": provider_name,
        "account_id": account_id,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "status_code": status_code,
        "request_data": request_data,
        "traceback": traceback.format_exc(),
    }

    err_file = base_dir / "error.json"
    with open(err_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    if upstream_response_text:
        raw_file = base_dir / "upstream_raw.txt"
        with open(raw_file, "w", encoding="utf-8") as f:
            f.write(upstream_response_text)

    return str(err_file)
