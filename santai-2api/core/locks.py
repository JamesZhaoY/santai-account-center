"""跨进程文件排他锁与原子写工具 (Cross-Process File Locks & Atomic I/O)。

复利自 register-template 工业并发实战：
1. interprocess_file_lock：按目标文件隔离的进程内线程锁 + OS 内核排他锁 (Windows msvcrt / POSIX fcntl)，
   超时显式抛 TimeoutError，绝不静默降级为无锁写入；
2. atomic_write_text_safe：按 PID+TID 唯一临时文件写入后原子替换，杜绝半截文件或并发互踩；
3. load_json_dict_strict：严格区分“文件不存在”与“JSON 损坏”，损坏时先备份 .corrupt 再显式抛错。
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterator

_THREAD_LOCKS: Dict[str, threading.Lock] = {}
_THREAD_LOCKS_GUARD = threading.Lock()


def _thread_lock_for(lock_path: str) -> threading.Lock:
    """按锁文件路径返回对应的进程内线程锁（同文件互斥，不同文件并发无阻）。"""
    with _THREAD_LOCKS_GUARD:
        lk = _THREAD_LOCKS.get(lock_path)
        if lk is None:
            lk = threading.Lock()
            _THREAD_LOCKS[lock_path] = lk
        return lk


@contextlib.contextmanager
def interprocess_file_lock(lock_file_path: str | Path, timeout: float = 10.0) -> Iterator[None]:
    """跨线程 + 跨进程双重文件排他锁。"""
    target = Path(lock_file_path)
    lock_file = target.with_suffix(target.suffix + ".lock")
    lock_file.parent.mkdir(parents=True, exist_ok=True)

    total_timeout = max(0.0, float(timeout))
    deadline = time.monotonic() + total_timeout
    thread_lock = _thread_lock_for(str(lock_file.resolve()))
    acquired_thread = (
        thread_lock.acquire(timeout=total_timeout)
        if total_timeout > 0.0
        else thread_lock.acquire(blocking=False)
    )
    if not acquired_thread:
        raise TimeoutError(f"文件锁等待 {timeout}s 超时（线程锁竞争），已拒绝无锁写入: {lock_file}")

    try:
        fd = None
        while True:
            try:
                if sys.platform == "win32":
                    import msvcrt

                    fd = open(lock_file, "a+b")
                    msvcrt.locking(fd.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fd = open(lock_file, "a+", encoding="utf-8")
                    fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except (IOError, OSError, PermissionError):
                if fd is not None:
                    try:
                        fd.close()
                    except Exception:
                        pass
                    fd = None
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    raise TimeoutError(f"文件锁等待 {timeout}s 超时（跨进程竞争），已拒绝无锁写入: {lock_file}")
                time.sleep(min(0.05, remaining))

        try:
            yield
        finally:
            if fd is not None:
                try:
                    if sys.platform == "win32":
                        import msvcrt

                        fd.seek(0)
                        msvcrt.locking(fd.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        import fcntl

                        fcntl.flock(fd.fileno(), fcntl.LOCK_UN)
                except Exception:
                    pass
                finally:
                    try:
                        fd.close()
                    except Exception:
                        pass
    finally:
        thread_lock.release()


def atomic_write_text_safe(path: str | Path, text: str) -> None:
    """使用 PID+TID 唯一临时文件原子替换目标文件，避免共享 .tmp 互踩或截断损坏。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(target)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def load_json_dict_strict(path: str | Path) -> Dict[str, Any]:
    """严格读取 JSON 对象：缺失返回空字典；解析损坏先备份 .corrupt 再抛 ValueError。"""
    target = Path(path)
    if not target.exists():
        return {}
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except Exception as exc:
        backup = target.with_suffix(target.suffix + ".corrupt")
        try:
            shutil.copy2(target, backup)
        except OSError:
            pass
        raise ValueError(f"JSON 文件损坏（已备份至 {backup.name}）: {target}") from exc
    if not isinstance(data, dict):
        backup = target.with_suffix(target.suffix + ".corrupt")
        try:
            shutil.copy2(target, backup)
        except OSError:
            pass
        raise ValueError(f"JSON 顶层必须是对象（已备份至 {backup.name}）: {target}")
    return data
