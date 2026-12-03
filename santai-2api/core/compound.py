"""2API 工程通用复利回哺与现场治理中枢 (Compounding Backfeed Engine)。

复利自 register-template/core/compound.py 成熟治理体系：
1. run_compound_backfeed (--compound <site>)：
   - 定位派生子工程并核验产物结构、run.bat CRLF 与根目录洁癖；
   - 核验母港 docs/CASE_STUDIES.md 已登记战例（缺条目直接退出码 2，绝不假成功）；
   - 核验 AGENTS.md (<=15KB) 与各 SKILL.md (<=8KB) 体积红线；
   - 自动检测母港 Git 仓库并核验/打上 <site>-v1.0 附注标签（打标失败直接退出码 3）。
2. run_tidy_subproject (--tidy <site> [--apply])：
   - 扫描子工程根目录游离临时调试脚本，默认只读预览，传 --apply 安全收拢进 scratch/。
"""

from __future__ import annotations

import shutil
import subprocess
import time
from pathlib import Path
from typing import List, Optional

MOTHER_ROOT = Path(__file__).resolve().parent.parent
WORKSPACE_ROOT = MOTHER_ROOT.parent

ALLOWED_ROOT_PY = frozenset({"main.py", "demo_agent.py"})
STRAY_PATTERNS = ("*.har", "*.curl", "curl*.txt", "debug_*.txt", "probe_*.json", "capture_*.json")


def find_subproject_dir(site_target: str, workspace_root: Optional[Path] = None) -> Optional[Path]:
    """在工作区定位目标 2API 子工程目录。"""
    raw = Path(site_target)
    if raw.exists() and raw.is_dir():
        return raw.resolve()

    ws = (workspace_root or WORKSPACE_ROOT).resolve()
    clean = site_target.strip().lower().replace("_", "-")
    if clean.endswith("-2api"):
        base = clean[:-5]
    else:
        base = clean

    candidates = [
        ws / f"{base}-2api",
        ws / clean,
        ws / base,
    ]
    for cand in candidates:
        if cand.exists() and cand.is_dir():
            return cand.resolve()
    return None


def find_stray_root_files(sub_dir: Path) -> List[Path]:
    """扫描子工程根目录中应归拢进 scratch/ 的游离脚本与抓包样本。"""
    strays: List[Path] = []
    for py_file in sorted(sub_dir.glob("*.py")):
        if py_file.name not in ALLOWED_ROOT_PY:
            strays.append(py_file)
    for pat in STRAY_PATTERNS:
        for f in sorted(sub_dir.glob(pat)):
            if f.is_file() and f not in strays:
                strays.append(f)
    return strays


def run_tidy_subproject(
    site_target: str,
    apply: bool = False,
    workspace_root: Optional[Path] = None,
) -> int:
    """扫描并收拢子工程根目录的游离临时文件至 scratch/（默认只读预览）。"""
    sub_dir = find_subproject_dir(site_target, workspace_root=workspace_root)
    if not sub_dir:
        print(f"[-] 未找到目标子工程: {site_target}")
        return 1

    strays = find_stray_root_files(sub_dir)
    mode = "执行收拢 (--apply)" if apply else "只读预览 (加 --apply 执行移动)"
    print("=" * 68)
    print(f"[*] 2API 子工程根目录洁癖治理: {sub_dir.name} [{mode}]")
    print("=" * 68)

    if not strays:
        print("[+] 根目录非常干净，无游离调试脚本或抓包样本。")
        return 0

    scratch_dir = sub_dir / "scratch"
    moved = 0
    for f in strays:
        if not apply:
            print(f"  [预览] 将移动: {f.name} -> scratch/{f.name}")
            continue
        scratch_dir.mkdir(parents=True, exist_ok=True)
        dest = scratch_dir / f.name
        if dest.exists():
            stamp = time.strftime("%Y%m%d_%H%M%S")
            dest = scratch_dir / f"{f.stem}_{stamp}{f.suffix}"
        shutil.move(str(f), str(dest))
        print(f"  [+] 已收拢: {f.name} -> scratch/{dest.name}")
        moved += 1

    if apply:
        print(f"\n[OK] 共收拢 {moved} 个文件至 {scratch_dir}")
    else:
        print(f"\n[*] 共发现 {len(strays)} 个游离文件；确认后运行 --tidy {site_target} --apply 归拢。")
    return 0


def _detect_git_root(directory: Path) -> Optional[Path]:
    """通过 git rev-parse 自动探测目录所属 Git 根（兼容母港独立仓与共用根仓）。"""
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=str(directory),
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return Path(out).resolve() if out else None
    except Exception:
        return None


def _check_crlf(file_path: Path) -> bool:
    raw = file_path.read_bytes()
    return b"\r\n" in raw and b"\n" not in raw.replace(b"\r\n", b"")


def run_compound_backfeed(
    site_target: str,
    tag_version: str = "v1.0",
    mother_root: Optional[Path] = None,
    workspace_root: Optional[Path] = None,
    skip_tag: bool = False,
) -> int:
    """一键核验子工程实战成果、回哺母港台账并建立 Milestone 附注标签。

    退出码契约（零假成功）：
    - 0: 全部核验与标签闭环通过
    - 1: 子工程或母港台账文件不存在
    - 2: 母港 docs/CASE_STUDIES.md 尚未登记该站点战例
    - 3: Git Milestone 附注标签创建失败
    """
    m_root = (mother_root or MOTHER_ROOT).resolve()
    ws_root = (workspace_root or m_root.parent).resolve()

    print("=" * 68)
    print(f"★ 启动 2API 复利回哺流水线: 目标站点 [{site_target}]")
    print("=" * 68)

    sub_dir = find_subproject_dir(site_target, workspace_root=ws_root)
    if not sub_dir:
        print(f"[-] 未找到 2API 子工程目录: {site_target}")
        print(f"    期望路径: {ws_root / '<site>-2api'}")
        return 1

    site_name = sub_dir.name
    clean_slug = site_name[:-5] if site_name.endswith("-2api") else site_name
    print(f"[+] 定位到子工程路径: {sub_dir}")

    # 1. 子工程结构与洁癖检查
    adapters = [p.name for p in sorted((sub_dir / "providers").glob("*.py")) if p.name != "__init__.py"]
    has_console = (sub_dir / "web" / "console.html").is_file() or (sub_dir / "web" / "index.html").is_file()
    run_bat = sub_dir / "run.bat"
    crlf_ok = run_bat.is_file() and _check_crlf(run_bat)
    strays = find_stray_root_files(sub_dir)

    print(f"[+] 业务适配器: {adapters or ['未检测到 providers/*.py']}")
    print(f"[+] 内置控制台: {'就绪' if has_console else '缺失'} | run.bat CRLF: {'通过' if crlf_ok else '需修复'}")
    if strays:
        print(f"[!] 根目录存在 {len(strays)} 个游离临时文件: {[p.name for p in strays]}")
        print(f"    建议执行: python main.py --tidy {clean_slug} --apply")
    else:
        print("[+] 子工程根目录洁癖通过 (0 个游离临时脚本)")

    # 2. 核验母港 docs/CASE_STUDIES.md 战例台账（缺条目硬失败）
    case_file = m_root / "docs" / "CASE_STUDIES.md"
    if not case_file.is_file():
        print(f"[-] 母港缺失台账文件: {case_file}")
        return 1

    case_text = case_file.read_text(encoding="utf-8", errors="ignore")
    if site_name in case_text or f"**{clean_slug}**" in case_text or f"`{site_name}`" in case_text:
        print(f"[+] 台账核验通过: [{site_name}] 已登记在母港 docs/CASE_STUDIES.md")
    else:
        print(f"[-] 失败: [{site_name}] 尚未登记在母港 docs/CASE_STUDIES.md 中，拒绝假成功。")
        print("    请先按「1记➔2抽➔3锁」补充该站战例后再执行 --compound。")
        return 2

    # 3. 检查母港文档体积红线
    agents_file = m_root / "AGENTS.md"
    if agents_file.is_file():
        kb = agents_file.stat().st_size / 1024.0
        status_str = "通过" if kb <= 15.0 else "超标(>15KB，请瘦身)"
        print(f"[+] 母港 AGENTS.md 体积: {kb:.1f} KB ({status_str})")

    skills_dir = m_root / ".agents" / "skills"
    if skills_dir.is_dir():
        oversized = [
            f"{sk.parent.name}({sk.stat().st_size / 1024.0:.1f}KB)"
            for sk in sorted(skills_dir.glob("*/SKILL.md"))
            if sk.stat().st_size > 8 * 1024
        ]
        if oversized:
            print(f"[!] 超标 Skill (>8KB): {', '.join(oversized)}")
        else:
            print("[+] 全部母港 Skill 体积 <= 8.0 KB")

    if skip_tag:
        print("\n[OK] 复利回哺核验通过（已按参数跳过 Git 打标）。")
        return 0

    # 4. 自动核验/建立母港 Milestone 附注标签
    tag_name = f"{clean_slug}-{tag_version}"
    git_root = _detect_git_root(m_root)
    if not git_root:
        print(f"[-] 失败: 未检测到母港 Git 仓库，无法建立标签 [{tag_name}]（退出码 3）。")
        return 3

    print(f"\n[+] 正在核验母港 Milestone 标签: {tag_name} (仓库: {git_root})")
    tag_already = False
    try:
        existing_tags = subprocess.check_output(
            ["git", "tag", "-l"],
            cwd=str(git_root),
            text=True,
        ).splitlines()
        if tag_name in existing_tags:
            print(f"    - 附注标签 [{tag_name}] 已存在，保持对齐。")
            tag_already = True
        else:
            msg = (
                f"复利回哺: {site_name} 实战通用底座已回哺母港 2api-template "
                f"(适配器={len(adapters)}，控制台={'就绪' if has_console else '无'})"
            )
            subprocess.run(
                ["git", "tag", "-a", tag_name, "-m", msg],
                cwd=str(git_root),
                check=True,
            )
            print(f"    ★ 成功创建母港附注标签: [{tag_name}]")
    except Exception as exc:
        print(f"    [-] 母港标签操作失败: {type(exc).__name__}: {exc}")
        return 3

    # 5. 若子工程拥有独立 .git，顺带核验子工程版本标签
    sub_git = _detect_git_root(sub_dir)
    if sub_git and sub_git != git_root:
        try:
            sub_tags = subprocess.check_output(["git", "tag", "-l"], cwd=str(sub_git), text=True).splitlines()
            if any(t.startswith("v") for t in sub_tags):
                print(f"[+] 子工程独立仓已存在版本标签: {sub_tags[-1]}")
            else:
                print(f"[*] 提示: 子工程为独立 Git 仓，可按需打版本标: git -C {sub_dir} tag -a v1.0.0 -m \"...\"")
        except Exception:
            pass

    suffix = "（标签已存在）" if tag_already else ""
    print("\n" + "=" * 68)
    print(f"  [OK] 站点 [{site_name}] 2API 复利闭环核验通过！{suffix}")
    print("=" * 68)
    return 0
