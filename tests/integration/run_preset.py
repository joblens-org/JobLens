#!/usr/bin/env python3
"""
JobLens 集成测试 — 预设驱动的编排器 (纯 Python 实现)

用法:
    ./run_preset.py <name>             精确匹配预设
    ./run_preset.py --list             列出所有预设
    ./run_preset.py --match <glob>     运行 glob 匹配的预设
    ./run_preset.py validate <file>    YAML schema 校验

环境变量:
    DRY_RUN=1    — 仅生成 env/Vagrantfile, 不执行 vagrant 命令
    KEEP_VMS=1   — 测试后保留 VM (跳过 vagrant destroy)
"""

import argparse
import contextlib
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import yaml

# ── 路径常量 ──────────────────────────────────────────────────────────────
SCRIPT_DIR = Path(__file__).resolve().parent
PRESETS_DIR = SCRIPT_DIR / "presets"
RUNTIME_DIR = SCRIPT_DIR / ".runtime"
VAGRANT_TEMPLATE = SCRIPT_DIR / "Vagrantfile.template"
VAGRANTFILE = SCRIPT_DIR / "Vagrantfile"
PYTEST_TIMEOUT = 1800
DESTROY_TIMEOUT = 120
VAGRANT_UP_TIMEOUT = 1200


# ══════════════════════════════════════════════════════════════════════════
# CLI 参数解析
# ══════════════════════════════════════════════════════════════════════════

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="JobLens 集成测试预设编排器",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
    运行单个预设: ./run_preset.py alm9-default
    列出所有预设: ./run_preset.py --list
    运行匹配预设: ./run_preset.py --match "alm9-*"
    校验预设文件: ./run_preset.py validate presets/alm9-default.yaml
    ./run_preset.py alm9-default --skip-vagrant-up --skip-vagrant-destroy
        """,
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("name", nargs="?", help="精确 preset 名称 (不含 .yaml)")
    group.add_argument("--list", "-l", action="store_true", help="列出所有可用预设")
    group.add_argument("--match", "-m", metavar="PATTERN", help="运行 glob 匹配的预设 (如 alm9-*)")

    parser.add_argument("--skip-vagrant-up", action="store_true",
                        help="跳过 vagrant up (VM 已由外部启动)")
    parser.add_argument("--skip-vagrant-destroy", action="store_true",
                        help="跳过 vagrant destroy (由外部清理 VM)")
    parser.add_argument("--keep-vms", action="store_true",
                        help="等价于 --skip-vagrant-destroy")
    parser.add_argument("--gate", action="store_true", help="运行必跑节点并严格验证结果")
    parser.add_argument("--report-dir", type=Path, help="按 preset 保存运行报告的目录")
    parser.add_argument("extra", nargs="*", help=argparse.SUPPRESS)
    return parser


# ══════════════════════════════════════════════════════════════════════════
# 工具函数
# ══════════════════════════════════════════════════════════════════════════

def fatal(msg: str) -> None:
    """打印 FATAL 错误并退出。"""
    print(f"FATAL: {msg}", file=sys.stderr)
    sys.exit(1)


def run_vagrant(cmd: str, capture: bool = False, stdin_data: bytes | None = None) -> subprocess.CompletedProcess[Any]:
    """在 tests/integration/ 目录下运行 vagrant 命令。"""
    proc = subprocess.run(
        ["vagrant"] + cmd.split(),
        cwd=SCRIPT_DIR,
        capture_output=capture,
        input=stdin_data,
        text=(stdin_data is None),  # 仅当无二进制输入时用 text 模式
    )
    if not capture and stdin_data is not None:
        # 重新运行以正确传递二进制 stdin
        proc = subprocess.run(
            ["vagrant"] + cmd.split(),
            cwd=SCRIPT_DIR,
            input=stdin_data,
            capture_output=capture,
        )
    return proc


class StartupGroupUncertain(Exception):
    """Startup descendants could still be alive; destroying the VM would race."""


def _startup_group_quiescent(pid: int) -> bool:
    """Conservatively check Linux /proc; zombies alone cannot perform I/O."""
    try:
        proc = Path("/proc")
        if not (proc / "self/stat").is_file():
            return False
        # A restricted procfs can hide group members; in that case absence of
        # a visible live process is not proof that it has stopped.
        for line in (proc / "mounts").read_text(encoding="ascii").splitlines():
            fields = line.split()
            if len(fields) >= 4 and fields[1] == "/proc" and fields[2] == "proc":
                if any(option.startswith("hidepid=") and option != "hidepid=0"
                       for option in fields[3].split(",")):
                    return False
                break
        else:
            return False
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        entries = list(proc.iterdir())
        found = False
        for entry in entries:
            if not entry.name.isdecimal():
                continue
            try:
                data = (entry / "stat").read_text(encoding="ascii")
            except FileNotFoundError:
                if entry.exists():
                    return False
                continue  # Process exited during enumeration.
            fields = data[data.rfind(")") + 2:].split()
            if len(fields) < 3:
                return False
            if int(fields[2]) == pid:
                found = True
                if fields[0] not in {"Z", "X"}:
                    return False
        if found:
            return True
        # A visible group with no visible members is not proof of quiescence.
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return True
        return False
    except (OSError, ValueError, UnicodeError):
        return False


def _wait_for_startup_group(pid: int, timeout: float = 2.0) -> bool:
    """Wait a bounded interval for killed startup descendants to stop."""
    deadline = time.monotonic() + timeout
    while True:
        if _startup_group_quiescent(pid):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


def _terminate_process_group(pid: int) -> None:
    """Stop only the isolated group started by this runner."""
    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 0.5
    while time.monotonic() < deadline:
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _redacted(text: str, environment: dict[str, str]) -> str:
    secrets = sorted({value for key, value in environment.items()
                      if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)},
                     key=len, reverse=True)
    for secret in secrets:
        text = text.replace(secret, "[REDACTED]")
    return text


def _redacted_ssh(node: str, command: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Keep setup subprocess diagnostics behind the same publication boundary."""
    output = io.StringIO()
    try:
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            return vagrant_ssh(node, command, check=check)
    finally:
        print(_redacted(output.getvalue(), dict(os.environ)), end="", flush=True)


def _deploy_with_guest_redaction(command: str, state: dict[str, Any]) -> None:
    """Hold deployment output in memory until the guest token can sanitize it."""
    buffered = io.StringIO()
    failure: BaseException | None = None
    try:
        with contextlib.redirect_stdout(buffered), contextlib.redirect_stderr(buffered):
            result = vagrant_ssh("worker", command)
        if result is not None:
            buffered.write(result.stdout or "")
            buffered.write(result.stderr or "")
    except BaseException as exc:
        failure = exc
    try:
        environment = pytest_child_environment()
    except Exception:
        state["guest_secret_unavailable"] = True
        print("  deployment output withheld: guest credential unavailable", flush=True)
        if failure is not None:
            if isinstance(failure, subprocess.CalledProcessError):
                raise subprocess.CalledProcessError(failure.returncode, "guest deployment") from None
            raise failure from None
        raise ValueError("guest credential unavailable") from None
    state["redaction_env"] = environment
    print(_redacted(buffered.getvalue(), environment), end="", flush=True)
    if failure is not None:
        if isinstance(failure, subprocess.CalledProcessError):
            raise subprocess.CalledProcessError(failure.returncode, "guest deployment") from None
        raise failure from None


def _run_bounded_group(cmd: list[str], *, cwd: Path, env: dict[str, str],
    stdout: Any, timeout: float) -> int:
    """Bound execution and stop its whole process group on timeout or interruption."""
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=stdout,
                            stderr=subprocess.STDOUT, start_new_session=True)
    try:
        returncode = proc.wait(timeout=timeout)
    except BaseException as original:
        if cmd[:2] == ["vagrant", "up"]:
            try:
                try:
                    _terminate_process_group(proc.pid)
                    proc.wait(timeout=5)
                except (OSError, subprocess.SubprocessError):
                    print("⚠ child process cleanup incomplete", file=sys.stderr)
                quiescent = _wait_for_startup_group(proc.pid)
            except BaseException as interruption:
                raise StartupGroupUncertain("startup group cleanup uncertain") from interruption
            if not quiescent:
                raise StartupGroupUncertain("startup group cleanup uncertain") from original
        else:
            try:
                _terminate_process_group(proc.pid)
                proc.wait(timeout=5)
            except (OSError, subprocess.SubprocessError):
                print("⚠ child process cleanup incomplete", file=sys.stderr)
        raise
    if cmd[:2] == ["vagrant", "up"]:
        try:
            _terminate_process_group(proc.pid)
            quiescent = _wait_for_startup_group(proc.pid)
        except BaseException as original:
            raise StartupGroupUncertain("startup group cleanup uncertain") from original
        if not quiescent:
            raise StartupGroupUncertain("startup group cleanup uncertain")
    else:
        _terminate_process_group(proc.pid)
    return returncode


def _run_status_command(command: list[str], timeout: int = 20) -> int:
    """Report bounded setup status without publishing untrusted child output."""
    result = subprocess.run(command, cwd=SCRIPT_DIR, capture_output=True, text=True,
                            timeout=timeout, check=False)
    print(f"  {command[0]} exit={result.returncode}", flush=True)
    return result.returncode


def _owned_jobs_cleanup_confirmed(marker: Path) -> bool:
    try:
        return marker.is_file() and not marker.is_symlink() and marker.read_text(encoding="utf-8") == "clean\n"
    except OSError:
        return False


def vagrant_ssh(node: str, command: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """在指定节点上通过 vagrant ssh 执行命令, 失败时打印完整输出。"""
    proc = subprocess.run(
        ["vagrant", "ssh", node, "-c", command],
        cwd=SCRIPT_DIR,
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        print(f"\n--- vagrant ssh {node} 失败 (exit {proc.returncode}) ---")
        if proc.stdout.strip():
            print(f"[stdout]\n{proc.stdout}")
        if proc.stderr.strip():
            # 过滤掉 Vagrant 自身的无关警告 (如 libvirt_ip_command)
            stderr_filtered = "\n".join(
                line for line in proc.stderr.splitlines()
                if "libvirt_ip_command" not in line
            )
            if stderr_filtered.strip():
                print(f"[stderr]\n{stderr_filtered}")
        print("---")
    if check:
        proc.check_returncode()
    return proc


def vagrant_cat(node: str, path: str) -> bytes:
    """从 VM 节点读取文件内容, 失败时打印错误。"""
    proc = subprocess.run(
        ["vagrant", "ssh", node, "-c", f"sudo cat {path}"],
        cwd=SCRIPT_DIR,
        capture_output=True,
        text=False,
    )
    if proc.returncode != 0:
        print(f"\n--- vagrant cat {node}:{path} 失败 (exit {proc.returncode}) ---")
        if proc.stderr:
            stderr_str = proc.stderr.decode(errors="replace")
            print(f"[stderr]\n{_redacted(stderr_str, dict(os.environ))}")
        print("---")
        proc.check_returncode()
    return proc.stdout


def vagrant_write(node: str, path: str, data: bytes) -> None:
    """通过 sudo tee 将数据写入 VM 节点文件, 失败时打印错误。"""
    proc = subprocess.run(
        ["vagrant", "ssh", node, "-c", f"sudo tee {path} > /dev/null"],
        cwd=SCRIPT_DIR,
        input=data,
        capture_output=True,
    )
    if proc.returncode != 0:
        print(f"\n--- vagrant write {node}:{path} 失败 (exit {proc.returncode}) ---")
        if proc.stderr:
            stderr_str = proc.stderr.decode(errors="replace")
            print(f"[stderr]\n{_redacted(stderr_str, dict(os.environ))}")
        print("---")
        proc.check_returncode()


def vagrant_command(node: str, command: str, timeout: int = 30) -> subprocess.CompletedProcess[str] | None:
    """执行最佳努力 VM 命令，失败时返回 None 并保留主流程。"""
    try:
        return subprocess.run(
            ["vagrant", "ssh", node, "-c", command],
            cwd=SCRIPT_DIR,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except (subprocess.TimeoutExpired, subprocess.SubprocessError, OSError) as e:
        print(f"  ⚠ vagrant ssh {node} 执行失败: {e}", flush=True)
        return None


def _vms_running() -> bool:
    """快速判断 Vagrant VM 是否处于可诊断/可清理状态。"""
    try:
        proc = subprocess.run(
            ["vagrant", "status"],
            cwd=SCRIPT_DIR,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (subprocess.TimeoutExpired, subprocess.SubprocessError, OSError):
        return False
    return "running" in proc.stdout


def _print_vm_section(node: str, title: str, command: str, timeout: int = 20) -> None:
    """打印 VM 诊断段落，命令失败也继续输出可用信息。"""
    print(f"  --- {title} ({node}) ---", flush=True)
    proc = vagrant_command(node, command, timeout=timeout)
    if proc is None:
        return
    output = proc.stdout.strip() or proc.stderr.strip()
    if output:
        print(output, flush=True)
    else:
        print("  (空输出)", flush=True)


def _diagnose_joblens() -> None:
    """收集 JobLens core/trigger/eBPF/FileWriter 诊断日志。"""
    print("  === JobLens 诊断 ===", flush=True)
    _print_vm_section(
        "worker",
        "JobLens 服务状态",
        "echo '=== joblens ==='; systemctl is-active joblens 2>&1 || true; "
        "echo '=== joblens-trigger ==='; systemctl is-active joblens-trigger 2>&1 || true; "
        "echo '=== listening ports ==='; sudo ss -tlnp 2>/dev/null | grep -E '7592|JobLens|gunicorn' || true",
        timeout=20,
    )
    _print_vm_section(
        "worker",
        "JobLens core 日志",
        "sudo journalctl -u joblens --no-pager --since '30 minutes ago' 2>&1 || true",
        timeout=20,
    )
    _print_vm_section(
        "worker",
        "JobLens trigger 日志",
        "sudo journalctl -u joblens-trigger --no-pager --since '30 minutes ago' 2>&1 || true",
        timeout=20,
    )
    _print_vm_section(
        "worker",
        "JobLens eBPF 快照",
        "echo '=== bpftool joblens programs ==='; sudo bpftool prog list 2>&1 | grep -i joblens || true; "
        "echo '=== watcher init/error logs ==='; "
        "sudo journalctl -u joblens --no-pager --since '30 minutes ago' 2>&1 "
        "| grep -Ei 'CondorJobWatcher|SlurmJobWatcher|init ebpf|inited auto add|ebpf got exec|built job|added .* jobs|error|warn' "
        "|| true",
        timeout=20,
    )
    _print_vm_section(
        "worker",
        "JobLens FileWriter 输出",
        "echo '=== /var/log/joblens/output.log tail ==='; "
        "sudo test -f /var/log/joblens/output.log "
        "&& sudo tail -n 80 /var/log/joblens/output.log "
        "|| echo '/var/log/joblens/output.log 不存在'",
        timeout=20,
    )


def cleanup_runtime_state(reason: str) -> None:
    """预设间最佳努力清理，避免 KEEP_VMS 复用 VM 时残留作业污染下一轮。"""
    print(f"  === 运行时状态清理: {reason} ===", flush=True)
    if not _vms_running():
        print("  ℹ VM 不在运行状态，跳过运行时清理", flush=True)
        return

    # Each pytest fixture removes its own submitted scheduler IDs; never cancel
    # unrelated jobs when an operator elected to reuse the VMs.
    _print_vm_section(
        "worker",
        "重置 JobLens 运行时状态",
        "sudo systemctl stop joblens-trigger 2>/dev/null || true; "
        "sudo systemctl stop joblens 2>/dev/null || true; "
        "sudo rm -rf /var/JobLens/job.db 2>/dev/null || true; "
        "sudo rm -f /var/JobLens/JobLens.lock 2>/dev/null || true; "
        "sudo bpftool prog detach pinned /sys/fs/bpf/* 2>/dev/null || true; "
        "sudo rm -rf /sys/fs/bpf/joblens* 2>/dev/null || true; "
        "sudo mkdir -p /var/log/joblens; "
        "sudo truncate -s 0 /var/log/joblens/output.log 2>/dev/null || true; "
        "sudo systemctl start joblens 2>/dev/null || true; "
        "sudo systemctl start joblens-trigger 2>/dev/null || true; "
        "echo '=== services ==='; systemctl is-active joblens 2>&1 || true; "
        "systemctl is-active joblens-trigger 2>&1 || true",
        timeout=40,
    )


# ══════════════════════════════════════════════════════════════════════════
# 预设发现与校验
# ══════════════════════════════════════════════════════════════════════════

VALID_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]*$")


def validate_name(name: str) -> bool:
    """校验 preset 名称合法性: 小写字母开头, 仅含 [a-z0-9_-]."""
    if re.search(r"[/\s]", name) or ".." in name:
        print(f"❌ 错误: 无效的 preset 名称 '{name}' — 包含禁止字符 (/、..、空格)", file=sys.stderr)
        return False
    if not VALID_NAME_RE.match(name):
        print(f"❌ 错误: 无效的 preset 名称 '{name}'"
              f" — 必须以小写字母开头, 仅含小写字母/数字/连字符/下划线", file=sys.stderr)
        return False
    return True


def find_presets(name: str | None = None, pattern: str | None = None) -> list[Path]:
    """
    发现预设文件, 支持三种模式:
    - name: 精确匹配 presets/<name>.yaml
    - pattern: glob 匹配 presets/<pattern>.yaml
    - 无参数: 列出所有 presets/*.yaml
    """
    if not PRESETS_DIR.is_dir():
        print(f"❌ 错误: presets 目录不存在: {PRESETS_DIR}", file=sys.stderr)
        return []

    if name:
        if not validate_name(name):
            return []
        preset_file = PRESETS_DIR / f"{name}.yaml"
        if preset_file.is_file():
            return [preset_file]
        print(f"❌ 错误: 未找到预设 '{name}' (查找路径: {preset_file})", file=sys.stderr)
        # 列出可用预设
        available = sorted(p.stem for p in PRESETS_DIR.glob("*.yaml"))
        if available:
            print("", file=sys.stderr)
            print("可用预设:", file=sys.stderr)
            for a in available:
                print(f"  - {a}", file=sys.stderr)
        return []

    if pattern:
        if re.search(r"[/\s]", pattern) or ".." in pattern:
            print(f"❌ 错误: 无效的 match 模式 '{pattern}' — 包含禁止字符 (/、..、空格)", file=sys.stderr)
            return []
        matches = sorted(PRESETS_DIR.glob(f"{pattern}.yaml"))
        if not matches:
            print(f"❌ 错误: glob 模式 '{pattern}' 没有匹配到任何预设", file=sys.stderr)
            print("提示: 使用 --list 查看所有可用预设", file=sys.stderr)
        return matches

    # 无参数 → 列出所有
    return sorted(PRESETS_DIR.glob("*.yaml"))


def selected_presets(pattern: str, gate: bool) -> list[Path]:
    """Do not append gate-only upgrade flows to an ordinary install glob."""
    matches = find_presets(pattern=pattern)
    if gate:
        return matches
    selected = []
    for path in matches:
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
            config = data.get("joblens", {}) if isinstance(data, dict) else {}
            if not isinstance(config, dict) or config.get("mode", "install") != "upgrade":
                selected.append(path)
        except (OSError, yaml.YAMLError) as exc:
            raise ValueError("cannot select matched preset") from exc
    return selected


def list_presets():
    """列出所有可用预设文件路径。"""
    presets = find_presets()
    if not presets:
        print("⚠ 没有找到任何预设文件", file=sys.stderr)
        sys.exit(1)
    for p in presets:
        print(p)


def validate_preset(yaml_path: Path) -> bool:
    """
    YAML schema 校验 — 检查预设文件是否满足所有必填字段和格式要求。
    返回 True 表示通过校验。
    """
    if not yaml_path.is_file():
        print(f"ERROR: file not found: {yaml_path}", file=sys.stderr)
        return False

    try:
        with open(yaml_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
    except yaml.YAMLError as e:
        print(f"ERROR: failed to parse YAML file: {yaml_path}", file=sys.stderr)
        print(str(e), file=sys.stderr)
        return False

    if not isinstance(data, dict):
        print("ERROR: YAML 根节点必须是 mapping", file=sys.stderr)
        return False

    errors: list[str] = []

    # ── 1. name ──
    if "name" not in data:
        errors.append("name: missing required field")
    elif not isinstance(data["name"], str) or not data["name"].strip():
        errors.append("name: must be a non-empty string")
    elif not VALID_NAME_RE.match(data["name"]):
        errors.append(f"name: invalid name '{data['name']}' (allowed: ^[a-z][a-z0-9_-]*$)")

    # ── 2. topology ──
    if "topology" not in data:
        errors.append("topology: missing required field")
    elif not isinstance(data["topology"], dict):
        errors.append(f"topology: expected map, got {type(data['topology']).__name__}")
    else:
        topo = data["topology"]
        for required_key in ("controller", "worker"):
            if required_key not in topo:
                errors.append(f"topology: missing required key '{required_key}'")
            elif not isinstance(topo[required_key], dict):
                errors.append(f"topology.{required_key}: expected map, got {type(topo[required_key]).__name__}")
        for node_key in topo:
            if not re.match(r"^[a-z0-9_-]+$", node_key):
                errors.append(f"topology.{node_key}: invalid node key (allowed: [a-z0-9_-])")

    # ── 3. network.subnet ──
    if "network" not in data:
        errors.append("network: missing required field")
    elif not isinstance(data["network"], dict):
        errors.append(f"network: expected map, got {type(data['network']).__name__}")
    elif "subnet" not in data["network"]:
        errors.append("network.subnet: missing required field")
    else:
        subnet = data["network"]["subnet"]
        if not isinstance(subnet, str):
            errors.append(f"network.subnet: expected string, got {type(subnet).__name__}")
        else:
            cidr_pat = r"^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})/(\d{1,2})$"
            m = re.match(cidr_pat, subnet)
            if not m:
                errors.append(f"network.subnet: invalid CIDR format '{subnet}'")
            else:
                octets = [int(m.group(i)) for i in range(1, 5)]
                mask = int(m.group(5))
                for i, o in enumerate(octets, 1):
                    if o < 0 or o > 255:
                        errors.append(f"network.subnet: octet {i} out of range (0-255): {o}")
                        break
                else:
                    if mask < 0 or mask > 32:
                        errors.append(f"network.subnet: prefix length out of range (0-32): {mask}")

    # ── 4. schedulers ──
    if "schedulers" not in data:
        errors.append("schedulers: missing required field")
    elif not isinstance(data["schedulers"], dict):
        errors.append(f"schedulers: expected map, got {type(data['schedulers']).__name__}")
    else:
        sched = data["schedulers"]
        for sname in ("htcondor", "slurm"):
            if sname not in sched:
                errors.append(f"schedulers.{sname}: missing required field")
            elif not isinstance(sched[sname], dict):
                errors.append(f"schedulers.{sname}: expected map, got {type(sched[sname]).__name__}")
            elif "enabled" not in sched[sname]:
                errors.append(f"schedulers.{sname}.enabled: missing required field")
            elif not isinstance(sched[sname]["enabled"], bool):
                errors.append(
                    f"schedulers.{sname}.enabled: expected boolean, got {type(sched[sname]['enabled']).__name__}"
                    f" '{sched[sname]['enabled']}'"
                )
        slurm = sched.get("slurm")
        if isinstance(slurm, dict) and "oversubscribe" in slurm:
            if type(slurm["oversubscribe"]) is not int or slurm["oversubscribe"] != 2:
                errors.append("schedulers.slurm.oversubscribe: only integer 2 is supported")
            elif slurm.get("enabled") is not True:
                errors.append("schedulers.slurm.oversubscribe requires Slurm enabled")

    # ── 5. joblens ──
    if "joblens" not in data:
        errors.append("joblens: missing required field")
    elif not isinstance(data["joblens"], dict):
        errors.append(f"joblens: expected map, got {type(data['joblens']).__name__}")
    else:
        jl = data["joblens"]
        for cfg_key in ("core_config", "trigger_config"):
            if cfg_key not in jl:
                errors.append(f"joblens.{cfg_key}: missing required field")
            elif not isinstance(jl[cfg_key], str) or not jl[cfg_key].strip():
                errors.append(f"joblens.{cfg_key}: must be a non-empty string file path")
        try:
            validate_upgrade_config(jl)
        except ValueError as exc:
            errors.append(f"joblens: {exc}")

    # ── 6. tests.pytest_files ──
    if "tests" not in data:
        errors.append("tests: missing required field")
    elif not isinstance(data["tests"], dict):
        errors.append(f"tests: expected map, got {type(data['tests']).__name__}")
    elif "pytest_files" not in data["tests"]:
        errors.append("tests.pytest_files: missing required field")
    else:
        pf = data["tests"]["pytest_files"]
        if not isinstance(pf, list):
            errors.append(f"tests.pytest_files: expected list, got {type(pf).__name__}")
        elif len(pf) == 0:
            errors.append("tests.pytest_files: must be non-empty list")
        else:
            for i, item in enumerate(pf):
                if not isinstance(item, str):
                    errors.append(f"tests.pytest_files[{i}]: expected string, got {type(item).__name__}")

    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
        return False
    return True


# ══════════════════════════════════════════════════════════════════════════
# 环境准备 — 从 YAML 提取参数, 生成 preset_env.json
# ══════════════════════════════════════════════════════════════════════════

def extract_preset_env(preset_data: dict[str, Any]) -> dict[str, Any]:
    """从预设 YAML 解析后的数据中提取环境变量和运行时配置。"""
    preset_name = preset_data["name"]
    topo = preset_data["topology"]
    sched = preset_data["schedulers"]
    jl = preset_data["joblens"]
    tests = preset_data["tests"]

    # 构建节点列表 (按 key 排序以保证一致性)
    nodes = []
    node_names = []
    for node_key in sorted(topo.keys()):
        node = topo[node_key]
        nodes.append({
            "host": node.get("hostname", node_key),
            "ip": node["ip"],
            "cpus": node.get("cpus", 1),
        })
        node_names.append(node_key)

    # common.sh 用的 nodes-json (host + ip)
    nodes_json_common = json.dumps([{"host": n["host"], "ip": n["ip"]} for n in nodes])
    # slurm/controller.sh 用的 nodes-json (host + ip + cpus)
    # ⚠ 仅包含 worker/compute 节点 — controller 节点只运行 slurmctld，
    #    不应被列为 Slurm compute node，否则 sinfo 会显示 "unk*" 状态
    slurm_nodes = [n for n in nodes if n["host"] != "controller"]
    nodes_json_slurm = json.dumps(slurm_nodes)

    ctrl = topo["controller"]
    wrk = topo["worker"]
    ctrl_ip = ctrl["ip"]
    wrk_ip = wrk["ip"]
    trigger_url = f"http://{wrk_ip}:7592"

    # 构建环境变量导出表
    env_exports = {
        "PRESET_NAME": preset_name,
        "JOBLENS_NODES": ",".join(node_names),
        "CONTROLLER_IP": ctrl_ip,
        "WORKER_IP": wrk_ip,
        "TRIGGER_URL": trigger_url,
        "NODES_JSON_COMMON": nodes_json_common,
        "NODES_JSON_SLURM": nodes_json_slurm,
        "HTCONDOR_ENABLED": str(sched.get("htcondor", {}).get("enabled", False)).lower(),
        "CONDOR_REPO_URL": sched.get("htcondor", {}).get("repo_rpm_url", ""),
        "SLURM_ENABLED": str(sched.get("slurm", {}).get("enabled", False)).lower(),
        "SLURM_OVERSUBSCRIBE": str(sched["slurm"]["oversubscribe"]) if "oversubscribe" in sched["slurm"] else "",
        "UNIFIED_RPM_PATTERN": jl.get("rpm_path", ""),
        "CORE_CONFIG_PATH": str(SCRIPT_DIR / jl["core_config"]),
        "TRIGGER_CONFIG_PATH": str(SCRIPT_DIR / jl["trigger_config"]),
        "PYTEST_FILES": " ".join(tests.get("pytest_files", [])),
        "PYTEST_ARGS": tests.get("pytest_args", ""),
        "RUNTIME_DIR": str(RUNTIME_DIR),
    }

    # 添加每个节点的 Vagrantfile 环境变量
    for n in nodes:
        name_up = n["host"].upper()
        nd = topo[n["host"]]
        env_exports[f"{name_up}_BOX"] = nd["box"]
        env_exports[f"{name_up}_CPUS"] = str(nd["cpus"])
        env_exports[f"{name_up}_MEMORY"] = str(nd["memory"])
        env_exports[f"{name_up}_DISK"] = str(nd["disk"])
        env_exports[f"{name_up}_IP"] = n["ip"]

    return {
        "env_exports": env_exports,
        "preset_env_json": {
            "preset_name": preset_name,
            "controller": {"host": "controller", "ip": ctrl_ip},
            "worker": {"host": "worker", "ip": wrk_ip},
            "nodes": nodes,
            "trigger_url": trigger_url,
            "schedulers": sched,
        },
    }


def prepare_environment(preset_file: Path) -> dict[str, Any]:
    """Phase 2: 解析 YAML, 生成 preset_env.json, 导出环境变量。"""
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)

    with open(preset_file, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    extracted = extract_preset_env(data)

    # 写入 preset_env.json
    env_file = RUNTIME_DIR / "preset_env.json"
    with open(env_file, "w", encoding="utf-8") as f:
        json.dump(extracted["preset_env_json"], f, indent=2)

    # 设置环境变量到当前进程
    for key, val in extracted["env_exports"].items():
        os.environ[key] = val

    print(f"✓ preset_env.json → {env_file}")
    print(f"✓ 节点: {os.environ['JOBLENS_NODES']}")
    print(f"✓ 控制器 IP: {os.environ['CONTROLLER_IP']}")
    print(f"✓ Worker IP: {os.environ['WORKER_IP']}")
    print(f"✓ Trigger URL: {os.environ['TRIGGER_URL']}")

    return extracted


def generate_vagrantfile():
    """Phase 3: 从模板生成 Vagrantfile。"""
    if not VAGRANT_TEMPLATE.is_file():
        fatal(f"Vagrantfile 模板不存在: {VAGRANT_TEMPLATE}")

    # 模板使用 Ruby ENV.fetch 从环境变量读取, 直接复制即可
    subprocess.run(["cp", str(VAGRANT_TEMPLATE), str(VAGRANTFILE)], check=True)
    print(f"✓ Vagrantfile: {VAGRANTFILE}")


# ══════════════════════════════════════════════════════════════════════════
# Demo Job 预检
# ══════════════════════════════════════════════════════════════════════════

def _condor_status_name(status_code: str) -> str:
    return {
        "1": "IDLE",
        "2": "RUNNING",
        "3": "REMOVED",
        "4": "COMPLETED",
        "5": "HELD",
        "6": "TRANSFERRING_OUTPUT",
        "7": "SUSPENDED",
    }.get(status_code, f"UNKNOWN({status_code})")


def wait_condor_job_scheduled(cluster_id: str, timeout: int = 60, interval: int = 2) -> bool:
    scheduled_states = {"2", "4", "6"}
    failure_states = {"3", "5"}
    last_snapshot = ""
    attempt = 0
    deadline = time.time() + timeout

    while time.time() < deadline:
        attempt += 1
        stdout, stderr = _vagrant_capture(
            "controller",
            "set -o pipefail; "
            f"echo '=== condor_q {cluster_id} ==='; "
            f"condor_q {cluster_id} -af ClusterId ProcId JobStatus 2>&1 || true; "
            f"echo '=== condor_history {cluster_id} ==='; "
            f"condor_history {cluster_id} -af ClusterId ProcId JobStatus 2>&1 | head -5 || true",
            timeout=20,
        )
        snapshot = (stdout + stderr).strip()
        if snapshot:
            last_snapshot = snapshot

        for line in stdout.splitlines():
            parts = line.strip().split()
            if len(parts) < 3 or not parts[0].isdigit():
                continue
            status_code = parts[2]
            status_name = _condor_status_name(status_code)
            if status_code in scheduled_states:
                print(
                    f"    ✓ HTCondor 作业 {cluster_id} 已由调度器处理: {status_name}",
                    flush=True,
                )
                return True
            if status_code in failure_states:
                print(
                    f"    ✗ HTCondor 作业 {cluster_id} 进入失败状态: {status_name}",
                    flush=True,
                )
                return False

        if attempt % 3 == 1:
            print(
                f"    [HTCondor 轮询 #{attempt}] 尚未观察到运行/完成状态，继续等待...",
                flush=True,
            )
        time.sleep(interval)

    print(f"    ✗ HTCondor 作业 {cluster_id} 在 {timeout}s 内未进入运行/完成状态", flush=True)
    if last_snapshot:
        print(f"    最后一次 HTCondor 状态快照:\n{last_snapshot}", flush=True)
    return False


def wait_slurm_job_scheduled(job_id: str, timeout: int = 60, interval: int = 2) -> bool:
    scheduled_states = {"RUNNING", "COMPLETING", "COMPLETED"}
    failure_states = {"FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL", "PREEMPTED"}
    last_snapshot = ""
    attempt = 0
    deadline = time.time() + timeout

    while time.time() < deadline:
        attempt += 1
        stdout, stderr = _vagrant_capture(
            "controller",
            "set -o pipefail; "
            f"echo '=== squeue {job_id} ==='; "
            f"squeue -h -j {job_id} -o '%i %T %R' 2>&1 || true; "
            f"echo '=== scontrol show job {job_id} ==='; "
            f"scontrol show job {job_id} 2>&1 || true",
            timeout=20,
        )
        snapshot = (stdout + stderr).strip()
        if snapshot:
            last_snapshot = snapshot

        for line in stdout.splitlines():
            if line.startswith(job_id):
                parts = line.strip().split(maxsplit=2)
                if len(parts) >= 2:
                    state = parts[1].upper()
                    if state in scheduled_states:
                        print(
                            f"    ✓ Slurm 作业 {job_id} 已由调度器处理: {state}",
                            flush=True,
                        )
                        return True
                    if state in failure_states:
                        print(f"    ✗ Slurm 作业 {job_id} 进入失败状态: {state}", flush=True)
                        return False

        state_matches = re.findall(r"JobState=([A-Z_]+)", stdout)
        for state in state_matches:
            if state in scheduled_states:
                print(f"    ✓ Slurm 作业 {job_id} 已由调度器处理: {state}", flush=True)
                return True
            if state in failure_states:
                print(f"    ✗ Slurm 作业 {job_id} 进入失败状态: {state}", flush=True)
                return False

        if attempt % 3 == 1:
            print(
                f"    [Slurm 轮询 #{attempt}] 尚未观察到运行/完成状态，继续等待...",
                flush=True,
            )
        time.sleep(interval)

    print(f"    ✗ Slurm 作业 {job_id} 在 {timeout}s 内未进入运行/完成状态", flush=True)
    if last_snapshot:
        print(f"    最后一次 Slurm 状态快照:\n{last_snapshot}", flush=True)
    return False


def _diagnose_scheduler(htcondor_enabled: bool, slurm_enabled: bool) -> None:
    print("  === 调度器诊断 ===", flush=True)

    # Fast-fail: 快速检查 VM 是否仍在运行, 避免后续 vagrant ssh 命令逐个超时
    if not _vms_running():
        print("  ℹ VM 不在运行状态, 跳过调度器诊断", flush=True)
        return

    if htcondor_enabled:
        print("  --- HTCondor 守护进程状态 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "echo '=== systemctl is-active condor ==='; systemctl is-active condor 2>&1 || true; "
                 "echo '=== condor_q -all ==='; condor_q -all 2>&1 || true; "
                 "echo '=== condor_q -better ==='; condor_q -better-analyze 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=20,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (空输出)", flush=True)
        except Exception as e:
            print(f"  condor 状态查询失败: {e}", flush=True)

        print("  --- HTCondor 节点状态 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "condor_status -any 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (空输出)", flush=True)
        except Exception as e:
            print(f"  condor_status 失败: {e}", flush=True)

        print("  --- HTCondor 日志 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "sudo journalctl -u condor --no-pager --since '30 minutes ago' 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (空输出)", flush=True)
        except Exception as e:
            print(f"  condor journalctl 失败: {e}", flush=True)

    if slurm_enabled:
        print("  --- Slurm 分区/节点状态 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "echo '=== sinfo ==='; sinfo 2>&1 || true; "
                 "echo '=== scontrol show node ==='; scontrol show node 2>&1 | head -50 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (sinfo/scontrol 空输出)", flush=True)
        except Exception as e:
            print(f"  sinfo/scontrol 失败: {e}", flush=True)

        print("  --- Slurm 作业队列 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "squeue 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (squeue 空输出 — 无等待或运行中的作业)", flush=True)
        except Exception as e:
            print(f"  squeue 失败: {e}", flush=True)

        print("  --- slurmctld 日志 (controller) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "sudo journalctl -u slurmctld --no-pager --since '30 minutes ago' 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (空输出)", flush=True)
        except Exception as e:
            print(f"  slurmctld journalctl 失败: {e}", flush=True)

        print("  --- slurmd 日志 (worker) ---", flush=True)
        try:
            proc = subprocess.run(
                ["vagrant", "ssh", "worker", "-c",
                 "sudo journalctl -u slurmd --no-pager --since '30 minutes ago' 2>&1 || true"],
                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=15,
            )
            if proc.stdout.strip():
                print(proc.stdout, flush=True)
            else:
                print("  (空输出)", flush=True)
        except Exception as e:
            print(f"  slurmd journalctl 失败: {e}", flush=True)

    try:
        _diagnose_joblens()
    except Exception as e:
        print(f"  JobLens 诊断失败: {e}", flush=True)


def _vagrant_capture(node: str, command: str, timeout: int = 15) -> tuple[str, str]:
    """在 VM 节点上执行命令并返回 (stdout, stderr), 失败返回空字符串。"""
    try:
        proc = subprocess.run(
            ["vagrant", "ssh", node, "-c", command],
            cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=timeout,
        )
        return proc.stdout, proc.stderr
    except Exception:
        return "", ""


class PreflightCleanupUncertain(Exception):
    """A preflight-owned scheduler job could not be proven absent."""


class ReuseCleanupUncertain(SystemExit):
    """Do not continue a multi-preset run using a contaminated VM."""


class OwnedJobsCleanupUncertain(RuntimeError):
    """Pytest could not prove its scheduler jobs left the reused VMs."""


class _PreflightSubmissions(list[tuple[str, str]]):
    """Known IDs plus submits that have not returned an identifiable ID."""

    def __init__(self) -> None:
        super().__init__()
        self.pending: set[object] = set()


def run_demo_preflight() -> bool:
    """Always retire only the scheduler IDs submitted by this preflight."""
    owned = _PreflightSubmissions()
    cleanup_ok = True
    original: BaseException | None = None
    try:
        success = _run_demo_preflight(owned)
    except BaseException as exc:
        original = exc
    finally:
        for scheduler, job_id in owned:
            command = (f"condor_rm {job_id} >/dev/null 2>&1 || true; condor_q {job_id} -autoformat ClusterId"
                       if scheduler == "condor" else
                       f"scancel {job_id} >/dev/null 2>&1 || true; squeue -h -j {job_id}")
            try:
                deadline = time.monotonic() + 20
                while True:
                    result = subprocess.run(["vagrant", "ssh", "controller", "-c", command], cwd=SCRIPT_DIR,
                                            capture_output=True, text=True, timeout=10)
                    if result.returncode == 0 and not result.stdout.strip():
                        break
                    if time.monotonic() >= deadline:
                        break
                    time.sleep(1)
                if result.returncode or result.stdout.strip():
                    print(f"  ⚠ preflight cleanup unconfirmed for {scheduler} {job_id}", file=sys.stderr)
                    cleanup_ok = False
            except (OSError, subprocess.SubprocessError, UnicodeError):
                print(f"  ⚠ preflight cleanup failed for {scheduler} {job_id}", file=sys.stderr)
                cleanup_ok = False
    if not cleanup_ok or owned.pending:
        if isinstance(original, (KeyboardInterrupt, PresetCancelled)):
            raise original
        raise PreflightCleanupUncertain("preflight job cleanup unconfirmed") from original
    if original is not None:
        raise original
    return success


def _run_demo_preflight(owned: _PreflightSubmissions) -> bool:
    """
    Demo job 预检 — 向所有启用的调度器提交 demo job, 验证调度框架可正常调度任务。
    返回 True 表示全部通过, False 表示至少一个失败。
    """
    total_tests = 0
    passed = 0
    htcondor_enabled = os.environ.get("HTCONDOR_ENABLED", "false") == "true"
    slurm_enabled = os.environ.get("SLURM_ENABLED", "false") == "true"

    # ── HTCondor demo ──────────────────────────────────────────────────
    if htcondor_enabled:
        total_tests += 1
        t_start = time.time()
        print(f"  → [{time.strftime('%H:%M:%S')}] 提交 HTCondor demo job...", flush=True)

        # 提交前 HTCondor 状态快照
        stdout, _ = _vagrant_capture("controller", "condor_status -schedd 2>&1 || true")
        if stdout.strip():
            print(f"    [提交前] condor_status -schedd:\n{stdout}", flush=True)

        try:
            submission = object()
            owned.pending.add(submission)
            result = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "condor_submit /vagrant/test_jobs/helloworld.condor"],
                cwd=SCRIPT_DIR, check=True, capture_output=True, text=True,
            )
            cluster_id = ""
            # 输出 condor_submit 结果
            for line in result.stdout.splitlines():
                if line.strip():
                    print(f"    {line.strip()}", flush=True)
                match = re.search(r"submitted to cluster\s+([1-9]\d*)\.?\s*$", line, re.IGNORECASE)
                if match:
                    cluster_id = match.group(1)
                    owned.append(("condor", cluster_id))
                    owned.pending.discard(submission)

            if not cluster_id:
                elapsed = time.time() - t_start
                print(
                    f"  FAILED: htcondor demo job submit output missing ClusterId [{elapsed:.1f}s]",
                    flush=True,
                )
                print(f"    stdout: {result.stdout if result.stdout else '(空)'}", flush=True)
                print(f"    stderr: {result.stderr if result.stderr else '(空)'}", flush=True)
            else:
                # 立即检查队列
                try:
                    qresult = subprocess.run(
                        ["vagrant", "ssh", "controller", "-c",
                         f"echo '=== condor_q {cluster_id} ==='; condor_q {cluster_id} 2>&1 || true; "
                         "echo '=== condor_q -better ==='; condor_q -better-analyze 2>&1 || true"],
                        cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=10,
                    )
                    if qresult.stdout.strip():
                        print(f"    [提交后] HTCondor 队列:\n{qresult.stdout}", flush=True)
                    else:
                        print("    [提交后] condor_q 输出为空 (作业可能已完成或提交失败)", flush=True)
                except Exception:
                    pass

                print(f"    → 等待 HTCondor 调度作业 {cluster_id} (最多 60s)...", flush=True)
                scheduled = wait_condor_job_scheduled(cluster_id, timeout=60)
                elapsed = time.time() - t_start
                if scheduled:
                    print(f"  PASSED: htcondor demo job scheduled ({cluster_id}) [{elapsed:.1f}s]", flush=True)
                    passed += 1
                else:
                    print(f"  FAILED: htcondor demo job not scheduled (timeout 60s, elapsed {elapsed:.1f}s)",
                          flush=True)
                    stdout, _ = _vagrant_capture("controller",
                        "echo '=== systemctl condor ==='; systemctl is-active condor 2>&1 || true; "
                        "echo '=== condor_status -any ==='; condor_status -any 2>&1 || true")
                    if stdout.strip():
                        print(f"    [诊断] HTCondor 状态:\n{stdout}", flush=True)
        except subprocess.CalledProcessError as e:
            elapsed = time.time() - t_start
            print(f"  FAILED: htcondor demo job submit failed [{elapsed:.1f}s]", flush=True)
            print(f"    stdout: {e.stdout if e.stdout else '(空)'}", flush=True)
            print(f"    stderr: {e.stderr if e.stderr else '(空)'}", flush=True)

    # ── Slurm demo ─────────────────────────────────────────────────────
    if slurm_enabled:
        total_tests += 1
        t_start = time.time()
        print(f"  → [{time.strftime('%H:%M:%S')}] 提交 Slurm demo job...", flush=True)

        # 提交前 Slurm 状态快照
        stdout, _ = _vagrant_capture("controller",
            "echo '=== sinfo ==='; sinfo 2>&1 || true; "
            "echo '=== scontrol show node ==='; scontrol show node 2>&1 | head -30 || true")
        if stdout.strip():
            print(f"    [提交前] Slurm 状态:\n{stdout}", flush=True)

        # 检查关键服务状态
        stdout, _ = _vagrant_capture("worker",
            "echo '=== slurmd status ==='; systemctl is-active slurmd 2>&1 || true; "
            "echo '=== munge status ==='; systemctl is-active munge 2>&1 || true")
        if stdout.strip():
            print(f"    [提交前] Worker 服务状态:\n{stdout}", flush=True)

        try:
            submission = object()
            owned.pending.add(submission)
            result = subprocess.run(
                ["vagrant", "ssh", "controller", "-c",
                 "sbatch /vagrant/test_jobs/helloworld.sbatch"],
                cwd=SCRIPT_DIR, check=True, capture_output=True, text=True,
            )
            sbatch_job_id = ""
            for line in result.stdout.splitlines():
                if line.strip():
                    print(f"    {line.strip()}", flush=True)
                match = re.fullmatch(r"\s*Submitted batch job\s+([1-9]\d*)\s*", line)
                if match:
                    sbatch_job_id = match.group(1)
                    owned.append(("slurm", sbatch_job_id))
                    owned.pending.discard(submission)

            # 立即检查队列和作业状态
            if sbatch_job_id:
                try:
                    qresult = subprocess.run(
                        ["vagrant", "ssh", "controller", "-c",
                         f"echo '=== squeue ==='; squeue 2>&1 || true; "
                         f"echo '=== scontrol show job {sbatch_job_id} ==='; "
                         f"scontrol show job {sbatch_job_id} 2>&1 || true"],
                        cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=10,
                    )
                    if qresult.stdout.strip():
                        print(f"    [提交后] Job {sbatch_job_id} 状态:\n{qresult.stdout}", flush=True)
                    else:
                        print(f"    [提交后] Job {sbatch_job_id}: scontrol 无输出 (作业可能已完成)", flush=True)
                except Exception:
                    pass
            else:
                # sbatch 成功但没有解析到 JobID — 输出完整 sinfo/squeue
                try:
                    qresult = subprocess.run(
                        ["vagrant", "ssh", "controller", "-c",
                         "echo '=== sinfo ==='; sinfo 2>&1 || true; "
                         "echo '=== squeue ==='; squeue 2>&1 || true"],
                        cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=10,
                    )
                    if qresult.stdout.strip():
                        print(f"    [提交后] Slurm 状态 (无法解析 JobID):\n{qresult.stdout}", flush=True)
                except Exception:
                    pass

            print(f"    → 等待 Slurm 调度作业 {sbatch_job_id} (最多 60s)...", flush=True)
            scheduled = bool(sbatch_job_id) and wait_slurm_job_scheduled(sbatch_job_id, timeout=60)
            elapsed = time.time() - t_start
            if scheduled:
                print(f"  PASSED: slurm demo job scheduled ({sbatch_job_id}) [{elapsed:.1f}s]", flush=True)
                passed += 1
            else:
                print(f"  FAILED: slurm demo job not scheduled (timeout 60s, elapsed {elapsed:.1f}s)",
                      flush=True)
                stdout, _ = _vagrant_capture("controller",
                    "echo '=== slurmctld 日志 ==='; "
                    "sudo journalctl -u slurmctld --no-pager --since '30 minutes ago' 2>&1 || true")
                if stdout.strip():
                    print(f"    [诊断] slurmctld 日志:\n{stdout}", flush=True)
                stdout, _ = _vagrant_capture("worker",
                    "echo '=== slurmd 日志 ==='; "
                    "sudo journalctl -u slurmd --no-pager --since '30 minutes ago' 2>&1 || true")
                if stdout.strip():
                    print(f"    [诊断] slurmd 日志:\n{stdout}", flush=True)
        except subprocess.CalledProcessError as e:
            elapsed = time.time() - t_start
            print(f"  FAILED: slurm demo job submit failed [{elapsed:.1f}s]", flush=True)
            print(f"    stdout: {e.stdout if e.stdout else '(空)'}", flush=True)
            print(f"    stderr: {e.stderr if e.stderr else '(空)'}", flush=True)
            # sbatch 失败时也输出 Slurm 状态
            stdout, _ = _vagrant_capture("controller",
                "echo '=== sinfo ==='; sinfo 2>&1 || true; "
                "echo '=== slurmctld status ==='; systemctl status slurmctld --no-pager -l 2>&1 || true")
            if stdout.strip():
                print(f"    [诊断] Slurm 控制器状态:\n{stdout}", flush=True)

    # ── 汇总 ──────────────────────────────────────────────────────────
    if total_tests == 0:
        print("  ℹ 无启用的调度器, 跳过 demo 预检", flush=True)
        return True
    if passed == total_tests:
        print("  PASSED: all scheduler demo jobs scheduled", flush=True)
        return True
    else:
        print(f"  SUMMARY: {passed}/{total_tests} demo jobs passed", flush=True)
        # 任一失败则输出完整诊断 (fast-fail: 诊断失败不影响主流程)
        try:
            captured = io.StringIO()
            with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
                _diagnose_scheduler(htcondor_enabled, slurm_enabled)
            print(_redacted(captured.getvalue(), dict(os.environ)), end="", flush=True)
        except Exception as e:
            print(f"  ⚠ 调度器诊断异常: {type(e).__name__}", flush=True)
        return False


# ══════════════════════════════════════════════════════════════════════════
# RPM 文件解析
# ══════════════════════════════════════════════════════════════════════════

def validate_upgrade_config(config: dict[str, Any]) -> str:
    """Reject mutable, unapproved or malformed historical inputs."""
    mode = config.get("mode", "install")
    if mode not in ("install", "upgrade"):
        raise ValueError("mode must be install or upgrade")
    fields = ("baseline_tag", "baseline_rpm", "baseline_sha256")
    if mode == "install":
        if any(field in config for field in fields):
            raise ValueError("baseline fields require upgrade mode")
        return mode
    tag = config.get("baseline_tag")
    match = re.fullmatch(r"ver-([0-9]+\.[0-9]+\.[0-9]+)", tag) if isinstance(tag, str) else None
    if not match:
        raise ValueError("baseline tag must be ver-X.Y.Z")
    name = f"joblens-{match.group(1)}-el9.x86_64.rpm"
    digest = config.get("baseline_sha256")
    if config.get("baseline_rpm") != name or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("baseline asset must match tag and use a 64-digit lowercase SHA256")
    return mode


def prepare_baseline(config: dict[str, Any]) -> Path:
    """Verify the local fixed asset, downloading only when no cached file exists."""
    if validate_upgrade_config(config) != "upgrade":
        raise ValueError("not an upgrade preset")
    name, expected = config["baseline_rpm"], config["baseline_sha256"]
    directory = SCRIPT_DIR / "rpms" / "baseline"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    if target.is_symlink():
        raise ValueError("baseline RPM cannot be a symlink")
    if not target.exists():
        url = ("https://github.com/joblens-org/JobLens/releases/download/"
               f"{config['baseline_tag']}/{name}")
        fd, temp_name = tempfile.mkstemp(prefix=".baseline-", dir=directory)
        temporary = Path(temp_name)
        try:
            with os.fdopen(fd, "wb") as output, urllib.request.urlopen(url, timeout=120) as response:
                shutil.copyfileobj(response, output)
            if _file_sha256(temporary) != expected:
                raise ValueError("downloaded baseline RPM SHA256 mismatch")
            try:
                os.link(temporary, target)
            except FileExistsError:
                pass  # A concurrent writer must still pass the same verification below.
        finally:
            temporary.unlink(missing_ok=True)
    if target.is_symlink() or not target.is_file() or _file_sha256(target) != expected:
        raise ValueError("baseline RPM SHA256 mismatch")
    return target


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_rpm_glob(pattern: str) -> Path:
    """解析 RPM glob pattern → 第一个匹配的绝对路径。"""
    matches = sorted(SCRIPT_DIR.glob(pattern))
    if not matches:
        fatal(f"未找到 RPM 匹配: {SCRIPT_DIR}/{pattern}")
    return matches[0].resolve()


def gate_candidate_rpm(pattern: str, expected_sha256: str) -> Path:
    """Accept exactly one direct candidate and verify its bytes before any VM work."""
    rpm_dir = SCRIPT_DIR / "rpms"
    candidates = sorted(rpm_dir.glob("joblens-[0-9]*.rpm"))
    selected = list(SCRIPT_DIR.glob(pattern))
    if (len(candidates) != 1 or len(selected) != 1 or selected[0] != candidates[0] or
            candidates[0].is_symlink() or not candidates[0].is_file()):
        raise ValueError("gate requires exactly one candidate RPM directly in rpms/")
    if _file_sha256(candidates[0]) != expected_sha256:
        raise ValueError("candidate RPM SHA256 mismatch")
    return candidates[0].resolve()


def guest_installed_identity(rpm_name: str) -> tuple[str, str]:
    """Independently compare guest-installed RPM identity with the synchronized RPM."""
    package = shlex.quote(f"/vagrant/rpms/{rpm_name}")
    fmt = shlex.quote("%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}\\n")
    command = f"rpm -qp --qf {fmt} {package} && rpm -q --qf {fmt} joblens && uname -r"
    result = subprocess.run(["vagrant", "ssh", "worker", "-c", command], cwd=SCRIPT_DIR,
                            capture_output=True, text=True, timeout=20, check=False)
    lines = result.stdout.splitlines()
    if (result.returncode or len(lines) != 3 or lines[0] != lines[1] or
            not re.fullmatch(r"joblens-[A-Za-z0-9_.:+~-]+", lines[1]) or
            not re.fullmatch(r"[A-Za-z0-9_.+~-]+", lines[2])):
        raise ValueError("cannot verify guest RPM NEVRA and kernel")
    return lines[1], lines[2]


def guest_upgrade_identity(rpm_name: str) -> tuple[str, str]:
    """Verify candidate on controller and report the actual upgrade worker kernel."""
    package = shlex.quote(f"/vagrant/rpms/{rpm_name}")
    fmt = shlex.quote("%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}\\n")
    result = subprocess.run(["vagrant", "ssh", "controller", "-c",
                             f"rpm -qp --qf {fmt} {package} && rpm -q --qf {fmt} joblens && uname -r"],
                            cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=20, check=False)
    lines = result.stdout.splitlines()
    if (result.returncode or len(lines) != 3 or lines[0] != lines[1] or
            not re.fullmatch(r"joblens-[A-Za-z0-9_.:+~-]+", lines[1]) or
            not re.fullmatch(r"[A-Za-z0-9_.+~-]+", lines[2])):
        raise ValueError("cannot verify independent candidate RPM NEVRA and kernel")
    worker = subprocess.run(["vagrant", "ssh", "worker", "-c", "uname -r"],
                            cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=20, check=False)
    worker_lines = worker.stdout.splitlines()
    if (worker.returncode or len(worker_lines) != 1 or
            not re.fullmatch(r"[A-Za-z0-9_.+~-]+", worker_lines[0])):
        raise ValueError("cannot verify upgrade worker kernel")
    return lines[1], worker_lines[0]


def verify_upgrade_candidate(rpm: Path) -> None:
    """Run the existing package check and compare the complete BPF object set."""
    root = SCRIPT_DIR.parents[1]
    subprocess.run(["bash", str(root / "scripts/verify-unified-rpm.sh"), str(rpm)], check=True)
    # CMake NAME_WE removes the longest extension starting at the first dot.
    expected = [p.name.split(".", 1)[0] + ".bpf.o" for p in (root / "src/ebpf").glob("*.bpf.c")]
    listing = subprocess.run(["rpm", "-qpl", str(rpm)], capture_output=True, text=True, check=True)
    actual = [Path(line).name for line in listing.stdout.splitlines() if "/bpf_obj/" in line and line.endswith(".bpf.o")]
    if (not expected or len(set(expected)) != len(expected) or len(set(actual)) != len(actual) or
            set(actual) != set(expected)):
        raise ValueError("candidate BPF object set does not match source")


def provision_upgrade_guests(state: dict[str, Any], rpm: Path) -> None:
    """Only validate the guest's synchronized candidates; the test owns installs."""
    script = "/vagrant/upgrade_guest.py"
    baseline = state["baseline_config"]
    commands = [
        ("controller", "verify-package", f"/vagrant/rpms/{rpm.name}", state["rpm_sha256"]),
        ("worker", "verify-package", f"/vagrant/rpms/baseline/{baseline['baseline_rpm']}", baseline["baseline_sha256"]),
        ("worker", "verify-package", f"/vagrant/rpms/{rpm.name}", state["rpm_sha256"]),
    ]
    for node, action, package, digest in commands:
        result = subprocess.run(["vagrant", "ssh", node, "-c", "sudo python3 " +
                                 " ".join(map(shlex.quote, (script, action, package, digest)))],
                                cwd=SCRIPT_DIR, capture_output=True, text=True, timeout=900)
        if result.returncode:
            raise subprocess.CalledProcessError(result.returncode, f"{node} {action}")
        print(f"  {node} {action}: complete", flush=True)
    state["redaction_env"] = dict(os.environ)


def refresh_upgrade_redaction(environment: dict[str, str]) -> dict[str, str]:
    """Acquire only this run's guest tokens before publishing any guest output."""
    child = environment.copy()
    for node in ("controller", "worker"):
        # Emit every assignment value, not only valid-looking lines: otherwise
        # one valid line can hide an additional malformed token assignment.
        command = ("set +x; if sudo test -f /etc/JobLens/secrets.env; then "
                   "sudo sed -n 's/^JOBLENS_TRIGGER_TOKEN=//p' /etc/JobLens/secrets.env; fi")
        result = subprocess.run(["vagrant", "ssh", node, "-c", command], cwd=SCRIPT_DIR,
                                capture_output=True, text=True, timeout=15, check=False)
        match = re.fullmatch(r"([0-9a-fA-F]{48}|[0-9a-fA-F]{64})(?:\n)?", result.stdout)
        if result.returncode or match is None:
            raise ValueError("cannot safely acquire guest credential for redaction")
        child[f"JOBLENS_GUEST_SECRET_{node.upper()}"] = match.group(1)
    return child


def pytest_child_environment() -> dict[str, str]:
    """Read the guest RPM token without putting it in argv, files, or logs."""
    command = ("set +x; sudo sed -n "
               "'s/^JOBLENS_TRIGGER_TOKEN=\\([[:xdigit:]]\\{48\\}\\|[[:xdigit:]]\\{64\\}\\)$/\\1/p' "
               "/etc/JobLens/secrets.env")
    result = subprocess.run(["vagrant", "ssh", "worker", "-c", command], cwd=SCRIPT_DIR,
                            capture_output=True, text=True, timeout=15, check=False)
    token = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"(?:[0-9a-fA-F]{48}|[0-9a-fA-F]{64})", token):
        raise ValueError("cannot obtain a unique valid guest Trigger token")
    child = os.environ.copy()
    child["JOBLENS_TRIGGER_TOKEN"] = token
    return child


# ══════════════════════════════════════════════════════════════════════════
# 主编排函数
# ══════════════════════════════════════════════════════════════════════════

def _provision_slurm_pair(controller_ip: str, nodes_json_slurm: str) -> None:
    """Provision controller and worker with the same generated Slurm configuration."""
    oversubscribe = os.environ.get("SLURM_OVERSUBSCRIBE", "")
    if oversubscribe not in ("", "2"):
        raise ValueError("invalid SLURM_OVERSUBSCRIBE")
    extra = " --oversubscribe=2" if oversubscribe == "2" else ""
    print("  → controller (slurm controller)")
    _redacted_ssh("controller",
                  f"sudo bash /vagrant/provisioning/slurm/controller.sh"
                  f" --rpm-dir=/vagrant/rpms --hostname=controller"
                  f" --controller-ip={controller_ip}"
                  f" --nodes-json='{nodes_json_slurm}'{extra}")

    print("  → 传输 munge.key & slurm.conf")
    slurm_runtime = RUNTIME_DIR / "slurm"
    slurm_runtime.mkdir(parents=True, exist_ok=True)
    munge_key = vagrant_cat("controller", "/etc/munge/munge.key")
    (slurm_runtime / "munge.key").write_bytes(munge_key)
    slurm_conf = vagrant_cat("controller", "/etc/slurm/slurm.conf")
    if oversubscribe == "2":
        lines = slurm_conf.decode("utf-8").splitlines()
        if not any(re.search(r"(?:^|\s)PartitionName=debug(?:\s|$)", line) and
                   re.search(r"(?:^|\s)OverSubscribe=YES:2(?:\s|$)", line) for line in lines):
            raise ValueError("Slurm controller configuration missing debug OverSubscribe=YES:2")
    (slurm_runtime / "slurm.conf").write_bytes(slurm_conf)
    _redacted_ssh("worker", "sudo mkdir -p /var/tmp/slurm_runtime")
    vagrant_write("worker", "/var/tmp/slurm_runtime/munge.key", munge_key)
    vagrant_write("worker", "/var/tmp/slurm_runtime/slurm.conf", slurm_conf)
    print("  → worker (slurm worker)")
    _redacted_ssh("worker",
                  "sudo bash /vagrant/provisioning/slurm/worker.sh"
                  " --rpm-dir=/vagrant/rpms --hostname=worker"
                  " --controller-host=controller"
                  " --runtime-dir=/var/tmp/slurm_runtime")


def _run_preset_body(preset_name: str, skip_vagrant_up: bool,
                     state: dict[str, Any], report_path: Path | None):
    """
    完整编排工作流: 加载预设 → 环境准备 → Vagrantfile → VM 启动 →
    provisioning → demo 预检 → 测试 → 清理。
    """
    dry_run = os.environ.get("DRY_RUN", "0") == "1"
    log_root = RUNTIME_DIR / "joblens-output-logs"
    if not state["gate"] and report_path is not None:
        state["logs_before"] = _log_snapshot(log_root)
    phase = 1
    phase_start = time.time()

    def _tick(label: str) -> float:
        """打印阶段耗时并返回当前时间戳。"""
        elapsed = time.time() - phase_start
        print(f"  [{label} 耗时 {elapsed:.1f}s]")
        return time.time()

    # ═══ Phase 1: 预设加载 & 校验 ═══════════════════════════════════
    print(f"=== Phase {phase}/9: 预设加载 ===")
    phase += 1

    presets = find_presets(name=preset_name)
    if not presets:
        fatal(f"预设加载失败 — 未找到预设 '{preset_name}'")
    preset_file = presets[0]

    validation_output = io.StringIO()
    with contextlib.redirect_stdout(validation_output), contextlib.redirect_stderr(validation_output):
        valid = validate_preset(preset_file)
    print(_redacted(validation_output.getvalue(), dict(os.environ)), end="")
    if not valid:
        fatal(f"预设 schema 校验失败 — {preset_file}")
    print(f"✓ 预设: {preset_file}")
    _tick("Phase 1 预设加载")

    # ═══ Phase 2: 环境准备 ══════════════════════════════════════════
    state["stage"] = "setup"
    print(f"=== Phase {phase}/9: 环境准备 ===")
    phase += 1
    prepare_environment(preset_file)
    _tick("Phase 2 环境准备")

    # ═══ Phase 3: Vagrantfile 生成 ═════════════════════════════════
    print(f"=== Phase {phase}/9: Vagrantfile 生成 ===")
    phase += 1
    generate_vagrantfile()
    _tick("Phase 3 Vagrantfile 生成")

    # ── DRY-RUN 提前退出 ──
    if dry_run:
        if os.environ.get("CI") or os.environ.get("GITHUB_ACTIONS"):
            fatal("DRY_RUN cannot satisfy hosted execution")
        print("\n=== DRY-RUN 模式: 跳过所有 VM 操作 ===")
        print("已生成文件:")
        print(f"  - {RUNTIME_DIR / 'preset_env.json'}")
        print(f"  - {VAGRANTFILE}")
        print("\n导出的环境变量:")
        for key in sorted(os.environ):
            if key.startswith(("JOBLENS_", "CONTROLLER_", "WORKER_", "NODES_",
                                "HTCONDOR", "SLURM", "CONDOR", "TRIGGER",
                                "CORE_", "PYTEST", "PRESET_", "RUNTIME")):
                print(f"  {key}={_redacted(os.environ[key], dict(os.environ))}")
        return

    # ═══ Phase 4: VM 启动 ══════════════════════════════════════════
    if state.get("private_state") is not None:
        _save_cleanup_topology(state["private_state"])
    state["stage"] = "vm_start"
    state["vm_possible"] = True
    print(f"=== Phase {phase}/9: VM 启动 ===")
    phase += 1
    if skip_vagrant_up:
        print("--skip-vagrant-up: VM 已由外部启动, 跳过 vagrant up")
    else:
        print("--- 环境诊断 ---")
        for command in (["vagrant", "--version"], ["vagrant", "plugin", "list"],
                        ["systemctl", "is-active", "libvirtd"], ["vagrant", "status"]):
            try:
                _run_status_command(command)
            except (OSError, subprocess.TimeoutExpired) as exc:
                print(f"  {command[0]}: {type(exc).__name__}")
        print("---")

        code = _run_bounded_group(["vagrant", "up", "--provider=libvirt"], cwd=SCRIPT_DIR,
                                  env=dict(os.environ), stdout=subprocess.DEVNULL,
                                  timeout=VAGRANT_UP_TIMEOUT)
        print(f"  vagrant up exit={code}", flush=True)
        if code:
            raise subprocess.CalledProcessError(code, "vagrant up")
        print("✓ VM 启动完成")
        _tick("Phase 4 VM 启动")

    # ═══ Phase 5: Provisioning 编排 ═══════════════════════════════
    state["stage"] = "provisioning"
    print(f"=== Phase {phase}/9: Provisioning 编排 ===")
    phase += 1

    nodes_json_common = os.environ["NODES_JSON_COMMON"]
    nodes_json_slurm = os.environ["NODES_JSON_SLURM"]
    controller_ip = os.environ["CONTROLLER_IP"]
    worker_ip = os.environ["WORKER_IP"]
    condor_repo = os.environ["CONDOR_REPO_URL"]
    htcondor_enabled = os.environ["HTCONDOR_ENABLED"] == "true"
    slurm_enabled = os.environ["SLURM_ENABLED"] == "true"

    # ── 5a: 通用初始化 (所有节点) ──
    print("--- 5a: common.sh (所有节点) ---")
    for node in os.environ["JOBLENS_NODES"].split(","):
        role = "controller" if node == "controller" else "worker"
        print(f"  → {node} (role={role})")
        try:
            _redacted_ssh(node, f"sudo bash /vagrant/provisioning/common.sh"
                             f" --hostname={node} --role={role}"
                             f" --nodes-json='{nodes_json_common}'")
        except subprocess.CalledProcessError:
            fatal(f"common.sh 失败 — 节点 {node}")
    print("✓ common.sh 完成")
    _tick("Phase 5a common 初始化")

    # ── 5b: HTCondor (若启用) ──
    if htcondor_enabled:
        print("--- 5b: HTCondor 部署 ---")
        try:
            print("  → controller (condor controller)")
            _redacted_ssh("controller",
                        f"sudo bash /vagrant/provisioning/condor/controller.sh"
                        f" --repo-url={condor_repo} --hostname=controller"
                        f" --controller-ip={controller_ip}")
            print("  → worker (condor worker)")
            _redacted_ssh("worker",
                        f"sudo bash /vagrant/provisioning/condor/worker.sh"
                        f" --repo-url={condor_repo} --hostname=worker"
                        f" --controller-host=controller --controller-ip={controller_ip}"
                        f" --worker-ip={worker_ip}")
        except subprocess.CalledProcessError:
            fatal("condor 部署失败")
        print("✓ HTCondor 部署完成")
    else:
        print("--- 5b: HTCondor — 跳过 (未启用) ---")
    _tick("Phase 5b HTCondor")

    # ── 5c: Slurm (若启用) ──
    if slurm_enabled:
        print("--- 5c: Slurm 部署 ---")
        try:
            _provision_slurm_pair(controller_ip, nodes_json_slurm)
        except subprocess.CalledProcessError:
            fatal("slurm 部署失败")
        print("✓ Slurm 部署完成")
    else:
        print("--- 5c: Slurm — 跳过 (未启用) ---")
    _tick("Phase 5c Slurm")

    # ── 5d: RPM 文件挂载 ──
    print("--- 5d: RPM 文件挂载 ---")
    rpms_dir = SCRIPT_DIR / "rpms"
    rpms_dir.mkdir(exist_ok=True)

    unified_rpm = (gate_candidate_rpm(os.environ["UNIFIED_RPM_PATTERN"], state["rpm_sha256"])
                   if state["gate"] else resolve_rpm_glob(os.environ["UNIFIED_RPM_PATTERN"]))

    if unified_rpm.parent.resolve() != rpms_dir.resolve():
        subprocess.run(["cp", str(unified_rpm), str(rpms_dir / unified_rpm.name)], check=True)
    else:
        print("  统一 RPM 已在 rpms/ 目录, 跳过复制")
    print(f"✓ RPM 文件就绪: rpms/{unified_rpm.name}")

    # ── 5e: JobLens 配置注入 ──
    print("--- 5e: JobLens 配置注入 ---")
    core_cfg = Path(os.environ["CORE_CONFIG_PATH"])
    trigger_cfg = Path(os.environ["TRIGGER_CONFIG_PATH"])
    if not core_cfg.is_file():
        fatal(f"Core 配置文件不存在 — {core_cfg}")
    if not trigger_cfg.is_file():
        fatal(f"Trigger 配置文件不存在 — {trigger_cfg}")
    if state.get("mode") != "upgrade":
        subprocess.run(["cp", str(core_cfg), str(RUNTIME_DIR / "joblens_core.yaml")], check=True)
        subprocess.run(["cp", str(trigger_cfg), str(RUNTIME_DIR / "joblens_trigger.yaml")], check=True)
        print("✓ 配置文件就绪: .runtime/joblens_core.yaml, .runtime/joblens_trigger.yaml")

    # Phase 5e 在 vagrant up (Phase 4) 之后才创建配置文件,
    # vagrant-libvirt 默认使用 rsync synced_folder, 仅在 vagrant up 时同步一次。
    # 因此必须手动 rsync 将新文件推送到 VM, 否则 Phase 5f deploy.sh 会报文件不存在。
    try:
        subprocess.run(["vagrant", "rsync"], cwd=SCRIPT_DIR, check=True)
    except subprocess.CalledProcessError:
        fatal("vagrant rsync 失败 — 配置文件无法同步到 VM")
    print("  ✓ 配置文件已同步到 VM")

    # ── 5f: JobLens 部署 ──
    print("--- 5f: JobLens 部署 ---")
    if state.get("mode") == "upgrade":
        state["redaction_env"] = dict(os.environ)
        provision_upgrade_guests(state, unified_rpm)
    else:
        try:
            gate_args = f" --expected-sha256={state['rpm_sha256']}" if state["gate"] else ""
            _deploy_with_guest_redaction(
                         f"sudo bash /vagrant/provisioning/joblens/deploy.sh"
                         f" --rpm-path=/vagrant/rpms/{unified_rpm.name}"
                         f" --core-config=/vagrant/.runtime/joblens_core.yaml"
                         f" --trigger-config=/vagrant/.runtime/joblens_trigger.yaml{gate_args}", state)
        except subprocess.CalledProcessError:
            fatal("joblens/deploy.sh 失败")
    print("✓ JobLens 部署完成")
    if state["gate"]:
        if state.get("mode") != "upgrade":
            state["installed_nevra"], state["worker_kernel"] = guest_installed_identity(unified_rpm.name)
            print(f"  guest RPM: {state['installed_nevra']}; kernel: {state['worker_kernel']}", flush=True)
    _validate_guest_publication_paths(report_path, state, state["redaction_env"])
    _tick("Phase 5 Provisioning 编排")

    # ═══ Phase 6: Demo job 预检 ═══════════════════════════════════
    state["stage"] = "preflight"
    print(f"=== Phase {phase}/9: Demo job 预检 ===")
    phase += 1
    # Fast-fail: demo 预检异常不阻塞后续流程 (Phase 7 跳过测试, Phase 8 仍需清理 VM)
    preflight_output = io.StringIO()
    try:
        with contextlib.redirect_stdout(preflight_output), contextlib.redirect_stderr(preflight_output):
            demo_failed = not run_demo_preflight()
    except PreflightCleanupUncertain:
        state["cleanup_failed"] = True
        state["reason"] = "preflight job cleanup unconfirmed"
        raise
    except Exception as e:
        print(f"⚠ demo 预检异常: {type(e).__name__}", file=sys.stderr)
        demo_failed = True
    finally:
        print(_redacted(preflight_output.getvalue(), state["redaction_env"]), end="", flush=True)
    if not demo_failed:
        print("✓ demo 预检完成")
    else:
        print("⚠ demo 预检失败，将在清理后退出", file=sys.stderr)
    _tick("Phase 6 Demo 预检")
    if demo_failed:
        state["reason"] = "scheduler preflight failed"

    # ═══ Phase 7: 运行测试 ════════════════════════════════════════
    if not demo_failed:
        state["stage"] = "pytest"
    print(f"=== Phase {phase}/9: 运行测试 ===")
    phase += 1
    test_failed = demo_failed
    if not demo_failed:
        state["step"] = "ssh_config"

    if demo_failed:
        print("⚠ demo 预检失败，跳过 pytest", file=sys.stderr)
    elif state["gate"]:
        _run_gate_pytest(state, report_path)
    elif not os.environ.get("PYTEST_FILES", "").strip():
        print("⚠ 警告: 预设中未定义 pytest_files, 跳过测试", file=sys.stderr)
        test_failed = True
    else:
        pytest_files = os.environ["PYTEST_FILES"]
        pytest_args = os.environ["PYTEST_ARGS"]

        hosted = bool(os.environ.get("CI") or os.environ.get("GITHUB_ACTIONS"))
        if hosted and report_path is None:
            fatal("hosted execution requires --report-dir")
        try:
            with tempfile.TemporaryDirectory(prefix="joblens-ssh-") as run_dir:
                child_env = state["redaction_env"].copy()
                _validate_guest_publication_paths(report_path, state, child_env)
                child_env["JOBLENS_TEST_RUNNER_MANAGED"] = "1"
                cleanup_marker = Path(run_dir) / "owned-jobs-clean"
                child_env["JOBLENS_TEST_CLEANUP_STATUS"] = str(cleanup_marker)
                child_env["JOBLENS_TEST_SSH_CONFIG"] = str(_write_ssh_config(Path(run_dir)))
                raw_log = Path(run_dir) / "pytest.log"
                raw_junit = Path(run_dir) / "junit.xml"
                cmd = [sys.executable, "-m", "pytest", "-s", "--skip-vagrant-up", "--skip-vagrant-destroy"]
                if hosted:
                    cmd.append(f"--junitxml={raw_junit}")
                cmd.extend(shlex.split(pytest_args))
                cmd.extend(shlex.split(pytest_files))
                print("  pytest: running ordinary selection", flush=True)
                state["step"] = "pytest"
                try:
                    with raw_log.open("w", encoding="utf-8") as log:
                        returncode = _run_bounded_group(cmd, cwd=SCRIPT_DIR, env=child_env,
                                                        stdout=log, timeout=PYTEST_TIMEOUT)
                    if returncode:
                        raise subprocess.CalledProcessError(returncode, cmd)
                    if hosted:
                        from gate_evidence import require_executed_case
                        require_executed_case(raw_junit)
                finally:
                    try:
                        if report_path is not None:
                            _publish_gate_output(raw_log, raw_junit, report_path, child_env)
                        else:
                            _publish_gate_output(raw_log, raw_junit, SCRIPT_DIR, child_env)
                    finally:
                        if not _owned_jobs_cleanup_confirmed(cleanup_marker):
                            state["cleanup_failed"] = True
                            raise OwnedJobsCleanupUncertain("pytest job cleanup unconfirmed")
                if hosted:
                    require_executed_case(report_path / "junit.xml")
        except subprocess.CalledProcessError:
            test_failed = True
            print("FATAL: pytest 测试失败 — 输出诊断后将在清理后退出", file=sys.stderr)
        else:
            print("✓ 测试全部通过")

    _tick("Phase 7 运行测试")

    if test_failed:
        fatal("测试阶段失败, 请检查上述错误")


def _run_gate_pytest(state: dict[str, Any], report_path: Path | None) -> None:
    """Run exact nodes with an isolated SSH config and validate fresh JUnit."""
    from gate_evidence import case_outcomes, observed_case_outcomes

    assert report_path is not None
    with tempfile.TemporaryDirectory(prefix="joblens-gate-") as run_dir:
        ssh_path = _write_ssh_config(Path(run_dir))
        child_env = state.get("redaction_env")
        if child_env is None:
            child_env = pytest_child_environment()
            state["redaction_env"] = child_env.copy()
        else:
            child_env = child_env.copy()
        _validate_guest_publication_paths(report_path, state, child_env)
        child_env["JOBLENS_TEST_RUNNER_MANAGED"] = "1"
        cleanup_marker = Path(run_dir) / "owned-jobs-clean"
        child_env["JOBLENS_TEST_CLEANUP_STATUS"] = str(cleanup_marker)
        child_env["JOBLENS_TEST_SSH_CONFIG"] = str(ssh_path)
        if state.get("mode") == "upgrade":
            child_env["JOBLENS_UPGRADE_PRIVATE_EXPORT_DIR"] = str(Path(run_dir) / "guest-logs")
            child_env["JOBLENS_UPGRADE_BASELINE"] = state["baseline_config"]["baseline_rpm"]
            child_env["JOBLENS_UPGRADE_BASELINE_TAG"] = state["baseline_config"]["baseline_tag"]
            child_env["JOBLENS_UPGRADE_BASELINE_SHA256"] = state["baseline_config"]["baseline_sha256"]
            child_env["JOBLENS_UPGRADE_CANDIDATE"] = gate_candidate_rpm(
                os.environ["UNIFIED_RPM_PATTERN"], state["rpm_sha256"]).name
            child_env["JOBLENS_UPGRADE_CANDIDATE_SHA256"] = state["rpm_sha256"]
        # Ignore external pytest configuration capable of deselecting or changing tests.
        child_env.pop("PYTEST_ADDOPTS", None)
        child_env.pop("PYTEST_PLUGINS", None)
        child_env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
        junit = Path(run_dir) / "junit.xml"
        raw_log = Path(run_dir) / "pytest.log"
        cmd = [sys.executable, "-m", "pytest", "-p", "gate_evidence", "-s",
               "--skip-vagrant-up", "--skip-vagrant-destroy", "-o", "xfail_strict=true",
               f"--junitxml={junit}", *state["required_cases"]]
        print("  pytest: running required selection", flush=True)
        state["step"] = "pytest"
        log_root = RUNTIME_DIR / "joblens-output-logs"
        if state.get("mode") == "upgrade":
            log_root = Path(child_env["JOBLENS_UPGRADE_PRIVATE_EXPORT_DIR"])
        before = _log_snapshot(log_root)
        try:
            with raw_log.open("w", encoding="utf-8") as log:
                returncode = _run_bounded_group(cmd, cwd=SCRIPT_DIR, env=child_env,
                                                stdout=log, timeout=PYTEST_TIMEOUT)
            if returncode:
                raise subprocess.CalledProcessError(returncode, cmd)
            state["stage"] = "evidence"
            case_outcomes(junit, state["required_cases"])
        finally:
            try:
                if state.get("mode") == "upgrade":
                    child_env = refresh_upgrade_redaction(child_env)
                    state["redaction_env"] = child_env.copy()
                    _validate_guest_publication_paths(report_path, state, child_env)
                if state.get("mode") == "upgrade":
                    fixed_digests = {state["rpm_sha256"], state["baseline_config"]["baseline_sha256"]}
                    _publish_upgrade_output(raw_log, junit, report_path, child_env, fixed_digests)
                    _copy_changed_logs(log_root, state["log_destination"], before, child_env,
                                       upgrade_digests=fixed_digests)
                else:
                    _publish_gate_output(raw_log, junit, report_path, child_env)
                    _copy_changed_logs(log_root, state["log_destination"], before, child_env)
                state["case_outcomes"] = observed_case_outcomes(report_path / "junit.xml", state["required_cases"])
            finally:
                if not _owned_jobs_cleanup_confirmed(cleanup_marker):
                    state["cleanup_failed"] = True
                    raise OwnedJobsCleanupUncertain("pytest job cleanup unconfirmed")
        if state.get("mode") == "upgrade":
            state["installed_nevra"], state["worker_kernel"] = guest_upgrade_identity(
                child_env["JOBLENS_UPGRADE_CANDIDATE"])
        state["case_outcomes"] = case_outcomes(report_path / "junit.xml", state["required_cases"])
        state["evidence_verified"] = True


def _write_ssh_config(run_dir: Path) -> Path:
    """Build a per-run Vagrant SSH config without touching the user's config."""
    configs = []
    for node in os.environ["JOBLENS_NODES"].split(","):
        if not re.fullmatch(r"[a-z0-9_-]+", node):
            raise ValueError("invalid node name")
        result = subprocess.run(["vagrant", "ssh-config", node], cwd=SCRIPT_DIR,
                                capture_output=True, text=True, timeout=10)
        if result.returncode != 0 or not result.stdout.strip():
            raise SSHConfigError(node, result.returncode)
        configs.append(result.stdout)
    path = run_dir / "ssh_config"
    path.write_text("\n".join(configs), encoding="utf-8")
    return path


class SSHConfigError(Exception):
    """Trusted structured failure, excluding untrusted child output."""

    def __init__(self, node: str, status: int) -> None:
        self.node = node
        self.status = status
        super().__init__(f"ssh-config node={node} exit={status}")


class PresetCancelled(SystemExit):
    """A signal cancellation, distinct from an ordinary preset failure."""


def _publish_upgrade_output(raw_log: Path, raw_junit: Path, report_path: Path,
                            environment: dict[str, str], fixed_digests: set[str]) -> None:
    """Publish sanitized upgrade pytest output and a structurally stripped JUnit."""
    if raw_log.exists():
        trusted = _upgrade_trusted_digests(environment, fixed_digests)
        text = _upgrade_redaction_text(raw_log.read_text(encoding="utf-8", errors="replace"),
                                       environment, trusted)
        # The fixed values come from host preflight, not guest log fields.
        if trusted:
            text += "\nverified_input_sha256=" + ",".join(sorted(trusted)) + "\n"
        (report_path / "pytest.log").write_text(text, encoding="utf-8")
    # JUnit is structurally stripped by the common publisher; use a nonexistent
    # log path so it cannot overwrite the upgrade-sanitized pytest output.
    _publish_gate_output(raw_junit.parent / ".no-raw-upgrade-log", raw_junit, report_path, environment,
                         upgrade_digests=fixed_digests)


def _upgrade_trusted_digests(environment: dict[str, str], fixed_digests: set[str]) -> set[str]:
    secrets = {value.lower() for key, value in environment.items() if value and
               re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)}
    return {digest.lower() for digest in fixed_digests if re.fullmatch(r"[0-9a-f]{64}", digest)
            and not any(secret in digest.lower() for secret in secrets)}


def _upgrade_redaction_text(text: str, environment: dict[str, str], fixed_digests: set[str]) -> str:
    """Scrub credential-shaped runs, permitting only host-verified package digests."""
    text = _redacted(text, environment)
    trusted = _upgrade_trusted_digests(environment, fixed_digests)
    return re.sub(r"(?i)[0-9a-f]{48,}", lambda m: m.group(0) if len(m.group(0)) == 64 and
                  m.group(0).lower() in trusted else "[REDACTED]", text)


def _publish_gate_output(raw_log: Path, raw_junit: Path, report_path: Path,
                         environment: dict[str, str], *, upgrade_digests: set[str] | None = None) -> None:
    """Publish sanitized test output; remove arbitrary XML diagnostic payloads."""
    secrets = sorted({value for key, value in environment.items()
                      if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)},
                     key=len, reverse=True)
    if raw_log.exists():
        text = raw_log.read_text(encoding="utf-8", errors="replace")
        for secret in secrets:
            text = text.replace(secret, "[REDACTED]")
        (report_path / "pytest.log").write_text(text, encoding="utf-8")
    if raw_junit.exists():
        target = report_path / "junit.xml"
        try:
            root = ET.parse(raw_junit).getroot()
            for element in root.iter():
                if element.tag not in {"testsuites", "testsuite", "testcase", "failure", "error", "skipped"}:
                    element.clear()
                    continue
                for name in list(element.attrib):
                    if name not in {"classname", "name", "tests", "errors", "failures", "skipped"}:
                        del element.attrib[name]
                for name, value in element.attrib.items():
                    if upgrade_digests is not None:
                        value = _upgrade_redaction_text(value, environment, upgrade_digests)
                    else:
                        for secret in secrets:
                            value = value.replace(secret, "[REDACTED]")
                    element.attrib[name] = value
                element.text = None
                element.tail = None
            ET.ElementTree(root).write(target, encoding="utf-8", xml_declaration=True)
        except ET.ParseError:
            target.write_text("invalid JUnit report\n", encoding="utf-8")


def _log_snapshot(root: Path) -> dict[Path, tuple[int, int]]:
    """Remember pre-existing test log versions without deleting user files."""
    return {path.relative_to(root): (path.stat().st_mtime_ns, path.stat().st_size)
            for path in root.rglob("*") if path.is_file() and not path.is_symlink()}


def _copy_changed_logs(root: Path, destination: Path, before: dict[Path, tuple[int, int]],
                       environment: dict[str, str], *, upgrade_digests: set[str] | None = None) -> None:
    secrets = [value for key, value in environment.items()
               if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
    fragments = set(secrets)
    fragments.update(re.sub(r"[^A-Za-z0-9_.-]+", "_", secret).strip("_") for secret in secrets)
    fragments.discard("")
    for relative, version in _log_snapshot(root).items():
        if before.get(relative) == version:
            continue
        source = root / relative
        if not source.resolve().is_relative_to(root.resolve()):
            continue
        relative_text = str(relative)
        sensitive_path = (any(fragment in relative_text for fragment in fragments) or
                          upgrade_digests is not None and bool(re.search(r"(?i)[0-9a-f]{48,}", relative_text)))
        target = destination
        for part in relative.parts:
            # Use distinct safe names for credentials and GitHub-incompatible
            # components, such as listings named after a temp-file glob.
            if sensitive_path or re.search(r'[":<>|*?\r\n]', part):
                part = hashlib.sha256(os.fsencode(part)).hexdigest()
                # Digest-only path components also cover very short known
                # credentials; if a digest itself collides with one, fail closed.
                if any(fragment in part for fragment in fragments):
                    raise ValueError("cannot safely publish export path")
            target /= part
        # The upload includes the preset and fixed export prefix too, not just
        # the source-derived suffix. Never create a sensitive artifact path.
        artifact_path = str(Path(destination.parent.parent.name) / destination.parent.name /
                            destination.name / target.relative_to(destination))
        if any(secret in artifact_path for secret in secrets):
            raise ValueError("cannot safely publish export path")
        if target.exists():
            raise ValueError("export path collision")
        target.parent.mkdir(parents=True, exist_ok=True)
        text = source.read_text(encoding="utf-8", errors="replace")
        if upgrade_digests is not None:
            text = _upgrade_redaction_text(text, environment, upgrade_digests)
        else:
            for secret in secrets:
                text = text.replace(secret, "[REDACTED]")
        target.write_text(text, encoding="utf-8")


def _new_log_destination(report_path: Path) -> Path:
    """Never reuse a previous invocation's exported diagnostic logs."""
    root = report_path / "joblens-output-logs"
    root.mkdir(parents=True, exist_ok=True)
    destination = Path(tempfile.mkdtemp(prefix="run-", dir=root))
    secrets = [value for key, value in os.environ.items()
               if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
    if any(secret in f"{report_path.name}/{root.name}/{destination.name}" for secret in secrets):
        destination.rmdir()
        raise ValueError("cannot safely publish export path")
    return destination


def _handoff_cleanup_state(path: Path) -> None:
    """Hand off only this invocation's failed private state, never credentials."""
    target = os.environ.get("JOBLENS_GATE_CLEANUP_HANDOFF")
    if not target:
        return
    flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW
    fd = os.open(target, flags, 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as output:
        output.write(str(path) + "\n")


def _defer_workflow_cleanup() -> None:
    """Mark this workflow invocation unsafe for automatic VM cleanup."""
    handoff = os.environ.get("JOBLENS_GATE_CLEANUP_HANDOFF")
    if not handoff:
        return
    armed = Path(handoff + ".armed")
    if armed.is_dir() and not armed.is_symlink():
        armed.rmdir()
    fd = os.open(handoff + ".defer", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    os.close(fd)


def _save_cleanup_topology(path: Path) -> None:
    """Save only Vagrantfile topology inputs as data for a later cleanup step."""
    nodes = os.environ.get("JOBLENS_NODES", "").split(",")
    if not nodes or any(not re.fullmatch(r"[a-z0-9_-]+", node) for node in nodes):
        raise ValueError("invalid Vagrant node list")
    names = {"JOBLENS_NODES", "BOX_VERSION", "BOOT_TIMEOUT"}
    names.update(f"{node.upper()}_{suffix}" for node in nodes
                 for suffix in ("BOX", "CPUS", "MEMORY", "DISK", "IP"))
    values = {name: os.environ[name] for name in names if name in os.environ}
    missing = names - {"BOX_VERSION", "BOOT_TIMEOUT"} - values.keys()
    if missing:
        raise ValueError("missing Vagrant topology inputs")
    fd = os.open(path / "cleanup-topology.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        json.dump(values, output)


def retry_private_cleanup(state_path: Path) -> None:
    """Restore allowlisted topology data and retry only the named private state."""
    if state_path.is_symlink() or not state_path.is_dir():
        fatal("invalid cleanup state")
    try:
        data = json.loads((state_path / "cleanup-topology.json").read_text(encoding="utf-8"))
        nodes = data["JOBLENS_NODES"].split(",")
        if not nodes or any(not re.fullmatch(r"[a-z0-9_-]+", node) for node in nodes):
            raise ValueError("invalid nodes")
        names = {"JOBLENS_NODES", "BOX_VERSION", "BOOT_TIMEOUT"}
        names.update(f"{node.upper()}_{suffix}" for node in nodes
                     for suffix in ("BOX", "CPUS", "MEMORY", "DISK", "IP"))
        if (not isinstance(data, dict) or set(data) - names or
                names - {"BOX_VERSION", "BOOT_TIMEOUT"} - data.keys() or
                any(not isinstance(value, str) for value in data.values())):
            raise ValueError("invalid topology data")
        environment = dict(os.environ)
        for node in nodes:
            for suffix in ("BOX", "CPUS", "MEMORY", "DISK", "IP"):
                environment.pop(f"{node.upper()}_{suffix}", None)
        for name in ("BOX_VERSION", "BOOT_TIMEOUT"):
            environment.pop(name, None)
        environment.update(data)
        environment["VAGRANT_DOTFILE_PATH"] = str(state_path)
        code = _run_bounded_group(["vagrant", "destroy", "-f"], cwd=SCRIPT_DIR,
                                  env=environment, stdout=subprocess.DEVNULL, timeout=DESTROY_TIMEOUT)
        if code:
            raise ValueError("destroy failed")
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired):
        fatal("private cleanup retry failed")


def verify_selected_reports(selector: str, report_root: Path, gate: bool) -> None:
    """Check exactly the runner-selected presets, without a second glob implementation."""
    from gate_evidence import require_executed_case
    matches = selected_presets(selector, gate) if any(char in selector for char in "*?[") else find_presets(name=selector)
    if not matches:
        fatal("no selected preset reports")
    for preset in matches:
        directory = report_root / preset.stem
        try:
            if not (directory / "pytest.log").is_file():
                raise ValueError("missing pytest log")
            if gate:
                result = json.loads((directory / "verdict.json").read_text(encoding="utf-8"))
                if result.get("result") != "PASS":
                    raise ValueError("gate verdict not passing")
                candidate = os.environ.get("JOBLENS_GATE_CANDIDATE_SHA", "").lower()
                digest = os.environ.get("JOBLENS_GATE_RPM_SHA256", "").lower()
                if (not re.fullmatch(r"[0-9a-f]{40}", candidate) or
                        not re.fullmatch(r"[0-9a-f]{64}", digest) or
                        result.get("candidate_sha") != candidate or result.get("rpm_sha256") != digest):
                    raise ValueError("gate report provenance does not match this candidate")
                if (not re.fullmatch(r"joblens-[A-Za-z0-9_.:+~-]+", result.get("installed_nevra") or "") or
                        not re.fullmatch(r"[A-Za-z0-9_.+~-]+", result.get("worker_kernel") or "")):
                    raise ValueError("missing guest RPM NEVRA or kernel evidence")
                from gate_evidence import require_passing_cases
                require_passing_cases(directory / "junit.xml", result.get("required_cases"))
            else:
                require_executed_case(directory / "junit.xml")
        except (OSError, ValueError, TypeError):
            fatal("missing or invalid report")


def _record_failure_diagnostics(report_path: Path, environment: dict[str, str] | None = None) -> None:
    """Capture best-effort VM diagnostics while the current VM still exists."""
    output = io.StringIO()
    try:
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            _diagnose_scheduler(os.environ.get("HTCONDOR_ENABLED") == "true",
                                os.environ.get("SLURM_ENABLED") == "true")
    except Exception as exc:
        output.write(f"diagnostics failed: {type(exc).__name__}\n")
    text = output.getvalue()
    for key, value in (environment or dict(os.environ)).items():
        if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I):
            text = text.replace(value, "[REDACTED]")
    (report_path / "diagnostics.log").write_text(text, encoding="utf-8")


def _validate_guest_publication_paths(report_path: Path | None, state: dict[str, Any],
                                      environment: dict[str, str]) -> None:
    """Fail before test output if the newly acquired guest token overlaps artifact paths."""
    if report_path is None:
        return
    secrets = [value for key, value in environment.items()
               if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
    paths = [report_path.name, *(str(Path(report_path.name) / name) for name in
             ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log", "joblens-output-logs"))]
    if "log_destination" in state:
        paths.append(str(Path(report_path.name) / "joblens-output-logs" / state["log_destination"].name))
    if any(secret in path for secret in secrets for path in paths):
        raise ValueError("guest credential overlaps artifact path")


def run_preset(preset_name: str, skip_vagrant_up: bool = False,
               skip_vagrant_destroy: bool = False, gate: bool = False,
               report_dir: Path | None = None) -> None:
    """Run one preset, clean it up, and publish a terminal gate verdict."""
    from gate_evidence import validate_required_cases

    if not validate_name(preset_name):
        fatal("无效 preset 名称")
    if gate and report_dir is None:
        fatal("--gate requires --report-dir")
    if report_dir is not None:
        secrets = [value for key, value in os.environ.items()
                   if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
        protocol = [preset_name, f"{preset_name}/joblens-output-logs",
                    *(f"{preset_name}/{filename}" for filename in
                      ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log"))]
        if any(secret in path for secret in secrets for path in protocol):
            fatal("unsafe report path")
    report_path = (Path(report_dir).resolve() / preset_name) if report_dir is not None else None
    if report_path is not None and (report_path.is_symlink() or (report_path / "joblens-output-logs").is_symlink()):
        fatal("report directory cannot be a symlink")
    state: dict[str, Any] = {"gate": gate, "stage": "preset", "vm_possible": False,
                             "required_cases": [], "case_outcomes": {}, "reason": None,
                             "candidate_sha": None, "rpm_sha256": None, "installed_nevra": None,
                             "worker_kernel": None, "evidence_verified": False,
                             "cleanup_failed": False}
    error: BaseException | None = None
    completed = False
    original_dotfile = os.environ.get("VAGRANT_DOTFILE_PATH")
    private_state = None
    destroy_failed = False
    startup_uncertain = False
    previous_sigterm = None
    cancelled: PresetCancelled | None = None
    if threading.current_thread() is threading.main_thread():
        previous_sigterm = signal.getsignal(signal.SIGTERM)
        def terminate(signum, frame):
            nonlocal cancelled
            cancelled = PresetCancelled(128 + signum)
            raise cancelled
        signal.signal(signal.SIGTERM, terminate)
    try:
        if report_path is not None:
            report_path.mkdir(parents=True, exist_ok=True)
            # Unlink only our protocol outputs; never accept an earlier run's evidence.
            for filename in ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log"):
                (report_path / filename).unlink(missing_ok=True)
            state["log_destination"] = _new_log_destination(report_path)
        presets = find_presets(name=preset_name)
        if not presets:
            raise ValueError("preset not found")
        if gate or presets[0].is_file():
            with presets[0].open(encoding="utf-8") as source:
                data = yaml.safe_load(source)
        else:
            data = {}  # Validation in the ordinary path remains authoritative.
        if not isinstance(data, dict):
            raise ValueError("preset must be a mapping")
        joblens = data.get("joblens", {})
        mode = validate_upgrade_config(joblens)
        state["mode"] = mode
        if mode == "upgrade" and not gate:
            raise ValueError("upgrade requires --gate and disposable VMs")
        if gate:
            (report_path / "pytest.log").write_text("pytest not started\n", encoding="utf-8")
            for env_name, field, length in (("JOBLENS_GATE_CANDIDATE_SHA", "candidate_sha", 40),
                                             ("JOBLENS_GATE_RPM_SHA256", "rpm_sha256", 64)):
                value = os.environ.get(env_name, "")
                if not re.fullmatch(rf"[0-9a-fA-F]{{{length}}}", value):
                    raise ValueError(f"missing or invalid {env_name}")
                state[field] = value.lower()
            if os.environ.get("DRY_RUN", "0") == "1":
                state["stage"] = "dry_run"
                raise ValueError("DRY_RUN cannot produce gate evidence")
            if skip_vagrant_up or skip_vagrant_destroy or os.environ.get("KEEP_VMS", "0") == "1":
                raise ValueError("gate requires isolated, disposable VMs")
            required = data.get("tests", {}).get("required_cases")
            validate_required_cases(required)
            state["required_cases"] = required
            secrets = [value for key, value in os.environ.items()
                       if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
            if any(secret in node for node in required for secret in secrets):
                raise ValueError("required case overlaps sensitive input")
            for node in required:
                path = SCRIPT_DIR / node.split("::", 1)[0]
                if not path.is_file() or not path.resolve().is_relative_to((SCRIPT_DIR / "test_cases").resolve()):
                    raise ValueError(f"required test file missing or outside test_cases: {node}")
            candidate = gate_candidate_rpm(data.get("joblens", {}).get("rpm_path", ""), state["rpm_sha256"])
            if mode == "upgrade":
                state["baseline_config"] = joblens
                state["baseline_rpm"] = prepare_baseline(joblens)
                verify_upgrade_candidate(candidate)
        managed_disposable = (bool(os.environ.get("JOBLENS_GATE_CLEANUP_HANDOFF")) and
                              not skip_vagrant_up and not skip_vagrant_destroy and
                              os.environ.get("KEEP_VMS", "0") != "1")
        if gate or managed_disposable:
            private_state = Path(tempfile.mkdtemp(prefix="joblens-vagrant-"))
            state["private_state"] = private_state
            os.environ["VAGRANT_DOTFILE_PATH"] = str(private_state)
        _run_preset_body(preset_name, skip_vagrant_up, state, report_path)
        completed = not gate or state["evidence_verified"]
    except BaseException as exc:
        error = exc
        if isinstance(exc, OwnedJobsCleanupUncertain):
            state["cleanup_failed"] = True
            state["reason"] = "pytest job cleanup unconfirmed"
        if isinstance(exc, StartupGroupUncertain):
            startup_uncertain = True
            state["cleanup_failed"] = True
            state["reason"] = "startup group cleanup uncertain"
        if not state["reason"]:
            # Do not serialize exception text: it may contain credentials or remote output.
            if isinstance(exc, SSHConfigError):
                state["reason"] = str(exc)
            elif isinstance(exc, subprocess.TimeoutExpired):
                state["reason"] = f"{state.get('step', state['stage'])} timeout"
            elif isinstance(exc, subprocess.CalledProcessError):
                state["reason"] = f"{state.get('step', state['stage'])} exit={exc.returncode}"
            else:
                state["reason"] = f"{type(exc).__name__} during {state['stage']}"
        print(f"✗ {state['reason']}", file=sys.stderr, flush=True)
    finally:
        if not gate and report_path is not None and "logs_before" in state:
            try:
                _copy_changed_logs(RUNTIME_DIR / "joblens-output-logs", state["log_destination"],
                                   state["logs_before"], state.get("redaction_env", dict(os.environ)))
            except BaseException as exc:
                if error is None:
                    error, state["stage"], state["reason"] = exc, "evidence", "log collection failed"
        if error is not None and state["vm_possible"] and report_path is not None:
            try:
                if state.get("redaction_env") is None or state.get("mode") == "upgrade":
                    (report_path / "diagnostics.log").write_text(
                        "Guest diagnostics withheld: guest credential unavailable.\n", encoding="utf-8")
                else:
                    _record_failure_diagnostics(report_path, state.get("redaction_env"))
            except BaseException as exc:
                print(f"⚠ diagnostics failed: {type(exc).__name__}", file=sys.stderr)
        if error is not None and state.get("mode") == "upgrade" and state["vm_possible"]:
            try:
                candidate = gate_candidate_rpm(os.environ["UNIFIED_RPM_PATTERN"], state["rpm_sha256"])
                state["installed_nevra"], state["worker_kernel"] = guest_upgrade_identity(candidate.name)
            except (OSError, ValueError, KeyError, subprocess.SubprocessError):
                pass  # The candidate may not have installed; never alter the failed verdict.
        if startup_uncertain:
            destroy_failed = True
            print("⚠ startup group cleanup uncertain; VM state retained, automatic destroy deferred", file=sys.stderr)
            try:
                _defer_workflow_cleanup()
            except OSError:
                print("⚠ could not write workflow cleanup defer marker", file=sys.stderr)
            if private_state:
                print(f"⚠ Vagrant state retained for cleanup: {private_state}", file=sys.stderr)
        elif state["vm_possible"] and not (skip_vagrant_destroy or os.environ.get("KEEP_VMS", "0") == "1"):
            print("=== Phase 8/9: 清理 ===", flush=True)
            try:
                command = ["vagrant", "destroy", "-f"]
                code = _run_bounded_group(command, cwd=SCRIPT_DIR, env=dict(os.environ),
                                          stdout=subprocess.DEVNULL, timeout=DESTROY_TIMEOUT)
                if code:
                    raise subprocess.CalledProcessError(code, command)
            except BaseException as exc:
                destroy_failed = True
                state["cleanup_failed"] = True
                print(f"⚠ vagrant destroy failed: {type(exc).__name__}", file=sys.stderr)
                if private_state:
                    print(f"⚠ Vagrant state retained for cleanup: {private_state}", file=sys.stderr)
                    try:
                        _handoff_cleanup_state(private_state)
                    except OSError:
                        print("⚠ cleanup handoff failed", file=sys.stderr)
                if error is None:
                    error = exc
                    state["stage"] = "cleanup"
                    state["reason"] = "vagrant destroy failed"
        elif state["vm_possible"]:
            print("KEEP_VMS=1 — 跳过 VM 销毁")
        if private_state is not None and not destroy_failed:
            try:
                shutil.rmtree(private_state)
            except BaseException as exc:
                if error is None:
                    error = exc
                    state["stage"] = "cleanup"
                    state["reason"] = "temporary state cleanup failed"
        if original_dotfile is None:
            os.environ.pop("VAGRANT_DOTFILE_PATH", None)
        else:
            os.environ["VAGRANT_DOTFILE_PATH"] = original_dotfile
        if gate and report_path is not None:
            passed = completed and error is None and cancelled is None
            verdict = {"preset": preset_name, "candidate_sha": state["candidate_sha"],
                       "rpm_sha256": state["rpm_sha256"],
                       "installed_nevra": state["installed_nevra"], "worker_kernel": state["worker_kernel"],
                       "result": "PASS" if passed else "FAIL",
                       "required_cases": [_redacted(node, state.get("redaction_env", dict(os.environ))) for node in state["required_cases"]],
                       "case_outcomes": {_redacted(node, state.get("redaction_env", dict(os.environ))): outcome
                                         for node, outcome in state["case_outcomes"].items()},
                       "failure_stage": state["stage"] if not passed else None,
                       "reason": state["reason"] or ("execution incomplete" if not passed else None),
                       "cleanup_failed": state["cleanup_failed"]}
            try:
                (report_path / "verdict.json").write_text(json.dumps(verdict, indent=2) + "\n", encoding="utf-8")
            except OSError as exc:
                print(f"FATAL: cannot write verdict: {exc}", file=sys.stderr)
                error = error or exc
        if previous_sigterm is not None:
            signal.signal(signal.SIGTERM, previous_sigterm)
    if error:
        if cancelled is not None:
            raise cancelled
        if startup_uncertain and isinstance(error.__cause__, KeyboardInterrupt):
            raise error.__cause__
        if isinstance(error, KeyboardInterrupt):
            raise error
        if isinstance(error, PresetCancelled):
            raise error
        if destroy_failed and not gate and private_state is not None:
            raise ReuseCleanupUncertain(1) from error
        if isinstance(error, (PreflightCleanupUncertain, OwnedJobsCleanupUncertain)):
            raise ReuseCleanupUncertain(1) from error
        if startup_uncertain:
            raise PresetCancelled(1) from error
        raise SystemExit(1) from error
    if cancelled is not None:
        raise cancelled
    if not completed:
        raise SystemExit(1)
    print(f"\n  run_preset '{preset_name}' 完成 ✓")


# ══════════════════════════════════════════════════════════════════════════
# 入口
# ══════════════════════════════════════════════════════════════════════════

def main():
    parser = build_parser()

    # 手动处理 validate 子命令 (argparse 的 subparser 对此场景 overkill)
    if len(sys.argv) >= 2 and sys.argv[1] == "validate":
        if len(sys.argv) < 3:
            print("ERROR: usage: run_preset.py validate <yaml_file>", file=sys.stderr)
            sys.exit(1)
        yaml_path = Path(sys.argv[2])
        valid = validate_preset(yaml_path)
        sys.exit(0 if valid else 1)

    if len(sys.argv) == 3 and sys.argv[1] == "cleanup-private":
        retry_private_cleanup(Path(sys.argv[2]))
        return

    if len(sys.argv) == 5 and sys.argv[1] == "verify-reports":
        verify_selected_reports(sys.argv[2], Path(sys.argv[3]), sys.argv[4] == "1")
        return

    args = parser.parse_args()
    if args.gate and args.report_dir is None:
        parser.error("--gate requires --report-dir")
    if args.list:
        list_presets()
    elif args.match:
        secrets = [value for key, value in os.environ.items()
                   if value and re.search(r"TOKEN|PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL", key, re.I)]
        if args.report_dir is not None and any(secret in args.match for secret in secrets):
            fatal("unsafe report path")
        matches = selected_presets(args.match, args.gate)
        if not matches:
            sys.exit(1)
        root = args.report_dir.resolve() if args.report_dir is not None else None
        directories = []
        for preset in matches:
            if any(secret in preset.stem for secret in secrets):
                fatal("unsafe report path")
            validation_output = io.StringIO()
            with contextlib.redirect_stderr(validation_output):
                valid = validate_name(preset.stem)
            if not valid:
                fatal("invalid matched preset")
            if root is not None:
                directory = root / preset.stem
                if directory.is_symlink() or (directory / "joblens-output-logs").is_symlink():
                    fatal("report directory cannot be a symlink")
                if any(secret in str(directory / filename) for secret in secrets for filename in
                       ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log", "joblens-output-logs")):
                    fatal("unsafe report path")
                directories.append(directory)
        for directory in directories:
            for filename in ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log"):
                (directory / filename).unlink(missing_ok=True)
        failed: list[str] = []
        keep_between_presets = not args.gate and (
            args.keep_vms
            or args.skip_vagrant_destroy
            or os.environ.get("KEEP_VMS", "0") == "1"
        )
        for index, p in enumerate(matches):
            preset_name = p.stem
            cancelled = False
            reuse_uncertain = False
            skip_vagrant_up = args.skip_vagrant_up or (keep_between_presets and index > 0)
            print(f"\n{'#' * 60}")
            print(f"# 运行匹配预设: {preset_name}")
            print(f"{'#' * 60}\n")
            try:
                run_preset(
                    preset_name,
                    skip_vagrant_up=skip_vagrant_up,
                    skip_vagrant_destroy=args.skip_vagrant_destroy or args.keep_vms,
                    gate=args.gate,
                    report_dir=args.report_dir,
                )
            except PresetCancelled:
                cancelled = True
                raise
            except KeyboardInterrupt:
                cancelled = True
                raise
            except ReuseCleanupUncertain:
                reuse_uncertain = True
                failed.append(preset_name)
                print("FATAL: cleanup unconfirmed; refusing to start another preset", file=sys.stderr)
            except SystemExit as e:
                code = e.code if isinstance(e.code, int) else 1
                if code != 0:
                    failed.append(preset_name)
                    print(f"✗ 匹配预设失败: {preset_name} (exit={code})", file=sys.stderr)
                else:
                    print(f"✓ 匹配预设完成: {preset_name}")
                if args.gate and args.report_dir is not None:
                    verdict_file = args.report_dir / preset_name / "verdict.json"
                    try:
                        cleanup_failed = json.loads(verdict_file.read_text(encoding="utf-8")).get("cleanup_failed")
                    except (OSError, ValueError):
                        cleanup_failed = True
                    if cleanup_failed:
                        print("FATAL: cleanup uncertain; refusing to start another preset", file=sys.stderr)
                        break
            finally:
                if not cancelled and not reuse_uncertain and keep_between_presets and index < len(matches) - 1:
                    try:
                        cleanup_runtime_state(f"预设 {preset_name} 结束，准备运行下一个匹配预设")
                    except Exception as e:
                        print(f"⚠ 预设间运行时清理异常 (非致命, 已跳过): {e}", file=sys.stderr)
            if reuse_uncertain:
                break
        if failed:
            print(f"FATAL: {len(failed)} 个匹配预设失败: {', '.join(failed)}", file=sys.stderr)
            sys.exit(1)
    elif args.name:
        run_preset(args.name,
                   skip_vagrant_up=args.skip_vagrant_up,
                   skip_vagrant_destroy=args.skip_vagrant_destroy or args.keep_vms,
                   gate=args.gate, report_dir=args.report_dir)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
