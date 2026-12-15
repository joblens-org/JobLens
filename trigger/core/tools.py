#! /usr/bin/python3
#   Copyright 2026 - 2026 wzycc
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#! /usr/bin/python3
# FileName      : ink_tools.py
# Author        : HAN Xiao
# Email         : hanx@ihep.ac.cn
# Date          : Wed Jul 16 13:31:46 2025 CST
# Last modified : Wed Jul 16 23:08:08 2025 CST
# Description   :

import os
import json
import logging
import subprocess
import re
import shlex
import threading
import time
from trigger.core.rpc_client import RPCClient, RPCError
import yaml
from datetime import datetime, timezone
from typing import List, Tuple, Optional

logger = logging.getLogger(__name__)


# Mock 支持
import sys

# 检查是否启用 mock 模式
MOCK_MODE = os.environ.get('JOBLENS_MOCK_MODE', 'none').lower()
USE_MOCK_TOOLS = MOCK_MODE in ('tools', 'all')

# 如果需要 mock 工具，导入 mock 函数
if USE_MOCK_TOOLS:
    try:
        # 将 trigger-mock 目录添加到 Python 路径
        current_dir = os.path.dirname(os.path.abspath(__file__))
        mock_dir = os.path.join(current_dir, '..', 'trigger-mock')
        if os.path.exists(mock_dir) and mock_dir not in sys.path:
            sys.path.insert(0, mock_dir)
        
        from trigger.core.mock_tools import (
            mock_run,
            mock_systemd_status,
            mock_joblens_format_metrics,
            mock_job_opt,
            mock_add_condorjob,
            mock_restart_joblens,
            mock_get_joblens_version
        )
        print(f"已启用 tools mock 模式，MOCK_MODE={MOCK_MODE}")
    except ImportError as e:
        print(f"警告: 无法导入 mock 工具函数: {e}")
        USE_MOCK_TOOLS = False



def systemd_status(unit: str):
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        # 使用 mock 版本
        return mock_systemd_status(unit)
    
    def _run(cmd: str) -> str:
        """Run shell cmd, raise on failure, return stripped stdout."""
        try:
            completed = subprocess.run(
                shlex.split(cmd),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                check=True
            )
            return completed.stdout.strip()
        except subprocess.CalledProcessError as e:
            error_msg = e.stderr.strip() if e.stderr else f"Command failed with exit code {e.returncode}"
            raise RuntimeError(error_msg) from e
    """Return (active_state, sub_state) for a systemd unit."""
    active = _run(f"/usr/bin/systemctl show --value --property ActiveState {unit}")
    sub    = _run(f"/usr/bin/systemctl show --value --property SubState {unit}")
    return active, sub



Config_path = os.path.realpath(__file__).split('/')[:-1]
Config_path = '/'.join(Config_path)

Config_path += '/../config/config.yaml'
real_config_path = os.environ.get('JOBLENS_CONFIG_PATH', Config_path)
bin_path = ''
if real_config_path == Config_path:
    bin_path = Config_path + '/../bin/JobLens'
else:
    bin_path = '/usr/local/bin/JobLens'
try:
    config = yaml.safe_load(open(real_config_path))
except FileNotFoundError:
    config = {}
def _rpc_client_and_methods():
    """返回 (client, methods)；配置缺失或 Core 不可达时 methods 为 None。"""
    lens_cfg = config.get('lens_config', {})
    socket_path = lens_cfg.get('rpc_socket_path', '')
    timeout = lens_cfg.get('rpc_timeout', 5)
    if not socket_path:
        return None, None
    r = RPCClient(socket_path, timeout)
    try:
        return r, set(r.get_function_list())
    except RPCError:
        return r, None


def use_rpc_opt():
    _, methods = _rpc_client_and_methods()
    if methods is None:
        return False
    # 新版 Core 用资源方法；旧版 Core 仍是 job_opt。Trigger 同时适配两者。
    return 'jobs/upsert' in methods or 'JobRegistry/job_opt' in methods


def job_opt(data):
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        # 使用 mock 版本
        return mock_job_opt(data)

    r, methods = _rpc_client_and_methods()
    if methods is not None and ('jobs/upsert' in methods or 'jobs/stop' in methods):
        opt = data.get('opt', 'add')
        if opt == 'remove':
            method = 'jobs/erase' if data.get('erase') else 'jobs/stop'
            payload = {k: v for k, v in data.items() if k != 'erase'}
        else:
            method = 'jobs/upsert'
            payload = data
        logger.info("RPC call: %s, type=%s, JobID=%s, PIDs=%s, Lens=%s",
                    method, data.get('type'), data.get('JobID'),
                    data.get('JobPIDs'), data.get('Lens'))
        ret = r.call(method, payload)
    elif methods is not None and 'JobRegistry/job_opt' in methods:
        # 旧 Core 兼容路径；仅用于滚动升级。
        logger.info("RPC call: JobRegistry/job_opt, opt=%s, type=%s, JobID=%s, PIDs=%s, Lens=%s",
                    data.get('opt'), data.get('type'), data.get('JobID'),
                    data.get('JobPIDs'), data.get('Lens'))
        ret = r.call('JobRegistry/job_opt', data)
    else:
        job_adder_path = config.get('collectors_config', {}).get('job_adder_fifo', '')
        if not job_adder_path:
            raise RuntimeError("无法写入作业：未配置 job_adder_fifo 且 RPC 不可用")
        logger.info("FIFO fallback: writing to %s, opt=%s, type=%s, JobID=%s",
                    job_adder_path, data.get('opt'), data.get('type'), data.get('JobID'))
        with open(job_adder_path, 'w') as f:
            f.write(json.dumps(data))
            f.flush()
        return True

    if isinstance(ret, dict):
        logger.info("RPC response: status=%s, msg=%s", ret.get('status'), ret.get('msg', ''))
    return ret
    
def _to_argv(cmd) -> list:
    """把命令统一成 argv 列表，禁止经过 shell。"""
    if isinstance(cmd, str):
        return shlex.split(cmd)
    return [str(part) for part in cmd]


def run(cmd, check=True):
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        # 使用 mock 版本
        return mock_run(cmd, check)

    argv = _to_argv(cmd)
    cp = subprocess.run(argv, text=True,
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if check and cp.returncode != 0:
        raise RuntimeError(f"命令失败: {argv}\n{cp.stdout}")
    return cp.stdout.strip()

# docker start 命令行中容器名的提取正则
# 匹配形如: /usr/bin/docker start -a HTCJob187_0_slot1_PID2359653
#          docker container start --attach <name>
_DOCKER_START_RE = re.compile(
    r'docker\s+(?:container\s+)?start\s+(?:(?:-a|--attach|-i|--interactive)\s+)*(\S+)'
)


def _find_docker_container_by_slot(slot: str, starter_pid: int) -> Optional[str]:
    """在指定 condor_starter 的进程树内查找 docker start 命令行，提取容器名。

    condor 的 docker universe 作业模式下，condor_starter 会拉起一个
    `docker start -a <容器名>` 客户端进程；真正的业务进程由 containerd
    托管、不在 starter 进程树下，因此需要先拿到容器名再用 docker top 定位。

    :param slot: slot 名（如 "slot1"），用于二次校验容器名归属
    :param starter_pid: 已定位到的 condor_starter 进程 PID
    :return: 命中的容器名；未找到 docker start 命令行则返回 None（表示非 docker 作业）
    """
    # 列出 starter 进程树下所有 PID（含 starter 自身），逐个读命令行
    tree = run(f"/usr/bin/pstree -pT {starter_pid}", check=False)
    tree_pids = {int(x) for x in re.findall(r'\((\d+)\)', tree or '')}
    tree_pids.add(starter_pid)

    for pid in sorted(tree_pids):
        # 读取该进程的完整命令行（/proc/<pid>/cmdline 用 \0 分隔参数）
        cmdline = _read_proc_cmdline(pid)
        if not cmdline or 'docker' not in cmdline:
            continue
        m = _DOCKER_START_RE.search(cmdline)
        if not m:
            continue
        container = m.group(1)
        logger.info("Docker container discovered in slot tree: slot=%s, starter_pid=%d, "
                     "cmd_pid=%d, container=%s", slot, starter_pid, pid, container)
        # 二次校验：容器名里通常含 slotN 片段（如 ..._slot1_...），做一次弱校验但不强制
        num = slot[4:]
        if num and f"slot{num}" not in container:
            logger.warning("Docker container name %s 未包含期望的 slot%s 片段，仍继续处理",
                           container, num)
        return container

    return None


def _read_proc_cmdline(pid: int) -> str:
    """读取 /proc/<pid>/cmdline 并以空格拼接为可读命令行；读取失败返回空串。"""
    try:
        with open(f"/proc/{pid}/cmdline", 'rb') as f:
            raw = f.read()
        # cmdline 各参数以 \0 分隔，末尾可能带 \0
        return ' '.join(p for p in raw.decode('utf-8', errors='replace').split('\0') if p)
    except (FileNotFoundError, ProcessLookupError, PermissionError, OSError):
        return ''


def _docker_top_pids(container: str) -> List[int]:
    """通过 `docker top <container> -eo pid,comm` 获取容器内进程在 host 命名空间的 PID 列表。

    docker top 返回的 PID 是 host（宿主机）命名空间的 PID，可直接用于 JobLens
    的进程监控，无需再做 PID namespace 转换。

    :param container: 容器名或容器 ID
    :return: host 命名空间下的 PID 列表；容器不存在或无进程则抛 RuntimeError
    """
    out = run(f"/usr/bin/docker top {shlex.quote(container)} -eo pid,comm", check=False)
    if not out:
        raise RuntimeError(f"docker top 未返回任何内容，容器可能不存在或已退出: {container}")

    pids: List[int] = []
    lines = out.splitlines()
    for line in lines:
        parts = line.split()
        if not parts:
            continue
        # 跳过表头行（首列不是数字，如 "PID  COMMAND"）
        if not parts[0].isdigit():
            continue
        pids.append(int(parts[0]))

    if not pids:
        raise RuntimeError(f"docker top 未解析到有效 PID，容器: {container}，原始输出: {out!r}")

    return sorted(set(pids))


def _cgroup2_mountpoint() -> str:
    """本机 cgroup v2 的挂载点；挂载信息不可读时退回 /sys/fs/cgroup。"""
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as f:
            for line in f:
                fields = line.split()
                # mountinfo: ... <mount point> ... - <fstype> <source> <options>
                if len(fields) >= 9 and fields[-3] == "cgroup2":
                    return fields[4]
    except OSError:
        pass
    return "/sys/fs/cgroup"


def _read_cgroup_path(pid: int) -> str:
    """返回进程所在 cgroup v2 的绝对路径；非 v2 或读不到返回空串。

    Trigger 已经知道作业的 starter 与成员 PID，把这条证据直接带给 core 比让它
    再从排序后的 PID 列表里猜 starter 更可靠。
    """
    if pid <= 0:
        return ""
    try:
        with open(f"/proc/{pid}/cgroup", "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
    except OSError:
        return ""
    for line in lines:
        if not line.startswith("0::"):
            continue
        relative = line[3:].strip()
        if not relative or relative == "/":
            return ""
        return os.path.join(_cgroup2_mountpoint(), relative.lstrip("/"))
    return ""


def find_slot_processes(slot: str) -> Tuple[int, List[int], str]:
    """返回 slot 对应作业的 (starter_pid, 成员 PID 列表, slot cgroup 路径)。

    cgroup 路径取自第一个成员 PID（不是 starter：starter 常驻守护进程的
    cgroup，读它得到的是整棵守护树）。读不到时返回空串，由 core 自行推导。
    """
    if not slot.startswith('slot'):
        raise ValueError("slot 名必须以 'slot' 开头")
    if slot == 'slot':
        raise ValueError("slot 名必须包含编号")

    ps = subprocess.run(
        ["/usr/bin/ps", "-ax", "-o", "pid=,comm=,args="],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if ps.returncode != 0:
        raise RuntimeError(f"ps 查询 condor_starter 失败: {ps.stderr.strip()}")

    slot_pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(slot)}(?![A-Za-z0-9_])")
    starter_pids: List[int] = []
    malformed_lines: List[str] = []
    for line in ps.stdout.splitlines():
        parts = line.split(None, 2)
        if len(parts) != 3:
            continue
        pid_text, comm, command = parts
        if comm != 'condor_starter' or not slot_pattern.search(command):
            continue
        if not pid_text.isdigit():
            malformed_lines.append(line)
            continue
        starter_pids.append(int(pid_text))

    if malformed_lines:
        raise RuntimeError(f"{slot} 对应的 condor_starter PID 非数字: {malformed_lines[0]}")
    if not starter_pids:
        raise RuntimeError(f"未找到 {slot} 对应的 condor_starter")
    if len(starter_pids) > 1:
        raise RuntimeError(f"{slot} 对应多个 condor_starter: {starter_pids}")
    starter_pid = starter_pids[0]

    # 优先探测 docker 作业：在 starter 进程树内查找 docker start 命令行
    container = _find_docker_container_by_slot(slot, starter_pid)
    if container:
        pids = _docker_top_pids(container)
        logger.info("Docker job pids via docker top: slot=%s, container=%s, pids_count=%d",
                     slot, container, len(pids))
        cgroup_path = _read_cgroup_path(pids[0]) if pids else ""
        return starter_pid, pids, cgroup_path

    # 回退：普通 condor 作业，取 starter 进程树的子进程
    tree = run(f"/usr/bin/pstree -pT {starter_pid}")
    all_pids = {int(x) for x in re.findall(r'\((\d+)\)', tree)}

    # 排除 condor_starter 自身，只返回实际作业子进程
    child_pids = sorted(all_pids - {starter_pid})

    if not child_pids:
        raise RuntimeError(f"slot {slot} 的 condor_starter 下未找到子进程")

    cgroup_path = _read_cgroup_path(child_pids[0])
    return starter_pid, child_pids, cgroup_path


def find_pids_by_slot(slot: str) -> List[int]:
    """返回 slot 对应作业的成员 PID 列表（保留原有调用面）。"""
    _, pids, _ = find_slot_processes(slot)
    return pids


def add_condorjob(data):
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        # 使用 mock 版本
        return mock_add_condorjob(data)
    
    """
    Add a condor job to the job registry.
    :param data: dict, job data
    """
    slot = data.get('slot')
    starter_pid, pids, cgroup_path = find_slot_processes(slot)
    logger.info("Condor job process discovery: slot=%s, starter=%s, pids_count=%d, cgroup=%s",
                slot, starter_pid, len(pids), cgroup_path or "<unavailable>")
    jobid = data.get('JobID')
    if not pids:
        raise RuntimeError(f"未找到 {slot} 对应的 condor_starter 进程")
    if not jobid:
        raise RuntimeError("JobID is required")
    
    # 构造sub_attr，优先使用请求中提供的，否则给默认值避免C++端抛异常。
    # 执行作用域证据（starter_pid / slots_cgroup_path）在这里直接带给 core：
    # 触发侧已经解析出 starter 与 cgroup，core 不必再从排序后的 PID 列表里猜。
    sub_attr = dict(data.get('sub_attr') or {})
    sub_attr.setdefault('cluster_id', 0)
    sub_attr.setdefault('proc_id', 0)
    if starter_pid > 0:
        sub_attr.setdefault('starter_pid', starter_pid)
    if cgroup_path:
        sub_attr.setdefault('slots_cgroup_path', cgroup_path)
    job_data = {
        "opt": "add",
        "type": "job.condor",
        "JobID": jobid,
        "JobPIDs": pids,
        "Lens": data.get('Lens', ['cpumem_collector', 'new_io_usage_collector', 'net_collector']),
        "sub_attr": sub_attr
    }
    logger.info("Condor job data constructed: JobID=%s, slot=%s, PIDs=%s, Lens=%s",
                 jobid, slot, pids[:5] if len(pids) > 5 else pids, job_data['Lens'])
    return job_opt(job_data)

def add_slurmjob(data):
    """
    Add a Slurm job to the job registry.
    :param data: dict, job data containing JobID
    """
    jobid = data.get('JobID')
    if not jobid:
        raise RuntimeError("JobID is required")
    
    # 获取 Slurm 作业对应的进程列表
    process_info_list = get_job_processes(str(jobid))
    if not process_info_list:
        raise RuntimeError(f"未找到 Slurm 作业 {jobid} 对应的进程")
    
    logger.info("Slurm job process discovery: JobID=%s, pids_count=%d", jobid, len(process_info_list))
    
    # 提取 pid 列表（process_info 格式: (node_id, pid, command)）
    pids = [int(info[1]) for info in process_info_list]
    
    # 构造sub_attr，优先使用请求中提供的，否则用JobID派生默认值避免C++端抛异常
    sub_attr = data.get('sub_attr')
    if sub_attr is None:
        sub_attr = {'job_id': jobid, 'step_id': 0}
        logger.debug("Slurm job sub_attr auto-filled: %s", sub_attr)
    
    job_data = {
        "opt": "add",
        "type": "job.slurm",
        "JobID": jobid,
        "JobPIDs": pids,
        "Lens": data.get('Lens', ['cpumem_collector', 'new_io_usage_collector', 'net_collector']),
        "sub_attr": sub_attr
    }
    logger.info("Slurm job data constructed: JobID=%s, PIDs=%s, Lens=%s, sub_attr=%s",
                 jobid, pids[:5] if len(pids) > 5 else pids, job_data['Lens'], sub_attr)
    return job_opt(job_data)

def get_joblens_version():    
    """
    调用 joblens 可执行文件获取 -v 输出，
    返回解析后的 dict：
    {
      'version': '0.0.9',
      'build_id': 'a51ccf2',
      'build_time_utc': datetime(2025,12,6,12,46,47,tzinfo=timezone.utc),
      'build_time_local': datetime(2025,12,6,20,46,47,tzinfo=...),
    }
    如果解析失败抛出 ValueError。
    """
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        # 使用 mock 版本
        return mock_get_joblens_version()
    
    # 1. 执行命令
    ver = run('JobLens -v')
    if not ver:
        ver = run(bin_path + ' -v')               # 例如返回 'v0.0.9 build-a51ccf2 (2025-12-06T12:46:47Z)'
        if not ver:
            raise ValueError("未获取到版本字符串")


    # 2. 正则解析
    m = re.search(r'v(\S+).*?build-(\S+).*?\(([\dT:Z-]+)\)', ver.strip())
    if not m:
        raise ValueError(f"版本字符串格式无法识别：{ver!r}")
    version, build_id, utc_str = m.groups()

    # 3. UTC 时间 -> datetime
    try:
        utc_dt = datetime.strptime(utc_str, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except Exception as e:
        raise ValueError("build 时间格式错误") from e

    # 4. 本地时区
    local_dt = utc_dt.astimezone()

    return {
        'version': version,
        'build_id': build_id,
        'build_time_utc': utc_dt.strftime('%Y-%m-%d %H:%M:%S %Z'),
        'build_time_local': local_dt.strftime('%Y-%m-%d %H:%M:%S %Z'),
    }


def _prometheus_escape_label(value: str) -> str:
    return str(value).replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')


def _prometheus_escape_help(value: str) -> str:
    return str(value).replace('\\', '\\\\').replace('\n', '\\n')


def _format_generic_metrics(metrics: list) -> str:
    """Format the generic MetricBatch JSON emitted by the core."""
    families = {}
    for sample in metrics:
        name = sample.get("name")
        if not name:
            continue
        families.setdefault(name, []).append(sample)

    lines = []
    for name, samples in families.items():
        first = samples[0]
        help_text = first.get("help", "")
        if help_text:
            lines.append(f"# HELP {name} {_prometheus_escape_help(help_text)}")
        metric_type = first.get("type", "gauge")
        lines.append(f"# TYPE {name} {metric_type}")
        for sample in samples:
            labels = sample.get("labels") or {}
            label_text = ",".join(
                f'{key}="{_prometheus_escape_label(labels[key])}"'
                for key in sorted(labels)
            )
            value = sample.get("value", 0)
            if isinstance(value, float):
                value = format(value, ".17g")
            if label_text:
                lines.append(f"{name}{{{label_text}}} {value}")
            else:
                lines.append(f"{name} {value}")
        lines.append("")
    return "\n".join(lines)


def _format_legacy_metrics(jobs: dict) -> str:
    """Format the pre-MetricBatch JSON schema; kept during rolling upgrades."""
    lines = []
    types_written = set()

    def write_type(metric: str, desc: str):
        if metric not in types_written:
            lines.append(f"# HELP {metric} {desc}")
            lines.append(f"# TYPE {metric} gauge")
            types_written.add(metric)

    for jobid_str, job_body in jobs.items():
        jobid = job_body["JobID"]
        group = job_body.get("group", "")
        for proc in job_body["process_state"]:
            # 构造标签串（group = 原始计费组原值，可能为空）
            labels = (
                f'jobid="{jobid}",'
                f'pid="{proc["pid"]}",'
                f'name="{_prometheus_escape_label(proc["name"])}",'
                f'group="{_prometheus_escape_label(group)}"'
            )

            write_type("job_cpu_usage_percent", "Per-process CPU usage percent")
            lines.append(f'job_cpu_usage_percent{{{labels}}} {proc["cpu_usage_percent"]}')

            write_type("job_mem_rss_kb", "Per-process RSS memory in KB")
            lines.append(f'job_mem_rss_kb{{{labels}}} {proc["mem_rss_kb"]}')

            # 2.1 内存 PSS（比例集大小）：共享页按进程数均摊，跨进程求和不会重复计数。
            #     缺失（未开启 PSS 或内核不支持）时输出 -1，此处跳过而不上报假数据。
            pss_kb = proc.get("mem_pss_kb", -1)
            if pss_kb is not None and int(pss_kb) >= 0:
                write_type("job_mem_pss_kb", "Per-process proportional set size in KB")
                lines.append(f'job_mem_pss_kb{{{labels}}} {pss_kb}')

            # 3. 内存占比
            write_type("job_mem_usage_percent", "Per-process memory usage percent")
            lines.append(f'job_mem_usage_percent{{{labels}}} {proc["mem_usage_percent"]}')

            write_type("job_io_read_bytes_total", "Total bytes read from disk")
            lines.append(f'job_io_read_bytes_total{{{labels}}} {proc["io_read_bytes_total"]}')

            write_type("job_io_write_bytes_total", "Total bytes written to disk")
            lines.append(f'job_io_write_bytes_total{{{labels}}} {proc["io_write_bytes_total"]}')

            write_type("job_net_recv_bytes_total", "Total bytes received via network")
            lines.append(f'job_net_recv_bytes_total{{{labels}}} {proc["net_recv_bytes_total"]}')

            write_type("job_net_sent_bytes_total", "Total bytes sent via network")
            lines.append(f'job_net_sent_bytes_total{{{labels}}} {proc["net_sent_bytes_total"]}')

            write_type("job_threads_count", "Number of threads")
            lines.append(f'job_threads_count{{{labels}}} {proc["threads_cnt"]}')

            lines.append("")

    return "\n".join(lines)


def joblens_format_metrics(jobs: dict) -> str:
    if 'USE_MOCK_TOOLS' in globals() and USE_MOCK_TOOLS:
        return mock_joblens_format_metrics(jobs)
    if isinstance(jobs, dict) and isinstance(jobs.get("metrics"), list):
        return _format_generic_metrics(jobs["metrics"])
    return _format_legacy_metrics(jobs)

_RESTART_LOCK = threading.Lock()
_last_restart_at = 0.0


def _restart_debounce_seconds() -> float:
    try:
        return max(0.0, float(os.environ.get("JOBLENS_RESTART_DEBOUNCE_SECONDS", "10")))
    except ValueError:
        return 10.0


def restart_joblens() -> bool:
    """重启 joblens core，带去抖与审计日志。

    配置变更、etcd 推送或未授权的重复调用都可能触发重启；没有去抖时，
    短时间内多次变更会把监控进程反复拉起。去抖窗口内第二次起只记录并返回 False。
    """
    global _last_restart_at

    now = time.monotonic()
    cooldown = _restart_debounce_seconds()
    with _RESTART_LOCK:
        if _last_restart_at and now - _last_restart_at < cooldown:
            logger.warning(
                "restart_joblens: skipped, debounced (last attempt %.1fs ago, window %.1fs)",
                now - _last_restart_at, cooldown,
            )
            return False
        _last_restart_at = now

    try:
        active, sub = systemd_status('joblens')
    except RuntimeError:
        logger.exception("restart_joblens: failed to query joblens systemd status")
        return False
    if not (active == "active" and sub == "running"):
        logger.warning("restart_joblens: joblens is not running (active=%s, sub=%s), skip", active, sub)
        return False
    try:
        logger.warning("restart_joblens: restarting joblens core")
        run('/usr/bin/systemctl restart joblens')
        return True
    except Exception:
        logger.exception("restart_joblens: restart failed")
        return False

def run_command(cmd) -> Optional[str]:
    """执行命令（argv 列表或可安全拆分的字符串）并返回输出，不经过 shell。"""
    try:
        result = subprocess.run(
            _to_argv(cmd),
            capture_output=True,
            text=True,
            timeout=30
        )
        return result.stdout.strip() if result.returncode == 0 else None
    except Exception as e:
        print(f"命令执行错误: {e}")
        return None


def get_job_nodes(job_id: str) -> List[str]:
    """
    功能1: 给定 JobID 返回对应的 NodeID 列表
    
    实现逻辑:
    1. 优先使用 squeue (适用于运行中的作业)
    2. 回退到 scontrol (适用于已完成/运行中的作业)
    3. 解析 NodeList 格式 (处理 node[01-05],node07 这种压缩格式)
    """
    # 方法1: 使用 squeue 查询运行中作业的节点 (最轻量)
    output = run_command(["squeue", "-j", str(job_id), "-h", "-o", "%N"])
    
    if output:
        return _expand_nodelist(output)
    
    # 方法2: 使用 scontrol 查询 (适用于已完成作业)
    output = run_command(["scontrol", "show", "job", str(job_id)])
    
    if output:
        # 从多行输出中提取 NodeList=xxx
        match = re.search(r'NodeList=(\S+)', output)
        if match:
            return _expand_nodelist(match.group(1))
    
    return []


def _expand_nodelist(nodelist_str: str) -> List[str]:
    """
    展开 Slurm 的节点列表格式
    例如: "node[01-03],node05" -> ["node01", "node02", "node03", "node05"]
    """
    if not nodelist_str or nodelist_str == "(null)":
        return []
    
    nodes = []
    # 匹配模式: prefix[start-end] 或 prefix[start,end,start-end]
    pattern = r'([^,\[]+)\[([^\]]+)\]'
    
    def expand_range(prefix, range_str):
        """展开单个范围字符串"""
        result = []
        for part in range_str.split(','):
            if '-' in part:
                start, end = part.split('-')
                width = len(start)  # 保持前导零
                for i in range(int(start), int(end) + 1):
                    result.append(f"{prefix}{str(i).zfill(width)}")
            else:
                result.append(f"{prefix}{part}")
        return result
    
    # 处理压缩格式
    pos = 0
    while pos < len(nodelist_str):
        match = re.search(pattern, nodelist_str[pos:])
        if not match:
            # 普通节点名，直接分割
            remaining = nodelist_str[pos:].split(',')
            nodes.extend([n.strip() for n in remaining if n.strip()])
            break
        
        # 添加匹配前的普通节点
        if match.start() > 0:
            prefix_nodes = nodelist_str[pos:pos+match.start()].split(',')
            nodes.extend([n.strip() for n in prefix_nodes if n.strip()])
        
        # 展开范围
        prefix, ranges = match.groups()
        nodes.extend(expand_range(prefix, ranges))
        pos += match.end()
    
    return list(set(nodes))  # 去重


def get_job_processes(job_id: str) -> List[Tuple[str, str, str]]:
    """
    功能2: 给定 JobID 返回该作业下的进程信息
    
    返回: [(node_id, pid, command), ...]
    
    实现逻辑 (按优先级):
    1. sstat: 适用于运行中的作业，直接查询 PID (需要权限)
    2. scontrol listpids: Slurm 内置的 PID 查询 (部分版本支持)
    """
    pids = []
    
    # 方法1: 使用 sstat 查询 (仅运行中作业，且需要适当权限)
    output = run_command(["sstat", "-j", f"{job_id}.0", "--format=PID", "-h", "-n"])
    if output:
        for line in output.split('\n'):
            pid = line.strip()
            if pid and pid.isdigit():
                pids.append(("sstat-query", pid, "unknown"))
        if pids:
            return pids
    
    # 方法2: 使用 scontrol listpids (如果 Slurm 配置支持)
    output = run_command(["scontrol", "listpids", str(job_id)])
    if output and "PID" in output:
        lines = output.split('\n')
        header = lines[0].split()
        step_column = header.index("STEPID") if "STEPID" in header else 1
        for line in lines[1:]:  # 跳过表头
            cols = line.split()
            if len(cols) > step_column and cols[0].isdigit():
                pid, step_id = cols[0], cols[step_column]
                pids.append(("scontrol-query", pid, f"step:{step_id}"))
        if pids:
            return pids
    
    # 方法3: 到计算节点上查找 (通用方法)
    nodes = get_job_nodes(job_id)
    if not nodes:
        return []

    job_step_pattern = re.compile(rf'slurmstepd:\s+\[{re.escape(str(job_id))}\.[^\]]+\](?:\s|$)')
    for node in nodes:
        # 查找 slurmstepd 进程 (它是所有作业进程的父进程/管理进程)
        # 然后通过 /proc/<pid>/status 的 PPid 找到其子进程
        output = run_command(["ps", "-eo", "pid,ppid,comm,args"])
        
        if not output:
            continue
            
        # 解析 slurmstepd 行，找到对应 job_id 的进程
        slurm_pids = []
        for line in output.split('\n'):
            parts = line.split(None, 3)
            if (len(parts) == 4 and parts[0].isdigit() and
                    parts[2] == 'slurmstepd' and job_step_pattern.match(parts[3])):
                pid = parts[0]
                # slurmstepd 命令行通常包含 job_id 和 step_id
                slurm_pids.append(pid)
                pids.append((node, pid, "slurmstepd"))
        
        # 查找这些 slurmstepd 的子进程 (实际的作业进程)
        for slurm_pid in slurm_pids:
            # 查找 PPID 匹配 slurmstepd 的进程
            child_output = run_command(["ps", "--ppid", str(slurm_pid), "-o", "pid,comm"])
            if child_output:
                for line in child_output.split('\n')[1:]:  # 跳过标题
                    parts = line.split()
                    if parts:
                        child_pid = parts[0]
                        cmd_name = parts[1] if len(parts) > 1 else "unknown"
                        pids.append((node, child_pid, cmd_name))
    
    return pids


# ==================== 作业列表 / 采集控制 RPC ====================
# Trigger 只校验并转发，
# 不分配、不推导内部 ID，也不在 Core 不可用时伪造响应。

CORE_RPC_TIMEOUT_DEFAULT = 5.0
RPC_SOCKET_DEFAULT = '/var/JobLens/rpc.sock'


def _rpc_endpoint() -> Tuple[str, float]:
    """从 lens_config 读取 RPC socket 路径与超时，与 job_opt 的配置来源保持一致。"""
    lens_cfg = config.get('lens_config', {}) if isinstance(config, dict) else {}
    socket_path = lens_cfg.get('rpc_socket_path') or RPC_SOCKET_DEFAULT
    timeout = float(lens_cfg.get('rpc_timeout', CORE_RPC_TIMEOUT_DEFAULT))
    return socket_path, timeout


def call_core_rpc(method: str, params=None, rpc_client=None, *, deadline=None):
    """调用 Core 的作业/采集控制 RPC 方法。

    优先使用 register_routes 注入的 rpc_client；Trigger 启动时 Core 未就绪
    （rpc_client 为 None）则按 lens_config 现建客户端，语义与 job_opt 一致。
    测试通过替换本函数来 mock Core。
    """
    client = rpc_client
    if client is None:
        socket_path, timeout = _rpc_endpoint()
        client = RPCClient(socket_path, timeout)
    args = params if params is not None else {}
    if deadline is not None:
        return client.call(method, args, deadline=deadline)
    return client.call(method, args)
