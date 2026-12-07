"""JobLens integration test utility functions."""

# ── 1. stdlib imports ──────────────────────────────────────────────────
import io
import importlib
import json
import os
import re
import signal
import shlex
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Union

# ── 2. 路径常量 ─────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent
INTEGRATION_ROOT = Path(__file__).resolve().parent.parent


# ── 3. 运行时预设环境加载 (必须在第三方 import 之前，确保 fast-fail 先于 ModuleNotFoundError) ──

def _load_preset_env() -> Dict[str, Any]:
    """从 tests/integration/.runtime/preset_env.json 加载预设环境配置。

    在模块导入时调用，确保所有常量在使用前已初始化。
    文件不存在或 JSON 解析失败时立即退出，不提供硬编码回退。

    Returns:
        解析并验证后的预设环境字典。

    Raises:
        SystemExit: 当环境文件不存在、JSON 解析失败或缺少必要字段时。
    """
    preset_path = INTEGRATION_ROOT / ".runtime" / "preset_env.json"

    if not preset_path.is_file():
        print(
            "FATAL: tests/integration/.runtime/preset_env.json 未找到。"
            "请先运行 run_preset.py",
            file=sys.stderr,
        )
        sys.exit(1)

    try:
        with open(preset_path, "r", encoding="utf-8") as f:
            preset = json.load(f)
    except json.JSONDecodeError as e:
        print(
            f"FATAL: tests/integration/.runtime/preset_env.json JSON 解析失败: {e}",
            file=sys.stderr,
        )
        sys.exit(1)

    # 验证顶层必要字段
    required_fields = [
        "preset_name", "controller", "worker",
        "trigger_url", "schedulers",
    ]
    for field in required_fields:
        if field not in preset:
            print(
                f"FATAL: tests/integration/.runtime/preset_env.json 缺少必要字段: {field}",
                file=sys.stderr,
            )
            sys.exit(1)

    # 验证 controller/worker 嵌套字段
    for role in ("controller", "worker"):
        role_data = preset.get(role, {})
        for subfield in ("host", "ip"):
            if subfield not in role_data:
                print(
                    f"FATAL: tests/integration/.runtime/preset_env.json "
                    f"{role} 缺少必要字段: {subfield}",
                    file=sys.stderr,
                )
                sys.exit(1)

    return preset


# 模块级执行：立即加载并校验环境文件
_preset = _load_preset_env()


# ── 4. 主机常量 (从 .runtime/preset_env.json 加载) ────────────────────────

PRESET_NAME = _preset["preset_name"]
CAPTURE_CASES = _preset.get("capture_cases", [])

CONTROLLER_HOST = _preset["controller"]["host"]
WORKER_HOST = _preset["worker"]["host"]
CONTROLLER_IP = _preset["controller"]["ip"]
WORKER_IP = _preset["worker"]["ip"]

TRIGGER_BASE_URL = _preset["trigger_url"]

# 从 trigger_url 提取端口号，保持与 TRIGGER_BASE_URL 一致
_parts = TRIGGER_BASE_URL.rsplit(":", 1)
if len(_parts) == 2 and _parts[1].isdigit():
    TRIGGER_PORT = int(_parts[1])
else:
    print(
        f"FATAL: trigger_url 格式无效，无法提取端口号: {TRIGGER_BASE_URL}",
        file=sys.stderr,
    )
    sys.exit(1)

JOBLENS_OUTPUT_LOG = "/var/log/joblens/output.log"
JOBLENS_DB_PATH = "/var/JobLens/job.db"
JOBLENS_LOCK_PATH = "/var/JobLens/JobLens.lock"


# ── 5. 第三方 imports (必须在 fast-fail 路径之后) ────────────────────────
import requests          # noqa: E402
from fabric.runners import Remote as FabricRemote  # noqa: E402


# ── 6. RemoteClient ────────────────────────────────────────────────────

class IncompleteRemoteResult(RuntimeError):
    """The SSH command did not provide a trustworthy remote exit status."""


class _PhaseRemote(FabricRemote):
    """Recalculate the timer only after Fabric's session/exec handshake."""

    def kill(self) -> None:
        # Closing the channel can wake the readers before the timer thread exits.
        self._timeout_started = True
        super().kill()

    @property
    def timed_out(self) -> bool:
        return getattr(self, "_timeout_started", False) or super().timed_out

    def start_timer(self, timeout: float) -> None:
        self._timeout_started = False
        current = _phase_remaining()
        if current is not None:
            phase, remaining, _ = current
            active_alarm = signal.getitimer(signal.ITIMER_REAL)[0]
            if active_alarm:
                remaining = min(remaining, active_alarm)
            if remaining <= 0:
                raise PhaseTimeout(f"{phase} timed out before SSH command timer")
            budget = max(remaining * 0.5, remaining - min(0.1, remaining * 0.5))
            self._phase_limited = timeout is None or timeout > budget
            timeout = min(timeout, budget) if timeout is not None else budget
            self.opts["timeout"] = timeout
        super().start_timer(timeout)

    def run(self, command: str, **kwargs: Any) -> Any:
        try:
            return super().run(command, **kwargs)
        except importlib.import_module("invoke.exceptions").CommandTimedOut as exc:
            if getattr(self, "_phase_limited", False):
                raise PhaseTimeout("remote command exhausted remaining phase budget") from exc
            raise


def _require_remote_result(result: Any) -> Any:
    status = getattr(result, "exited", None)
    if type(status) is not int or not 0 <= status <= 255:
        raise IncompleteRemoteResult("remote command did not return a valid exit status")
    return result

class RemoteClient:
    """基于 fabric.Connection 的远程主机操作封装，通过 SSH config 解析 Vagrant 连接.

    前置条件：CI/workflow 需在执行 pytest 前运行:
        vagrant ssh-config <host> >> ~/.ssh/config
    """

    def __init__(self, host: str, **kwargs: Any) -> None:
        fabric = importlib.import_module("fabric")
        connection_cls = fabric.Connection
        ssh_config = os.environ.get("JOBLENS_TEST_SSH_CONFIG")
        if ssh_config and "config" not in kwargs:
            kwargs["config"] = fabric.Config(runtime_ssh_path=ssh_config)
        self._conn = connection_cls(host, **kwargs)
        # Per connection only: preserve existing credentials, SSH config and sudo policy.
        self._conn.config.runners.remote = _PhaseRemote

    def run(self, command: str, **kwargs: Any) -> Any:
        """在远程主机上运行命令."""
        return self._execute("run", command, kwargs)

    def sudo(self, command: str, **kwargs: Any) -> Any:
        """在远程主机上以 root 运行命令."""
        return self._execute("sudo", command, kwargs)

    def _execute(self, method: str, command: str, kwargs: Dict[str, Any]) -> Any:
        """Clamp Invoke's own timer to the current phase and reserve cleanup time."""
        current = _phase_remaining()
        if current is not None:
            phase, remaining, phase_deadline_at = current
            active_alarm = signal.getitimer(signal.ITIMER_REAL)[0]
            if active_alarm:
                remaining = min(remaining, active_alarm)
                phase_deadline_at = min(phase_deadline_at, time.monotonic() + active_alarm)
            if remaining <= 0:
                raise PhaseTimeout(f"{phase} timed out before remote command")
            requested = kwargs.get("timeout")
            budget = max(remaining * 0.5, remaining - min(0.1, remaining * 0.5))
            kwargs["timeout"] = min(float(requested), budget) if requested is not None else budget
        try:
            result = getattr(self._conn, method)(command, **kwargs)
            if isinstance(self._conn, importlib.import_module("fabric").Connection):
                _require_remote_result(result)
            return result
        except importlib.import_module("invoke.exceptions").CommandTimedOut as exc:
            if current is None or (requested is not None and float(requested) <= budget
                                   and time.monotonic() < phase_deadline_at):
                raise
            wait = phase_deadline_at - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            raise PhaseTimeout(f"{phase} remote command exceeded phase deadline") from exc

    def read_text(self, path: str) -> str:
        """读取远程文本文件内容."""
        result = self.run(f"cat {shlex.quote(path)}", hide=True)
        return result.stdout

    def put(self, local_path: str, remote_path: str) -> Any:
        """上传本地文件到远程主机."""
        return self._conn.put(local_path, remote_path)

    def close(self) -> None:
        """关闭 SSH 连接."""
        self._conn.close()


def sudo_shell(worker: RemoteClient, script: str, **kwargs: Any) -> Any:
    """Run every clause of a compound command inside the privileged shell."""
    return worker.sudo(f"sh -c {shlex.quote(script)}", **kwargs)


# ── 7. JobLensAPI ──────────────────────────────────────────────────────

class JobLensAPI:
    """JobLens Trigger REST API 封装，默认指向 worker VM.

    Trigger 默认开启鉴权；从环境变量读取 Bearer token，方便在安全加固版本上
    跑同一套回归。未设置时保持无鉴权（旧版本/本地调试）。
    """

    def __init__(self, base_url: str = TRIGGER_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")
        self._session = requests.Session()
        token = os.environ.get("JOBLENS_TRIGGER_TOKEN", "").strip()
        if token:
            self._session.headers["Authorization"] = f"Bearer {token}"

    def get(self, path: str, **kwargs: Any) -> requests.Response:
        """通用 GET 请求."""
        kwargs.setdefault("timeout", 5)
        return self._session.get(f"{self.base_url}{path}", **kwargs)

    def post_json(
        self, path: str, payload: Dict[str, Any], **kwargs: Any,
    ) -> requests.Response:
        kwargs.setdefault("timeout", 5)
        return self._session.post(f"{self.base_url}{path}", json=payload, **kwargs)

    def put_json(self, path: str, payload: Dict[str, Any], **kwargs: Any) -> requests.Response:
        kwargs.setdefault("timeout", 5)
        return self._session.put(f"{self.base_url}{path}", json=payload, **kwargs)

    def delete(self, path: str, **kwargs: Any) -> requests.Response:
        kwargs.setdefault("timeout", 5)
        return self._session.delete(f"{self.base_url}{path}", **kwargs)

    def health_check(self) -> requests.Response:
        """GET /joblens/healthy — JobLens systemd 健康状态."""
        return self.get("/joblens/healthy")

    def rpc_health(self) -> requests.Response:
        """GET /joblens/rpc/health — RPC 健康检查含延迟."""
        return self.get("/joblens/rpc/health")

    def trigger_health(self) -> requests.Response:
        """GET /trigger/health — Trigger 组件健康详情."""
        return self.get("/trigger/health")

    def jobs_count(self) -> requests.Response:
        """GET /joblens/jobs/count — 已注册作业数量."""
        return self.get("/joblens/jobs/count")

    def jobs(self) -> requests.Response:
        """GET /joblens/jobs — 已注册作业列表."""
        return self.get("/joblens/jobs")

    def add_condor_job(
        self, cluster_id: int, proc_id: int = 0, slot: str = "slot1",
    ) -> requests.Response:
        return self.post_json(
            "/joblens/condor_job",
            {
                "opt": "add",
                "JobID": cluster_id,
                "slot": slot,
                "Lens": ["cpumem_collector"],
                "sub_attr": {"cluster_id": cluster_id, "proc_id": proc_id},
            },
        )

    def add_slurm_job(self, job_id: int) -> requests.Response:
        return self.post_json(
            "/joblens/slurm_job",
            {
                "opt": "add",
                "JobID": job_id,
                "Lens": ["cpumem_collector"],
                "sub_attr": {"job_id": job_id, "step_id": 0},
            },
        )

    def remove_slurm_job(self, job_id: int) -> requests.Response:
        return self.post_json(
            "/joblens/job",
            {
                "opt": "remove",
                "type": "job.slurm",
                "JobID": job_id,
                "sub_attr": {"job_id": job_id, "step_id": 0},
            },
        )

    def job_detail(self, job_id: int) -> requests.Response:
        """GET /joblens/jobs/{job_id} — 指定作业详情."""
        return self.get(f"/joblens/jobs/{job_id}")

    def rpc_functions(self) -> requests.Response:
        """GET /joblens/rpc/functions — 可用 RPC 方法列表."""
        return self.get("/joblens/rpc/functions")

    def collector_perf(self) -> requests.Response:
        """GET /joblens/collectors/perf — 采集器性能统计."""
        return self.get("/joblens/collectors/perf")

    def writer_info(self, writer_name: str) -> requests.Response:
        """GET /joblens/writers/{writer_name}/info — writer 基本信息."""
        return self.get(f"/joblens/writers/{writer_name}/info")

    def writer_perf(self) -> requests.Response:
        """GET /joblens/writers/perf — writer 性能统计."""
        return self.get("/joblens/writers/perf")


# ── 8. retry_with_backoff ──────────────────────────────────────────────

class RetryTimeoutError(TimeoutError):
    """重试超时错误，附带最后一次捕获的异常用于诊断."""

    def __init__(
        self, timeout: float, last_exception: Optional[Exception] = None
    ) -> None:
        self.last_exception = last_exception
        super().__init__(
            f"重试超时 ({timeout:.1f}s)，最后一次异常: {last_exception}"
        )


def retry_with_backoff(
    func: Callable[[], Any],
    timeout: float = 30.0,
    initial: float = 0.5,
    max_wait: float = 10.0,
) -> Any:
    """指数退避重试执行 func，超时抛出 RetryTimeoutError.

    Args:
        func: 每次重试调用的无参函数.
        timeout: 总超时时间(秒).
        initial: 初始等待时间(秒).
        max_wait: 最大单次等待时间(秒).
    """
    deadline = time.monotonic() + timeout
    wait = initial
    last_exc: Optional[Exception] = None

    while True:
        try:
            return func()
        except Exception as e:
            last_exc = e
            if time.monotonic() + wait > deadline:
                raise RetryTimeoutError(timeout, last_exc) from e
            time.sleep(wait)
            wait = min(wait * 2, max_wait)


# ── 9. parse_jsonl ─────────────────────────────────────────────────────

def parse_jsonl(path_or_text: Union[str, Path]) -> List[Dict[str, Any]]:
    """解析 JSONL 文件路径或原始 JSONL 文本.

    跳过空行，对无效 JSON 行抛出带行号的 ValueError.
    """
    if isinstance(path_or_text, Path):
        raw = path_or_text.read_text()
    elif os.path.isfile(str(path_or_text)):
        raw = Path(path_or_text).read_text()
    else:
        raw = str(path_or_text)

    records: List[Dict[str, Any]] = []
    for lineno, line in enumerate(raw.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            records.append(json.loads(stripped))
        except json.JSONDecodeError as e:
            raise ValueError(f"JSONL 第 {lineno} 行 JSON 无效: {e}") from e
    return records


def sample_progress(records: List[Dict[str, Any]], job_id: int, pid: int,
                    start_ticks: int, *, missing=AssertionError) -> List[tuple[int, int]]:
    """Require two distinct, advancing CPU samples for exactly this process generation."""
    samples = []
    for record in records:
        if str(record.get("_job_id")) != str(job_id):
            continue
        for process in record.get("process_data", []):
            if process.get("pid") == pid and process.get("starttime") == start_ticks:
                samples.append((int(record["_timestamp"]), int(process["utime"]) + int(process["stime"])))
    samples.sort()
    if not any(t2 > t1 and cpu2 > cpu1 for t1, cpu1 in samples for t2, cpu2 in samples):
        raise missing(f"sample progress missing for JobID={job_id}, pid={pid}, start_ticks={start_ticks}: {samples}")
    return samples


def exact_job_record(records: List[Dict[str, Any]], identity: Dict[str, str]) -> Optional[Dict[str, Any]]:
    """Select one full scheduler identity, never a partial same-type match."""
    matches = [row for row in records if all(str(row.get(key, "")) == str(value)
                                              for key, value in identity.items())]
    assert len(matches) <= 1, f"ambiguous scheduler identity: {identity}"
    return matches[0] if matches else None


def read_sample_increment(worker: RemoteClient, offset: int) -> tuple[int, List[Dict[str, Any]]]:
    """Read bytes after an absolute offset; missing/unreadable files are errors."""
    program = ("import json,os,sys; p=sys.argv[1]; n=int(sys.argv[2]); "
               "f=open(p,'rb'); f.seek(0,2); size=f.tell(); f.seek(n); "
               "data=f.read(); print(json.dumps({'size':size,'data':data.decode('utf-8')}))")
    result = worker.sudo(f"python3 -c {shlex.quote(program)} {shlex.quote(JOBLENS_OUTPUT_LOG)} {offset}",
                         hide=True, timeout=10)
    payload = json.loads(result.stdout)
    size = int(payload["size"])
    assert size >= offset, f"FileWriter output truncated: {size} < {offset}"
    # Leave a partial trailing line for the next read.
    data = payload["data"]
    assert len(data.encode("utf-8")) == size - offset, "incomplete FileWriter read"
    complete = data.rsplit("\n", 1)[0] + "\n" if "\n" in data else ""
    consumed = len(complete.encode("utf-8"))
    return offset + consumed, parse_jsonl(complete)


# ── 10. validate_json_schema ───────────────────────────────────────────

def validate_json_schema(
    data: Dict[str, Any], required_fields: List[str]
) -> List[str]:
    """验证 data 包含 required_fields 中的所有点分路径字段.

    例如 required_fields=["job_info.pids"] 会检查 data["job_info"]["pids"] 是否存在.
    返回缺失字段名称列表 (非 pytest 断言).
    """
    missing: List[str] = []
    for field in required_fields:
        parts = field.split(".")
        current: Any = data
        found = True
        for part in parts:
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                found = False
                break
        if not found:
            missing.append(field)
    return missing


# ── 11. 作业提交工具 (供测试用例共享) ────────────────────────────────────

def submit_condor_job(
    controller: RemoteClient, sleep_seconds: int = 60
) -> str:
    """在 controller 节点上通过 condor_submit 提交最小 HTCondor sleep 作业，返回 ClusterId.

    condor_submit 必须在 scheduler 节点 (controller VM, 192.168.56.10) 上执行，
    因为只有 controller 运行了 condor_schedd 守护进程。
    """
    submit_text = f"""executable = /usr/bin/sleep
arguments = {sleep_seconds}
output = /tmp/condor_test.out
error  = /tmp/condor_test.err
log    = /tmp/condor_test.log
"""
    requirements = os.environ.get("JOBLENS_TEST_CONDOR_REQUIREMENTS", "").strip()
    if requirements:
        submit_text += f"requirements = {requirements}\n"
    submit_text += "queue\n"
    controller.sudo("cat > /tmp/test_job.sub", in_stream=io.StringIO(submit_text))
    controller.sudo("chmod 644 /tmp/test_job.sub")
    submit_cmd = "condor_submit /tmp/test_job.sub"
    submit_user = os.environ.get("JOBLENS_TEST_CONDOR_USER", "").strip()
    if submit_user:
        submit_cmd = f"su - {shlex.quote(submit_user)} -c {shlex.quote(submit_cmd)}"
    pending = _pending_submission("condor")
    result = controller.run(submit_cmd, hide=True)
    if not result.ok:
        return "unknown"
    for line in result.stdout.splitlines():
        match = re.search(r"submitted to cluster\s+([1-9]\d*)\.?\s*$", line, re.IGNORECASE)
        if match:
            job_id = match.group(1)
            OWNED_CONDOR_JOBS.add(job_id)
            PENDING_SUBMISSIONS.remove(pending)
            return job_id
    return "unknown"


def submit_slurm_job(
    controller: RemoteClient, sleep_seconds: int = 180,
) -> str:
    """在 controller 节点上通过 sbatch 提交最小 Slurm 作业，返回 JobID.

    sbatch 必须在 Slurm 控制器节点 (controller VM, 192.168.56.10) 上执行，
    因为只有 controller 运行了 slurmctld 守护进程。
    """
    pending = _pending_submission("slurm")
    result = controller.run(
        f"sbatch --wrap='sleep {sleep_seconds}' --output=/tmp/slurm_test.out",
        hide=True,
    )
    if not result.ok:
        return "unknown"
    for line in result.stdout.splitlines():
        match = re.fullmatch(r"\s*Submitted batch job\s+([1-9]\d*)\s*", line)
        if match:
            job_id = match.group(1)
            OWNED_SLURM_JOBS.add(job_id)
            PENDING_SUBMISSIONS.remove(pending)
            return job_id
    return "unknown"


OWNED_CONDOR_JOBS: set[str] = set()
OWNED_SLURM_JOBS: set[str] = set()
OWNED_WORKLOAD_PATHS: set[str] = set()
OWNED_FLAMEGRAPH_PATHS: set[str] = set()
OWNED_SUBMISSION_PATHS: set[str] = set()
PENDING_SUBMISSIONS: set[tuple[str, str]] = set()


def _pending_submission(scheduler: str) -> tuple[str, str]:
    """Keep each ambiguous submit until its exact scheduler ID is recorded."""
    pending = (scheduler, uuid.uuid4().hex)
    PENDING_SUBMISSIONS.add(pending)
    return pending


@dataclass
class GateWorkload:
    scheduler: str
    native_id: str
    evidence_path: str
    identity: Dict[str, str]
    parent: Dict[str, int]
    worker: Dict[str, int]
    slot: str = ""


def _checked_json(response: requests.Response, phase: str) -> Dict[str, Any]:
    assert response.status_code == 200, f"{phase}: HTTP {response.status_code}: {response.text[:300]}"
    return response.json()


class PhaseTimeout(Exception):
    pass


class PhaseNotReady(Exception):
    """The observation is valid but incomplete; carry its evidence to the deadline."""


class GateWorkloadStartupError(Exception):
    """A submitted workload failed before it could publish live identities."""


_PHASES = threading.local()


def _phase_remaining() -> Optional[tuple[str, float, float]]:
    stack = getattr(_PHASES, "stack", [])
    if not stack:
        return None
    phase, deadline = min(stack, key=lambda item: item[1])
    return phase, deadline - time.monotonic(), deadline


@contextmanager
def phase_deadline(phase: str, timeout: float):
    stack = getattr(_PHASES, "stack", None)
    if stack is None:
        stack = _PHASES.stack = []
    stack.append((phase, time.monotonic() + timeout))
    try:
        with _signal_phase_deadline(phase, timeout):
            yield
    finally:
        stack.pop()


@contextmanager
def _signal_phase_deadline(phase: str, timeout: float):
    """Bound even an individual blocked SSH/request operation in this phase."""
    started = time.monotonic()
    deadline = started + timeout
    fired = False
    def expired(signum: int, frame: Any) -> None:
        nonlocal fired
        fired = True
        raise PhaseTimeout(f"{phase} timed out after {timeout}s")
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    if previous_timer[0] and previous_timer[0] <= timeout:
        # The outer phase already enforces the tighter deadline; do not replace
        # its timer or consume its timeout during restoration.
        outer_deadline = started + previous_timer[0]
        try:
            yield
        except BaseException as exc:
            if (time.monotonic() >= outer_deadline and not isinstance(exc, (KeyboardInterrupt, SystemExit, PhaseTimeout))
                    and callable(previous_handler)):
                previous_handler(signal.SIGALRM, None)
            if time.monotonic() >= deadline and not isinstance(exc, (KeyboardInterrupt, SystemExit, PhaseTimeout)):
                raise PhaseTimeout(f"{phase} timed out after {timeout}s") from exc
            raise
        if time.monotonic() >= outer_deadline and callable(previous_handler):
            previous_handler(signal.SIGALRM, None)
        if time.monotonic() >= deadline:
            raise PhaseTimeout(f"{phase} timed out after {timeout}s")
        return
    effective = min(timeout, previous_timer[0]) if previous_timer[0] else timeout
    signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, effective)
    try:
        yield
    except BaseException as exc:
        if ((fired or time.monotonic() >= deadline) and
                not isinstance(exc, (KeyboardInterrupt, SystemExit, PhaseTimeout))):
            raise PhaseTimeout(f"{phase} timed out after {timeout}s") from exc
        raise
    else:
        if fired or time.monotonic() >= deadline:
            raise PhaseTimeout(f"{phase} timed out after {timeout}s")
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        remaining = previous_timer[0] - (time.monotonic() - started)
        if previous_timer[0] and remaining > 0:
            signal.setitimer(signal.ITIMER_REAL, remaining, previous_timer[1])


def wait_phase(phase: str, check: Callable[[], Any], timeout: float) -> Any:
    """Retry transient readiness but preserve the failing phase and last evidence."""
    deadline = time.monotonic() + timeout
    last = "not yet checked"
    try:
        with phase_deadline(phase, timeout):
            while time.monotonic() < deadline:
                try:
                    value = check()
                    if value:
                        return value
                    last = f"not ready ({value!r})"
                except PhaseNotReady as exc:
                    last = str(exc)
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(1, remaining))
    except PhaseTimeout as exc:
        raise PhaseTimeout(f"{exc}; last observation: {last}") from None
    raise PhaseTimeout(f"{phase} timed out after {timeout}s: {last}")


def status_after_restart(api: JobLensAPI) -> requests.Response:
    """systemd Type=simple may return before the restarted HTTP listener binds."""
    try:
        response = api.get("/joblens/v2/status")
    except requests.ConnectTimeout as exc:
        raise PhaseNotReady("waiting for the restarted Trigger to accept connections") from exc
    except requests.ConnectionError as exc:
        # requests wraps the OS refusal in urllib3 exceptions. Keep proxy,
        # TLS, DNS and other transport errors fatal.
        cause = exc.__cause__ or exc.__context__
        while type(exc) is requests.ConnectionError and cause is not None:
            if isinstance(cause, ConnectionRefusedError):
                raise PhaseNotReady("restarted Trigger is not listening yet") from exc
            cause = cause.__cause__ or cause.__context__
        raise
    if response.status_code == 503 and response.json().get("code") in {"rpc_unavailable", "not_ready"}:
        raise PhaseNotReady("waiting for the restarted Core RPC")
    assert response.status_code == 200, f"status after restart: HTTP {response.status_code}: {response.text}"
    return response


def _scheduler_user(command: str) -> str:
    user = os.environ.get("JOBLENS_TEST_CONDOR_USER", "").strip()
    return f"su - {shlex.quote(user)} -c {shlex.quote(command)}" if user else command


def condor_starter_for_slot(processes: str, slot: str) -> int:
    """Match the scheduler's exact -a slot argument on a real starter process."""
    matches = []
    for line in processes.splitlines():
        parts = line.split(None, 3)
        if len(parts) != 4 or not parts[0].isdigit() or parts[2] != "condor_starter":
            continue
        argv = shlex.split(parts[3])
        if any(arg == "-a" and index + 1 < len(argv) and argv[index + 1] == slot
               for index, arg in enumerate(argv)):
            matches.append(int(parts[0]))
    assert len(matches) == 1, f"slot {slot}: expected exactly one starter, found {matches}"
    return matches[0]


def condor_ad_rows(result: Any, command: str) -> list[dict]:
    """Exact queries may return no bytes for an absent job, not just `[]`."""
    assert result.ok, f"{command} failed: {(getattr(result, 'stderr', '') or '').strip()[:512]}"
    text = result.stdout.strip()
    if not text:
        return []
    try:
        rows = json.loads(text)
    except json.JSONDecodeError as error:
        raise AssertionError(f"{command} returned malformed JSON: {text[:512]!r}") from error
    assert isinstance(rows, list) and all(isinstance(row, dict) for row in rows), f"{command}: invalid ads"
    return rows


def _diagnostic_tail(remote: RemoteClient, path: str) -> Optional[str]:
    """Read the bounded tail of an owned regular file, never a symlink or FIFO."""
    program = '''
import json, os, stat, sys
try:
    fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
except FileNotFoundError:
    print('null')
else:
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        assert stat.S_ISREG(info.st_mode), 'diagnostic path is not a regular file'
        stream.seek(max(0, info.st_size - 2048))
        print(json.dumps(stream.read(2048).decode('utf-8', errors='replace')))
'''
    result = remote.sudo(shlex.join(['python3', '-c', program, path]), hide=True, timeout=5)
    return json.loads(result.stdout)


def require_slurm_step_cgroup(job: str, step: str, memberships: dict[int, str]) -> str:
    """Verify that the test workload actually ran in the expected v2 step scope."""
    scope = re.compile(rf"^0::(/[^\n]*?/job_{re.escape(job)}/step_{re.escape(step)})(?:/[^\n]*)?$")
    roots = set()
    for pid, cgroups in memberships.items():
        match = scope.search(cgroups.strip())
        assert match, (f"Slurm test environment requires a cgroup v2 job_{job}/step_{step} "
                       f"for PID {pid}; /proc cgroup={cgroups.strip()!r}")
        roots.add(match[1])
    assert len(roots) == 1, f"Slurm test environment has no single cgroup v2 step scope: {sorted(roots)}"
    return roots.pop()


def start_gate_workload(controller: RemoteClient, worker: RemoteClient,
                        scheduler: str, duration: int = 600, *,
                        workload_script: str = "/vagrant/test_jobs/collection_gate_workload.py",
                        slurm_oversubscribe: bool = False) -> GateWorkload:
    """Submit a uniquely named workload, then pair live worker PIDs to scheduler state."""
    flamegraph_script = "/vagrant/test_jobs/job_flamegraph_gate_workload.py"
    allowed = {"/vagrant/test_jobs/collection_gate_workload.py", "/vagrant/test_jobs/kernel_io_gate_workload.py",
               flamegraph_script}
    if workload_script not in allowed:
        raise ValueError("unsupported gate workload script")
    if slurm_oversubscribe and scheduler != "slurm":
        raise ValueError("slurm_oversubscribe is only valid for Slurm")
    token = uuid.uuid4().hex
    base = f"/tmp/joblens-gate-{token}"
    directory = f"/var/lib/joblens-gate/{token}"
    evidence = directory + "/identity.json"
    sudo_shell(worker, f"mkdir -p -m 0755 /var/lib/joblens-gate && "
               f"install -d -m 1777 {shlex.quote(directory)}", hide=True, timeout=10)
    OWNED_WORKLOAD_PATHS.add(evidence)
    is_flamegraph = workload_script == flamegraph_script
    if is_flamegraph:
        OWNED_FLAMEGRAPH_PATHS.add(evidence)
    script = workload_script
    if scheduler == "condor":
        submit = (f"executable = /usr/bin/python3\narguments = {script} {evidence} {duration}\n"
                  f"output = {base}.out\nerror = {base}.err\nlog = {base}.log\n"
                  "should_transfer_files = YES\ntransfer_executable = False\nrequest_cpus = 1\nqueue 1\n")
        req = os.environ.get("JOBLENS_TEST_CONDOR_REQUIREMENTS", "").strip()
        if req:
            submit = submit.replace("queue 1\n", f"requirements = {req}\nqueue 1\n")
        controller.run(f"cat > {shlex.quote(base + '.sub')}", in_stream=io.StringIO(submit), hide=True, timeout=10)
        OWNED_SUBMISSION_PATHS.update(base + suffix for suffix in (".sub", ".out", ".err", ".log"))
        pending = _pending_submission("condor")
        result = controller.run(_scheduler_user(f"condor_submit -terse {shlex.quote(base + '.sub')}"),
                                hide=True, timeout=20)
        if not result.ok:
            raise RuntimeError("condor submit outcome unconfirmed")
        out = result.stdout.strip()
        native = out.split()[0]
        if " - " in out:
            native = out.split(" - ", 1)[0].strip()
        assert __import__("re").fullmatch(r"[1-9]\d*\.\d+", native), f"condor submit: {out}"
        OWNED_CONDOR_JOBS.add(native)
        PENDING_SUBMISSIONS.remove(pending)
    elif scheduler == "slurm":
        batch = ("#!/bin/bash\nset -e\nsrun --ntasks=1 /bin/true\n"
                 f"exec srun --ntasks=1 /usr/bin/python3 {shlex.quote(script)} "
                 f"{shlex.quote(evidence)} {duration}\n")
        controller.run(f"cat > {shlex.quote(base + '.sbatch')}", in_stream=io.StringIO(batch), hide=True, timeout=10)
        OWNED_SUBMISSION_PATHS.update(base + suffix for suffix in (".sbatch", ".out"))
        oversubscribe = "--oversubscribe " if slurm_oversubscribe else ""
        pending = _pending_submission("slurm")
        result = controller.run(f"sbatch {oversubscribe}--parsable --output={shlex.quote(base + '.out')} "
                                f"{shlex.quote(base + '.sbatch')}", hide=True, timeout=20)
        if not result.ok:
            raise RuntimeError("slurm submit outcome unconfirmed")
        out = result.stdout.strip()
        native = out.split(";", 1)[0]
        assert native.isdecimal() and int(native) > 0, f"slurm submit: {out}"
        OWNED_SLURM_JOBS.add(native)
        PENDING_SUBMISSIONS.remove(pending)
    else:
        raise ValueError(f"unsupported scheduler: {scheduler}")

    def startup_failure(detail: str) -> None:
        logs = {}
        for suffix in (('.err', '.out') if scheduler == 'condor' else ('.out',)):
            path = base + suffix
            assert path in OWNED_SUBMISSION_PATHS
            try:
                logs[suffix] = _diagnostic_tail(controller, path)
            except Exception as error:
                logs[suffix] = f'unavailable ({type(error).__name__})'
        raise GateWorkloadStartupError(f'{scheduler} {native} exited or was held before identity readiness; '
                                       f'{detail}; owned scheduler output={logs}')

    def pair() -> Optional[GateWorkload]:
        result = sudo_shell(worker, f"test -s {shlex.quote(evidence)} && cat {shlex.quote(evidence)}",
                            hide=True, warn=True, timeout=10)
        if not result.ok:
            if is_flamegraph:
                assert evidence in OWNED_FLAMEGRAPH_PATHS
                startup_note = _diagnostic_tail(worker, evidence + '.startup-error')
                if startup_note:
                    startup_failure(f'worker startup error={startup_note.strip()}')
            if scheduler == "condor":
                query = controller.run(f"condor_q {native} -json", hide=True, warn=True, timeout=10)
                rows = condor_ad_rows(query, f'condor_q {native}')
                if rows:
                    row = rows[0]
                    status = {key: row.get(key) for key in ("ClusterId", "ProcId", "JobStatus", "RemoteHost",
                             "HoldReason", "HoldReasonCode", "ExitCode", "ExitBySignal", "ExitSignal")}
                    if is_flamegraph and f"{row.get('ClusterId')}.{row.get('ProcId')}" == native and row.get('JobStatus') == 5:
                        startup_failure(f'scheduler hold={status}')
                    machine = row.get("RemoteHost", "")
                    identity_note = ""
                    if isinstance(machine, str) and machine.startswith("slot"):
                        observed_slot = machine.split("@", 1)[0]
                        proc_rows = worker.run("ps -eo pid=,ppid=,comm=,args=", hide=True, timeout=10).stdout
                        try:
                            observed_starter = condor_starter_for_slot(proc_rows, observed_slot)
                            identity_note = f"; exact starter pid={observed_starter}"
                        except AssertionError as exc:
                            identity_note = f"; {exc}"
                    detail = f"Condor {native} identity evidence unavailable; scheduler={status}{identity_note}"
                    if (len(rows) == 1 and f"{row.get('ClusterId')}.{row.get('ProcId')}" == native
                            and row.get('JobStatus') in (1, 2)):
                        raise PhaseNotReady(detail)
                    raise AssertionError(detail)
                history = controller.run(f"condor_history {native} -match 1 -json", hide=True, warn=True, timeout=10)
                previous = condor_ad_rows(history, f'condor_history {native}')
                safe = [{key: row.get(key) for key in ("ClusterId", "ProcId", "JobStatus", "HoldReason",
                         "HoldReasonCode", "ExitCode", "ExitBySignal", "ExitSignal")} for row in previous]
                if is_flamegraph and any(f"{row['ClusterId']}.{row['ProcId']}" == native for row in safe):
                    startup_failure(f'no matching queue ad; history={safe}')
                if not previous:
                    raise PhaseNotReady(f"Condor {native}: no queue ad or history yet")
                raise AssertionError(f"Condor {native} identity evidence unavailable; history={safe}")
            raise PhaseNotReady(f"{scheduler} {native} identity evidence not yet readable")
        data = json.loads(result.stdout)
        assert worker.run("hostname -s", hide=True, timeout=10).stdout.strip() == WORKER_HOST
        for process in (data["parent"], data["worker"]):
            assert int(process["pid"]) > 0 and int(process["start_ticks"]) > 0
            stat = worker.run(f"cat /proc/{int(process['pid'])}/stat", hide=True, timeout=10).stdout
            assert int(stat.rsplit(") ", 1)[1].split()[19]) == process["start_ticks"]
        if scheduler == "condor":
            query = controller.run(f"condor_q {native} -json", hide=True, warn=True, timeout=10)
            rows = condor_ad_rows(query, f'condor_q {native}')
            assert len(rows) == 1 and rows[0]["JobStatus"] == 2, (
                f"Condor {native} not RUNNING: "
                f"{[{key: row.get(key) for key in ('ClusterId', 'ProcId', 'JobStatus', 'RemoteHost', 'HoldReason', 'ExitCode')} for row in rows]}"
            )
            row = rows[0]
            assert f"{row['ClusterId']}.{row['ProcId']}" == native
            assert row["RemoteHost"].split("@", 1)[-1].split(".", 1)[0] == WORKER_HOST
            global_id = row["GlobalJobId"]
            assert global_id.split("#")[1] == native
            slot = row["RemoteHost"].split("@", 1)[0]
            assert slot.startswith("slot")
            # The reported processes must be descendants of this slot's actual starter.
            starter_rows = worker.run("ps -eo pid=,ppid=,comm=,args=", hide=True, timeout=10).stdout
            starter = condor_starter_for_slot(starter_rows, slot)
            tree = worker.run("ps -eo pid=,ppid=", hide=True, timeout=10).stdout
            parents = {int(fields[0]): int(fields[1]) for line in tree.splitlines()
                       if len(fields := line.split()) == 2}
            def belongs(pid: int) -> bool:
                seen = set()
                while pid > 1 and pid not in seen:
                    if pid == starter:
                        return True
                    seen.add(pid)
                    pid = parents.get(pid, 0)
                return False
            assert all(belongs(p["pid"]) for p in (data["parent"], data["worker"]))
            pool = worker.run("condor_config_val COLLECTOR_HOST", hide=True, timeout=10).stdout.strip()
            pool = pool.rsplit(":", 1)[0] if pool.rsplit(":", 1)[-1].isdigit() else pool
            identity = {"scheduler_type": "condor", "clusterName": pool,
                        "clusterTag": global_id.split("#", 1)[0], "JobNativeID": native}
        else:
            job, step, cluster = data["slurm_job"], data["slurm_step"], data["slurm_cluster"]
            assert job == native and step and step.isdecimal() and int(step) > 0 and cluster
            state = controller.run(f"squeue -h -j {native} -o '%T'", hide=True, timeout=10).stdout.strip()
            assert state == "RUNNING", f"Slurm job state={state!r}"
            steps = controller.run(f"squeue --steps -h -j {native} -o '%i'", hide=True, timeout=10).stdout.split()
            assert f"{native}.{step}" in steps
            nodes = controller.run(f"squeue -h -j {native} -o '%N'", hide=True, timeout=10).stdout.split()
            assert WORKER_HOST in nodes, f"Slurm job is not assigned to {WORKER_HOST}: {nodes}"
            lines = worker.run(f"scontrol listpids {native}", hide=True, timeout=10).stdout.splitlines()
            assert any(parts[0] == str(data["parent"]["pid"]) and parts[1] == native and parts[2] == step
                       for line in lines[1:] if len(parts := line.split()) >= 3)
            identity = {"scheduler_type": "slurm", "clusterName": cluster,
                        "JobNativeID": native, "step_id": step}
            slot = ""
            pids = (int(data[role]["pid"]) for role in ("parent", "worker"))
            memberships = {pid: worker.run(f"cat /proc/{pid}/cgroup", hide=True, timeout=10).stdout
                           for pid in pids}
            scope = require_slurm_step_cgroup(native, step, memberships)
            print(f"Slurm test step cgroup v2: {scope}")
            print(f"slurm version: {controller.run('srun --version', hide=True, timeout=10).stdout.strip()}")
        print(f"workload identity={identity} slot={slot} parent={data['parent']} worker={data['worker']}", flush=True)
        return GateWorkload(scheduler, native, evidence, identity, data["parent"], data["worker"], slot)

    return wait_phase(f"{scheduler} RUNNING/PID pairing", pair, 120)


def list_v2_jobs(api: JobLensAPI) -> List[Dict[str, Any]]:
    records = []
    cursor = None
    while True:
        page = _checked_json(api.get("/joblens/v2/jobs", params={"limit": 1000, **({"cursor": cursor} if cursor else {})}),
                             "list jobs")
        records.extend(page["records"])
        cursor = page.get("next_cursor")
        if not cursor:
            return records


def wait_gate_job(api: JobLensAPI, workload: GateWorkload) -> Dict[str, Any]:
    return wait_phase("exact job discovery", lambda: exact_job_record(list_v2_jobs(api), workload.identity), 60)


def trigger_payload(workload: GateWorkload) -> tuple[str, Dict[str, Any]]:
    if workload.scheduler == "condor":
        cluster, proc = map(int, workload.native_id.split("."))
        return "/joblens/condor_job", {"opt": "add", "JobID": cluster, "slot": workload.slot,
                                       "Lens": ["cpumem_collector"],
                                       "sub_attr": {"cluster_id": cluster, "proc_id": proc,
                                                    "scheduler_name": workload.identity["clusterTag"],
                                                    "collector_host": workload.identity["clusterName"]}}
    return "/joblens/slurm_job", {"opt": "add", "JobID": int(workload.native_id),
                                   "Lens": ["cpumem_collector"],
                                   "sub_attr": {"job_id": int(workload.native_id),
                                                "step_id": int(workload.identity["step_id"]),
                                                "clusterName": workload.identity["clusterName"]}}


def assert_unauthorized_trigger_absent(api: JobLensAPI, workload: GateWorkload) -> None:
    path, payload = trigger_payload(workload)
    assert exact_job_record(list_v2_jobs(api), workload.identity) is None, "job registered before manual trigger"
    response = api.post_json(path, payload, headers={"Authorization": None})
    assert response.status_code in (401, 403), f"unauthorized trigger returned HTTP {response.status_code}"
    assert exact_job_record(list_v2_jobs(api), workload.identity) is None, "unauthorized request registered job"


def assert_manual_profile(api: JobLensAPI) -> None:
    status = _checked_json(api.get("/joblens/v2/status"), "manual profile status")
    assert {"condor", "slurm"}.issubset(status["configured_adapters"])
    assert status["auto_discovery_types"] == []
    assert not any(source["started"] for source in status["sources"])
    assert status["store"]["running"] is True and status["store"]["migration_complete"] is True


def wait_gate_attached(api: JobLensAPI, job_id: int) -> Dict[str, Any]:
    def check() -> Optional[Dict[str, Any]]:
        status = _checked_json(api.get(f"/joblens/v2/jobs/{job_id}/collection"), "collection status")
        if "cpumem_collector" in status["desired_collectors"] and "cpumem_collector" in status["applied_collectors"]:
            return status
        raise PhaseNotReady(f"desired={status['desired_collectors']} applied={status['applied_collectors']}")
    return wait_phase("collector attachment", check, 60)


def sample_offset(worker: RemoteClient) -> int:
    result = worker.sudo(f"stat -c %s {shlex.quote(JOBLENS_OUTPUT_LOG)}", hide=True, timeout=10)
    return int(result.stdout.strip())


def read_filewriter_increment(worker: RemoteClient, offset: int) -> tuple[int, list[str]]:
    """Read only complete lines from mixed text/NDJSON without advancing past a partial record."""
    program = (
        "import json,sys; f=open(sys.argv[1], 'rb'); offset=int(sys.argv[2]); "
        "size=f.seek(0,2); f.seek(max(0,offset-1)); before=f.read(1) if offset else b'\\n'; "
        "data=f.read(max(0,size-offset)); "
        "assert len(data)==size-offset, 'incomplete or truncated FileWriter output'; "
        "complete=data[:data.rfind(b'\\n')+1]; "
        "lines=complete.split(b'\\n')[int(before!=b'\\n'):-1]; "
        "print(json.dumps([offset+len(complete), [line.decode('utf-8') for line in lines]]))"
    )
    result = worker.sudo(f"python3 -c {shlex.quote(program)} {shlex.quote(JOBLENS_OUTPUT_LOG)} {offset}",
                         hide=True, timeout=10)
    end, lines = json.loads(result.stdout)
    return end, lines


def wait_gate_samples(worker: RemoteClient, offset: int, job_id: int,
                      process: Dict[str, int]) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    def check() -> Optional[List[Dict[str, Any]]]:
        nonlocal offset
        offset, new = read_sample_increment(worker, offset)
        records.extend(new)
        sample_progress(records, job_id, process["pid"], process["start_ticks"], missing=PhaseNotReady)
        return records
    found = wait_phase("new process samples", check, 60)
    print(f"sample job={job_id} pid={process['pid']} progress="
          f"{sample_progress(found, job_id, process['pid'], process['start_ticks'])}", flush=True)
    return found


def release_gate_workload(worker: RemoteClient, workload: GateWorkload) -> None:
    """Request orderly workload completion without signalling or killing its processes."""
    worker.sudo(f"touch {shlex.quote(workload.evidence_path + '.finish')}", hide=True, timeout=10)


def verify_natural_completion(controller: RemoteClient, worker: RemoteClient, workload: GateWorkload) -> bool:
    """Require this scheduler job's successful terminal status and independent marker."""
    marker = worker.sudo(f"cat {shlex.quote(workload.evidence_path + '.done')}", hide=True, warn=True, timeout=10)
    if not marker.ok:
        raise PhaseNotReady(f"{workload.native_id}: workload success marker not available")
    data = json.loads(marker.stdout)
    assert data.get("result") == "success", f"{workload.native_id}: workload success marker invalid"
    assert data.get("reason") == "released", f"{workload.native_id}: workload did not complete by release"
    if hasattr(workload, "worker"):
        assert data.get("worker") == workload.worker and data.get("parent") == workload.parent
    if workload.scheduler == "condor":
        result = controller.run(f"condor_history {workload.native_id} -match 1 -json", hide=True, warn=True, timeout=10)
        rows = condor_ad_rows(result, f'condor_history {workload.native_id}')
        if not rows:
            raise PhaseNotReady(f"{workload.native_id}: scheduler completion history missing")
        assert len(rows) == 1, f"{workload.native_id}: ambiguous scheduler history: {rows}"
        row = rows[0]
        assert f"{row.get('ClusterId')}.{row.get('ProcId')}" == workload.native_id
        assert row.get("JobStatus") == 4 and row.get("ExitBySignal") is False and row.get("ExitCode") == 0, (
            f"{workload.native_id}: scheduler did not complete successfully: {row}"
        )
        terminal = {key: row.get(key) for key in ("ClusterId", "ProcId", "JobStatus", "ExitBySignal", "ExitCode")}
    else:
        result = controller.run(f"scontrol show job {workload.native_id} -o", hide=True, timeout=10)
        fields = dict(field.split("=", 1) for field in result.stdout.split() if "=" in field)
        if fields.get("JobId") == workload.native_id and fields.get("JobState") in ("RUNNING", "COMPLETING"):
            raise PhaseNotReady(f"{workload.native_id}: scheduler state={fields['JobState']}")
        assert (fields.get("JobId") == workload.native_id and fields.get("JobState") == "COMPLETED"
                and fields.get("ExitCode") == "0:0"), (
            f"{workload.native_id}: scheduler completion/exit not successful: "
            f"{fields.get('JobState')} {fields.get('ExitCode')}"
        )
        terminal = {key: fields.get(key) for key in ("JobId", "JobState", "ExitCode")}
    print(f"{workload.scheduler} {workload.native_id}: scheduler={terminal}, "
          f"workload={data}", flush=True)
    return True


def writer_output_status(worker: RemoteClient) -> Dict[str, Any]:
    """Read the real Core writer status over its local Unix RPC socket."""
    program = ("import json,socket; s=socket.socket(socket.AF_UNIX); s.settimeout(5); "
               "s.connect('/var/JobLens/rpc.sock'); "
               "s.sendall(json.dumps({'method':'WriterManager/output_status','params':{}}).encode()); "
               "s.shutdown(socket.SHUT_WR); b=b''; "
               "exec(\"while True:\\n c=s.recv(65536)\\n if not c: break\\n b+=c\"); print(b.decode())")
    result = worker.sudo(f"python3 -c {shlex.quote(program)}", hide=True, timeout=10)
    payload = json.loads(result.stdout)
    assert payload.get("status") == "ok", f"writer output status unavailable: {payload}"
    return payload


def wait_writer_idle(worker: RemoteClient) -> bool:
    def check() -> bool:
        status = writer_output_status(worker)
        writers = [writer for writer in status["writers"] if writer.get("name") == "file_writer"]
        assert len(writers) == 1, "file_writer status missing or ambiguous"
        writer = writers[0]
        assert writer["pending_records"] >= 0 and writer["pending_bytes"] >= 0, writer
        if writer["pending_records"] or writer["pending_bytes"]:
            raise PhaseNotReady(f"file_writer pending={writer['pending_records']} bytes={writer['pending_bytes']}")
        return True
    return wait_phase("writer flush queue", check, 8)


def wait_gate_quiet(api: JobLensAPI, worker: RemoteClient, job_id: int) -> None:
    def drained() -> bool:
        status = _checked_json(api.get(f"/joblens/v2/jobs/{job_id}/collection"), "collection drain")
        return (not status["desired_collectors"] and not status["applied_collectors"]
                and not status.get("draining", False))
    with phase_deadline("stop/drain/quiescence", 30):
        wait_phase("collector drain", drained, 22)
        _checked_json(api.get(f"/joblens/v2/jobs/{job_id}"), "retained job")
        wait_writer_idle(worker)
        observe_quiet(worker, job_id)
    print(f"job={job_id} drained and no subsequent samples", flush=True)


def wait_natural_quiet(api: JobLensAPI, worker: RemoteClient, job_id: int) -> None:
    """Natural completion may archive a job, unlike an explicit collection stop."""
    def drained() -> bool:
        response = api.get(f"/joblens/v2/jobs/{job_id}")
        if response.status_code == 404:
            return True
        record = _checked_json(response, "natural completion job")
        if record.get("state") == "closing":
            return False
        status_response = api.get(f"/joblens/v2/jobs/{job_id}/collection")
        if status_response.status_code == 404:
            return True
        status = _checked_json(status_response, "natural completion drain")
        return not status["applied_collectors"] and not status.get("draining", False)
    with phase_deadline("natural drain/quiescence", 30):
        wait_phase("natural collector drain or archive", drained, 22)
        wait_writer_idle(worker)
        observe_quiet(worker, job_id)
    print(f"job={job_id} naturally exited, drained/archived and stopped writing", flush=True)


def observe_quiet(worker: RemoteClient, job_id: int) -> None:
    """Cover the interval until a second idle writer observation and file read."""
    offset = sample_offset(worker)
    time.sleep(3)
    wait_writer_idle(worker)
    _, rows = read_sample_increment(worker, offset)
    assert not any(str(row.get("_job_id")) == str(job_id) for row in rows), (
        f"job {job_id} produced samples after drain"
    )


def wait_for_job_discovery(
    api: JobLensAPI,
    job_id: int,
    timeout: float = 30.0,
    initial: float = 1.0,
    max_wait: float = 5.0,
) -> Dict[str, Any]:
    """轮询等待 JobLens 发现指定 job_id，返回作业详情 dict."""

    def _check() -> Dict[str, Any]:
        resp = api.job_detail(job_id)
        if resp.status_code == 200:
            return resp.json()
        raise RuntimeError(f"job {job_id} 尚未发现 (HTTP {resp.status_code})")

    return retry_with_backoff(
        _check, timeout=timeout, initial=initial, max_wait=max_wait
    )


# ── 12. FileWriter 输出路径管理与清理工具 ────────────────────────────────

import dataclasses  # noqa: E402


@dataclasses.dataclass(frozen=True)
class FileWriterOutputPaths:
    """FileWriter 可能产生的所有输出路径集合。

    包含活动文件、路由输出文件、旋转文件路径、临时文件 glob 模式。
    所有路径均为远程 worker VM 上的绝对路径。

    Attributes:
        active_paths: 活动输出文件路径列表（含默认路径和路由路径）。
        rotated_globs: 旋转文件显式路径列表，
                       如 ["/var/log/joblens/output.log.1",
                           "/var/log/joblens/output.log.2"]。
        tmp_globs: 临时文件 glob 模式列表，
                   如 ["/var/log/joblens/output.log.tmp.*"]。
    """

    active_paths: List[str] = dataclasses.field(default_factory=list)
    rotated_globs: List[str] = dataclasses.field(default_factory=list)
    tmp_globs: List[str] = dataclasses.field(default_factory=list)


DEFAULT_FILEWRITER_OUTPUT_DIR = "/var/log/joblens"


def build_filewriter_paths(
    output_basenames: Optional[List[str]] = None,
    max_rotated_files: int = 5,
    tmp_suffix: str = ".tmp.",
) -> FileWriterOutputPaths:
    """从输出文件名列表构建 FileWriterOutputPaths。

    对每个 basename，自动生成：
    - 活动文件路径: {DEFAULT_FILEWRITER_OUTPUT_DIR}/{basename}
    - 旋转文件路径: {DEFAULT_FILEWRITER_OUTPUT_DIR}/{basename}.1
                     ... {basename}.{max_rotated_files}
    - 临时文件 glob: {DEFAULT_FILEWRITER_OUTPUT_DIR}/{basename}{tmp_suffix}*

    Args:
        output_basenames: 输出文件名列表（如 ["output.log", "cpumem.log"]）。
                          为 None 时使用默认值 ["output.log"]。
        max_rotated_files: 旋转文件保留数量上限，必须 > 0，默认 5。
        tmp_suffix: 临时文件后缀模式，原子覆写临时文件匹配此模式。

    Returns:
        FileWriterOutputPaths 实例，包含所有路径。

    Raises:
        ValueError: 当 max_rotated_files <= 0 时。

    Example:
        >>> paths = build_filewriter_paths(["output.log"], max_rotated_files=2)
        >>> paths.active_paths
        ['/var/log/joblens/output.log']
        >>> paths.rotated_globs
        ['/var/log/joblens/output.log.1', '/var/log/joblens/output.log.2']
        >>> paths.tmp_globs
        ['/var/log/joblens/output.log.tmp.*']
    """
    if max_rotated_files <= 0:
        raise ValueError(
            f"max_rotated_files 必须 > 0，实际值: {max_rotated_files}"
        )

    if output_basenames is None:
        output_basenames = ["output.log"]

    active_paths: List[str] = []
    rotated_globs: List[str] = []
    tmp_globs: List[str] = []

    for basename in output_basenames:
        full_path = f"{DEFAULT_FILEWRITER_OUTPUT_DIR}/{basename}"
        active_paths.append(full_path)
        for i in range(1, max_rotated_files + 1):
            rotated_globs.append(f"{full_path}.{i}")
        tmp_globs.append(f"{full_path}{tmp_suffix}*")

    return FileWriterOutputPaths(
        active_paths=active_paths,
        rotated_globs=rotated_globs,
        tmp_globs=tmp_globs,
    )


def build_cleanup_cmds(paths: FileWriterOutputPaths) -> str:
    """生成用于清理 FileWriter 所有输出文件的 shell 命令。

    对活动文件执行 truncate（清空），对旋转和临时文件执行 rm -f。
    命令使用 `|| true` 保证即使某些文件不存在也不失败。

    Args:
        paths: FileWriter 输出路径配置。

    Returns:
        可传给 RemoteClient.sudo() 或 vagrant ssh 的 shell 命令字符串。

    Example:
        >>> paths = build_filewriter_paths(["output.log"])
        >>> cmd = build_cleanup_cmds(paths)
        >>> "truncate -s 0" in cmd
        True
        >>> "rm -f" in cmd
        True
    """
    parts: List[str] = []

    for ap in paths.active_paths:
        parts.append(f"truncate -s 0 {ap} 2>/dev/null || true")

    for rp in paths.rotated_globs:
        parts.append(f"rm -f {rp} 2>/dev/null || true")

    for tg in paths.tmp_globs:
        parts.append(f"rm -f {tg} 2>/dev/null || true")

    return "; ".join(parts)


def build_export_cmds(paths: FileWriterOutputPaths) -> str:
    """生成用于导出 FileWriter 所有输出文件内容的 shell 命令。

    对每个活动文件执行 cat，对旋转和临时文件 glob 执行 ls + cat。
    输出包含文件名标记，便于后续解析。

    Args:
        paths: FileWriter 输出路径配置。

    Returns:
        可传给 RemoteClient.run() 或 vagrant ssh 的 shell 命令字符串。
    """
    parts: List[str] = []

    for ap in paths.active_paths:
        parts.append(
            f"echo '=== {ap} ==='; "
            f"test -f {ap} && cat {ap} || echo '(文件不存在)'"
        )

    for rp in paths.rotated_globs:
        parts.append(
            f"echo '=== {rp} ==='; "
            f"test -f {rp} && cat {rp} || echo '(文件不存在)'"
        )

    for tg in paths.tmp_globs:
        parts.append(
            f"echo '=== 临时文件: {tg} ==='; "
            f"ls {tg} 2>/dev/null || echo '(无临时文件)'; "
            f"for f in $(ls {tg} 2>/dev/null); do "
            f"echo \"--- $f ---\"; cat \"$f\" 2>/dev/null || true; done"
        )

    return "; ".join(parts)


def read_filewriter_outputs(
    worker: RemoteClient, paths: FileWriterOutputPaths
) -> Dict[str, str]:
    """从远程 worker 读取所有 FileWriter 输出文件内容。

    返回字典，key 为文件路径，value 为文件内容。读取失败直接报告。

    Args:
        worker: 指向 worker VM 的 RemoteClient 连接。
        paths: FileWriter 输出路径配置。

    Returns:
        文件路径到内容的映射字典。
    """
    content: Dict[str, str] = {}
    for ap in paths.active_paths:
        content[ap] = worker.sudo(f"cat {shlex.quote(ap)}", hide=True, timeout=10).stdout
    return content
