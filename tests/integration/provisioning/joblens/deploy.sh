#!/usr/bin/env bash
set -euo pipefail

# ============================================================================
# JobLens 部署脚本 — VM2 (worker, 192.168.56.20)
# 用法: sudo bash deploy.sh --rpm-path=<path> \
#         --core-config=<path> --trigger-config=<path> [选项]
#
# 功能:
#   1. 从参数指定路径安装统一 JobLens RPM (Core C++ Agent + Python Trigger 合一)
#   2. 从外部配置文件复制到 /etc/JobLens/
#   3. 创建运行时目录并启动 systemd 服务
#   4. 健康检查 + 作业计数验证
# ============================================================================

# ---- 打印帮助信息 ----
usage() {
    cat << 'USAGE'
JobLens 部署脚本 — 从外部配置文件部署到 worker VM

用法: sudo bash deploy.sh --rpm-path=<path> \
        --core-config=<path> --trigger-config=<path> [选项]

必填参数:
  --rpm-path <path>            统一 JobLens RPM 文件路径 (Core + Trigger 合一)
  --core-config <path>         JobLens Core 配置文件路径 (VM 内路径)
  --trigger-config <path>      Trigger 配置文件路径 (VM 内路径)

可选参数:
  --config-dest <path>         配置文件安装目标目录 (默认: /etc/JobLens)
  --output-log <path>          FileWriter 纯文本输出路径
                               (默认: /var/log/joblens/output.log,
                                与外部配置文件不同时自动覆盖)
  --help, -h                   显示此帮助信息

功能:
  1. 从参数指定路径安装统一 JobLens RPM
  2. 从外部配置文件复制到目标目录
  3. 创建运行时目录 (/var/JobLens, /var/log/joblens)
  4. 启动 systemd 服务 (先 joblens, 再 joblens-trigger)
  5. 健康检查重试 (最多 3 次, 间隔 5s)
  6. 作业计数 API 验证

示例:
  sudo bash deploy.sh \
    --rpm-path=/vagrant/rpms/joblens-0.3.1.rpm \
    --core-config=/vagrant/.runtime/joblens_core.yaml \
    --trigger-config=/vagrant/.runtime/joblens_trigger.yaml

USAGE
}

# ---- 参数解析 ----
RPM_PATH=""
CORE_CONFIG=""
TRIGGER_CONFIG=""
CONFIG_DEST="/etc/JobLens"
OUTPUT_LOG="/var/log/joblens/output.log"
EXPECTED_SHA256=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rpm-path=*)
            RPM_PATH="${1#*=}"
            shift
            ;;
        --rpm-path)
            RPM_PATH="$2"
            shift 2
            ;;
        --core-config=*)
            CORE_CONFIG="${1#*=}"
            shift
            ;;
        --core-config)
            CORE_CONFIG="$2"
            shift 2
            ;;
        --trigger-config=*)
            TRIGGER_CONFIG="${1#*=}"
            shift
            ;;
        --trigger-config)
            TRIGGER_CONFIG="$2"
            shift 2
            ;;
        --config-dest=*)
            CONFIG_DEST="${1#*=}"
            shift
            ;;
        --config-dest)
            CONFIG_DEST="$2"
            shift 2
            ;;
        --output-log=*)
            OUTPUT_LOG="${1#*=}"
            shift
            ;;
        --output-log)
            OUTPUT_LOG="$2"
            shift 2
            ;;
        --expected-sha256=*)
            EXPECTED_SHA256="${1#*=}"
            shift
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        *)
            echo "错误: 未知参数: $1" >&2
            usage
            exit 1
            ;;
    esac
done

# ---- 工具函数 ----
fatal() {
    echo "FATAL: $*" >&2
    exit 1
}

# ---- 参数校验 ----
[[ -z "${RPM_PATH}" ]]          && fatal "缺少 --rpm-path 参数 (统一 JobLens RPM 文件路径)"
[[ -z "${CORE_CONFIG}" ]]       && fatal "缺少 --core-config 参数 (Core 配置文件路径)"
[[ -z "${TRIGGER_CONFIG}" ]]    && fatal "缺少 --trigger-config 参数 (Trigger 配置文件路径)"

[[ ! -f "${RPM_PATH}" ]]         && fatal "RPM 文件不存在: ${RPM_PATH}"
[[ ! -f "${CORE_CONFIG}" ]]      && fatal "Core 配置文件不存在: ${CORE_CONFIG}"
[[ ! -f "${TRIGGER_CONFIG}" ]]   && fatal "Trigger 配置文件不存在: ${TRIGGER_CONFIG}"

# ---- 检查 root 权限 ----
if [ "$EUID" -ne 0 ]; then
    fatal "此脚本需要 root 权限运行 (使用 sudo)"
fi

echo "============================================"
echo "  JobLens 部署: VM2 (worker)"
echo "============================================"

# ============================================================================
# STEP 1: 安装统一 RPM 包 (Core C++ Agent + Python Trigger 合一)
# ============================================================================
echo "==> STEP 1: 安装统一 RPM 包"

echo "  统一 RPM: ${RPM_PATH}"

if [[ -n "${EXPECTED_SHA256}" ]]; then
    [[ "${EXPECTED_SHA256}" =~ ^[[:xdigit:]]{64}$ ]] || fatal "无效的候选 RPM SHA256"
    actual_sha256=$(sha256sum "${RPM_PATH}")
    [[ "${actual_sha256%% *}" == "${EXPECTED_SHA256,,}" ]] || fatal "候选 RPM SHA256 不匹配"
    CANDIDATE_NEVRA=$(rpm -qp --qf '%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}' "${RPM_PATH}")
    CANDIDATE_NAME=$(rpm -qp --qf '%{NAME}' "${RPM_PATH}")
    [[ -n "${CANDIDATE_NEVRA}" && "${CANDIDATE_NAME}" == "joblens" ]] || fatal "候选 RPM 身份无效"
fi
dnf install -y "${RPM_PATH}"
if [[ -n "${EXPECTED_SHA256}" ]]; then
    INSTALLED_NEVRA=$(rpm -q --qf '%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}' "${CANDIDATE_NAME}")
    [[ "${INSTALLED_NEVRA}" == "${CANDIDATE_NEVRA}" ]] || fatal "安装后的 RPM NEVRA 不匹配候选"
    echo "  已验证候选 RPM NEVRA: ${CANDIDATE_NEVRA}"
fi

echo "  PASS: RPM 安装完成"

# ============================================================================
# STEP 2: 创建运行时目录
# ============================================================================
echo "==> STEP 2: 创建运行时目录"

mkdir -p /var/JobLens
mkdir -p /var/log/joblens

echo "  PASS: 目录已创建"

# ============================================================================
# STEP 3: 从外部文件安装配置文件
# ============================================================================
echo "==> STEP 3: 安装配置文件 (从外部文件复制)"

# Core 配置
mkdir -p "${CONFIG_DEST}/"
cp "${CORE_CONFIG}" "${CONFIG_DEST}/config.yaml"
echo "  Core 配置已安装:  ${CONFIG_DEST}/config.yaml <- ${CORE_CONFIG}"

# 如果 --output-log 与外部配置文件中的默认值不同, 覆盖 file_writer_config.path
if [[ "${OUTPUT_LOG}" != "/var/log/joblens/output.log" ]]; then
    sed -i "s|^  path: .*|  path: ${OUTPUT_LOG}|" "${CONFIG_DEST}/config.yaml"
    echo "  INFO: 输出日志路径已覆盖 -> ${OUTPUT_LOG}"
fi

# Trigger 配置
mkdir -p "${CONFIG_DEST}/trigger/"
cp "${TRIGGER_CONFIG}" "${CONFIG_DEST}/trigger/config.yaml"
echo "  Trigger 配置已安装: ${CONFIG_DEST}/trigger/config.yaml <- ${TRIGGER_CONFIG}"

echo "  PASS: 配置文件安装完成"

# ============================================================================
# STEP 4: 启动 systemd 服务 (先 Agent, 再 Trigger)
# ============================================================================
echo "==> STEP 4: 启动 systemd 服务"

# 先启动 JobLens Agent (trigger 依赖其 RPC socket)
echo "  启动 joblens (Agent)..."
systemctl enable --now joblens
sleep 2
# 立即检查 Agent 是否存活 (crash 通常发生在前 2s)
if ! systemctl is-active --quiet joblens; then
    echo "FATAL: joblens Agent 启动后立即退出"
    echo "  === systemctl status ==="
    systemctl status joblens --no-pager -l 2>/dev/null || true
    echo "  === journalctl (最后 50 行) ==="
    journalctl -u joblens --no-pager -n 50 2>/dev/null || true
    exit 1
fi

echo "  启动 joblens-trigger (Trigger)..."
systemctl enable --now joblens-trigger

echo "  PASS: 服务已启动"

# STEP 4b: 捕获 JobLens 启动日志（包括 eBPF 加载信息）
echo "==> STEP 4b: 捕获 JobLens 启动日志"
JOBLENS_LOG=$(journalctl -u joblens --no-pager --since "1 min ago" 2>/dev/null || true)
if [ -n "${JOBLENS_LOG}" ]; then
    echo "    JobLens 启动日志 (最近 1 分钟):"
    echo "${JOBLENS_LOG}" | while IFS= read -r line; do
        echo "      ${line}"
    done
    echo ""
    # 检查是否有 eBPF 加载相关日志
    if echo "${JOBLENS_LOG}" | grep -qi "bpf\|ebpf"; then
        echo "    ✓ 启动日志中包含 eBPF 相关消息"
    else
        echo "    ⚠ 启动日志中未发现 eBPF 相关消息 — 可能 eBPF 初始化未执行或日志级别过高"
    fi
    # 检查是否有 error 级别日志
    if echo "${JOBLENS_LOG}" | grep -q "error\|Error\|ERROR\|fatal\|FATAL"; then
        echo "    ⚠ 启动日志中包含 error 级别消息:"
        echo "${JOBLENS_LOG}" | grep -i "error\|fatal" || true
    fi
else
    echo "    ⚠ Journal 中无 JobLens 日志"
fi
echo "  PASS: 日志捕获完成"

# ============================================================================
# STEP 5: 等待并验证服务健康状态
# ============================================================================
echo "==> STEP 5: 验证服务健康状态"

# 等待服务就绪
echo "  等待 10s 让服务就绪..."
sleep 10

# 健康检查 (最多重试 3 次，间隔 5s)
echo "  健康检查: http://localhost:7592/joblens/healthy"
MAX_RETRIES=3
RETRY_DELAY=5
HEALTH_OK=false

for attempt in $(seq 1 ${MAX_RETRIES}); do
    if curl -sf --max-time 10 http://localhost:7592/joblens/healthy 2>/dev/null | grep -Eq '"healthy":[[:space:]]*true'; then
        echo "  PASS: 健康检查通过 (尝试 ${attempt}/${MAX_RETRIES})"
        HEALTH_OK=true
        break
    fi

    if [ "${attempt}" -lt "${MAX_RETRIES}" ]; then
        echo "  重试健康检查 (${attempt}/${MAX_RETRIES}) — ${RETRY_DELAY}s 后重试..."
        sleep "${RETRY_DELAY}"
    fi
done

if [ "${HEALTH_OK}" != "true" ]; then
    echo "FATAL: 健康检查失败 (已重试 ${MAX_RETRIES} 次)"
    echo ""
    echo "  === systemctl status joblens ==="
    systemctl status joblens --no-pager -l 2>/dev/null || true
    echo ""
    echo "  === journalctl -u joblens (全部) ==="
    journalctl -u joblens --no-pager --since "30 minutes ago" 2>/dev/null || journalctl -u joblens --no-pager -n 100 2>/dev/null || true
    echo ""
    echo "  === systemctl status joblens-trigger ==="
    systemctl status joblens-trigger --no-pager -l 2>/dev/null || true
    echo ""
    echo "  === journalctl -u joblens-trigger (全部) ==="
    journalctl -u joblens-trigger --no-pager --since "30 minutes ago" 2>/dev/null || journalctl -u joblens-trigger --no-pager -n 50 2>/dev/null || true
    exit 1
fi

# ============================================================================
# STEP 6: 验证 API 响应
# ============================================================================
echo "==> STEP 6: 验证 API 响应"

echo "  作业计数: http://localhost:7592/joblens/jobs/count"
# RPM 生成的令牌仅在 worker 本机使用，不放进 curl 的参数或 CI 日志。
if ! COUNT_RESP=$(
    set +x
    token=$(sed -n 's/^JOBLENS_TRIGGER_TOKEN=\([[:xdigit:]]\{48\}\|[[:xdigit:]]\{64\}\)$/\1/p' /etc/JobLens/secrets.env)
    [[ "$token" =~ ^([[:xdigit:]]{48}|[[:xdigit:]]{64})$ ]] || exit 1
    printf 'header = "Authorization: Bearer %s"\n' "$token" |
        curl --disable --config - --noproxy '*' --silent --show-error --fail \
            --max-time 10 http://localhost:7592/joblens/jobs/count
); then
    fatal "作业计数请求失败（检查 worker 的 RPM 鉴权令牌和 Trigger 日志）"
fi
if ! grep -Eq '"job_count":[[:space:]]*[0-9]+' <<< "$COUNT_RESP"; then
    fatal "作业计数 API 未返回非负计数"
fi
echo "  PASS: 已通过鉴权，API 返回作业计数"

# ============================================================================
# STEP 7: 验证 eBPF 程序加载
# ============================================================================
echo "==> STEP 7: 验证 eBPF 程序加载"

# 7a. 检查 bpf_obj 文件是否存在（尝试 lib64 和 lib 路径以兼容不同系统）
echo "  → 检查 bpf_obj 文件..."
BPF_OBJ_DIR=""
for candidate in "/usr/lib64/joblens/bpf_obj" "/usr/lib/joblens/bpf_obj"; do
    if ls "${candidate}"/*.bpf.o >/dev/null 2>&1; then
        BPF_OBJ_DIR="${candidate}"
        break
    fi
done
if [ -n "${BPF_OBJ_DIR}" ]; then
    echo "    PASS: bpf_obj 文件存在: ${BPF_OBJ_DIR}"
    ls -la "${BPF_OBJ_DIR}"/*.bpf.o 2>/dev/null || true
else
    echo "    FATAL: bpf_obj 文件不存在"
    echo "    已检查路径: /usr/lib64/joblens/bpf_obj/   /usr/lib/joblens/bpf_obj/"
    echo "    提示: RPM 安装可能未正确包含 eBPF 对象文件"
    exit 1
fi

# 7b. 检查 eBPF 程序是否已加载到内核
echo "  → 检查 eBPF 程序加载状态..."
sleep 2  # 给 JobLens 一点时间加载 eBPF 程序
BPF_LIST=$(bpftool prog list 2>/dev/null | grep -i joblens || true)
if [ -n "${BPF_LIST}" ]; then
    echo "    PASS: joblens eBPF 程序已加载:"
    echo "${BPF_LIST}"
else
    echo "    FATAL: joblens eBPF 程序未加载到内核"
    echo ""
    echo "    诊断信息:"
    echo "    === bpf_obj 目录内容 ==="
    ls -laR "${BPF_OBJ_DIR}/" 2>/dev/null || echo "    (目录不存在)"
    echo "    === bpftool prog list (全部) ==="
    bpftool prog list 2>/dev/null | head -20 || echo "    (bpftool 不可用)"
    echo "    === journalctl joblens (全部, 搜索 error/warn/bpf) ==="
    journalctl -u joblens --no-pager --since "30 minutes ago" 2>/dev/null | grep -iE "error|warn|bpf|ebpf|fail" || echo "    (无相关日志)"
    echo ""
    echo "    可能原因:"
    echo "      1. JOBLENS_INSTALL_LIBDIR 编译宏与 RPM 安装路径不匹配 (lib vs lib64)"
    echo "      2. 内核缺少 BTF 支持 (检查 /sys/kernel/btf/vmlinux)"
    echo "      3. eBPF 对象文件损坏或架构不匹配"
    echo "      4. JobLens 启动时 eBPF 加载失败 (检查 journalctl -u joblens)"
    exit 1
fi

# ============================================================================
# 完成
# ============================================================================
echo "============================================"
echo "  JobLens 部署完成: VM2 (worker)"
echo "  - Agent RPC socket: /var/JobLens/rpc.sock"
echo "  - LevelDB:          /var/JobLens/job.db"
echo "  - 输出日志:          ${OUTPUT_LOG}"
echo "  - 健康检查端口:      7592"
echo "============================================"
