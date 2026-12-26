# Bounded retry for dnf installs against transient mirror/network failures.
# Callers run under `set -euo pipefail`; this helper returns non-zero after the
# final attempt so provisioning still fails closed.
dnf_install_retry() {
    local attempt attempts=${DNF_RETRY_ATTEMPTS:-3} delay=${DNF_RETRY_DELAY:-10}
    for ((attempt = 1; attempt <= attempts; attempt++)); do
        if dnf install -y "$@"; then
            return 0
        fi
        echo "dnf install failed (attempt ${attempt}/${attempts}): $*" >&2
        if [[ $attempt -lt $attempts ]]; then
            sleep $((attempt * delay))
        fi
    done
    return 1
}
