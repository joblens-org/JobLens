#!/usr/bin/env bash
# Source from core runners. Outside the gate the ordinary timeout behavior is
# unchanged; inside the gate the helper records each real test process result.
# shellcheck disable=SC2154 # root is set by every caller before sourcing.
gate_run_test() {
    if [[ -n ${JOBLENS_GATE_TEST_RESULTS:-} ]]; then
        python3 "$root/tests/integration/gate_core_test.py" "$@"
    else
        timeout "$@"
    fi
}
