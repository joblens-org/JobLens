#!/usr/bin/env bash
# Source from core runners. Outside the gate the ordinary timeout behavior is
# unchanged; inside the gate the helper records each real test process result.
# shellcheck disable=SC2154 # root is set by every caller before sourcing.
gate_run_test() {
    if [[ -n ${JOBLENS_GATE_TEST_RESULTS:-} ]]; then
        python3 "$root/tests/integration/gate_core_test.py" "$@"
    elif [[ ${JOBLENS_GATE_TEST_MODE:-} == namespace-race ]]; then
        local seconds=$1
        shift
        timeout "$seconds" unshare --user --map-root-user "$@"
    else
        timeout "$@"
    fi
}

# An optional capability not attempted in this slot is separate from a passing
# test process; it cannot supply the required native-test completion handshake.
gate_record_optional() {
    if [[ -n ${JOBLENS_GATE_TEST_RESULTS:-} ]]; then
        python3 "$root/tests/integration/gate_core_test.py" --optional "$@"
    else
        printf 'Optional %s: %s (%s)\n' "$1" "$2" "$3"
    fi
}
