"""Independent blank-install and actual legacy-store upgrade in disposable VMs."""

import os
import shlex

from upgrade_guest import run_independent_flows


def guest(client, action, *args):
    command = "python3 /vagrant/upgrade_guest.py " + " ".join(shlex.quote(arg) for arg in (action, *args))
    result = client.sudo(command, hide=True, warn=True, timeout=1100)
    print(result.stdout, end="", flush=True)
    if result.exited:
        raise RuntimeError(f"{action} exited {result.exited}: {result.stderr[:1000]}")


def test_preserves_legacy_store_and_rolls_back(controller, worker):
    candidate = "/vagrant/rpms/" + os.environ["JOBLENS_UPGRADE_CANDIDATE"]
    baseline = "/vagrant/rpms/baseline/" + os.environ["JOBLENS_UPGRADE_BASELINE"]
    candidate_sha = os.environ["JOBLENS_UPGRADE_CANDIDATE_SHA256"]
    baseline_sha = os.environ["JOBLENS_UPGRADE_BASELINE_SHA256"]
    baseline_tag = os.environ["JOBLENS_UPGRADE_BASELINE_TAG"]

    def raw_install():
        guest(controller, "install-default", candidate, candidate_sha)
        guest(controller, "inspect-default-raw", candidate)

    def actual_upgrade():
        guest(worker, "install-old", baseline, baseline_sha, baseline_tag)
        guest(worker, "upgrade-flow", baseline, baseline_sha, candidate, candidate_sha)

    def default_diagnostic():
        guest(controller, "prepared-default-flow", candidate)

    def raw_and_diagnostic():
        try:
            raw_install()
        except Exception:
            try:
                default_diagnostic()
                print("prepared_default_result=PASS (diagnostic only)", flush=True)
            except Exception as exc:
                print(f"prepared_default_result=FAIL: {type(exc).__name__}: {exc}", flush=True)
            raise

    errors = run_independent_flows(raw_and_diagnostic, actual_upgrade)
    assert not errors, f"independent branches failed: {errors}"
