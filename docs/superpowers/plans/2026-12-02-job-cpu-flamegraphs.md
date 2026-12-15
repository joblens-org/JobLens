# Job-level CPU Flamegraphs Implementation Plan

> Execute inline in this isolated chat once GPT-6.2 Astra explicitly approves. Use TDD; steps use checkboxes for tracking.

**Goal:** Collect opt-in, job-isolated on-CPU samples and blocking-time flamegraph stacks.

**Architecture:** one periodic `JobFlamegraphCollector` type, two independently configured mode instances. Private BPF resources; reuse existing job-attribution map FDs without taking ownership. Shared bounded stack reduction and output contract.

**Tech Stack:** C++17, eBPF CO-RE and existing libbpf/native writers; GitHub Actions EL9 KVM with real HTCondor/Slurm.

**Spec:** [Job-level CPU flamegraph design](../specs/2026-12-02-job-cpu-flamegraphs-design.md).

## Global constraints

- Default off; no dependencies, shared map mutations, schema/Trigger changes, or local integrations. Do not publish raw virtual addresses.
- Caps: 64 bindings, 8192 verified PIDs, 4096 pending sleepers (OFF, `pending_limit` 8–4096, default 4096), 8192 recycling TID locator keys (OFF), 4 MiB ring, 16 user/16 kernel frames, 64 folded rows/job + overflow, drain ≤2048 samples once every 250ms/mode. `sample_hz` 1–99 default 49; `min_block_us` 1–1,000,000 default 1000; `max_offcpu_per_cpu` 1–200 default 100. Reject wrong-mode options; ordinary `freq` schedules collection, not kernel sampling.

### 1. Portable ABI and reduction

Files: `include/ebpf/job_flamegraph.h`, `include/collector/job_flamegraph_profile.hpp`, `src/collector/job_flamegraph_profile.cpp`, `tests/integration/{job_flamegraph_profile_test.cpp,run_job_flamegraph_profile_test.sh}`, `tests/gate/catalog.yaml`.

Interface: fixed `job_flame_sample` (JobID/cookie/member epoch/TGID, positive weight, comm, validated bounded arrays of Linux user build-ID frames and kernel IPs); `joblens::flamegraph::Options::parse(json)`; `Window::add(sample, kernel_symbols)` and `Window::take()` for one JobID/cookie. Consume ring only through validated shape/identity. `take` advances once, no replay.

- [ ] Write/fail/pass portable unit cases: produce `own;u:<id>+0x10;k:wait 7\n` from known synthetic frames; cross-cookie/cross-JobID samples leave it unchanged; deterministic A drains B, then detach/reattach B before its own take: A gets nothing from B, new B never gets old B data; no raw unresolved addresses; malicious delimiters/control chars sanitized; 65 distinct rows preserve total with overflow; `take()` again is empty; reject impossible lengths/weights and wrong-mode config (`sample_hz: true`, `sample_hz: 100`); reject incomplete/foreign-boot/changed-start evidence, disabled or stale membership epoch, conflicting pid/cgroup owners and cgroup-only sibling scope; same-boot PID-only remains valid. Retire unique payload keys without deleting replacement keys for reused TIDs. Synthetic kallsyms data only.
- [ ] Add `core.job-flamegraph-profile` always, test via `gate_run_test` like existing runner. Run only this pure unit locally (no daemon/BPF). Save RED/GREEN commands and reason. Compile failure is not a behavioral RED.

### 2. Kernel capture and collector

Files: `src/ebpf/job_flamegraph.bpf.c`, ABI above, `src/collector/job_flamegraph_collector.cpp`, `include/collector/job_flamegraph_collector.hpp`; loader may split into paired `job_flamegraph_bpf.*`. Docs `doc/job_cpu_flamegraphs.md`, `config/config.example.yaml`.

Interface: `JobFlamegraphCollector : IPeriodicJobCollector` (`init`, `collect`, `on_job_removed`, `deinit`, `output_channels`); active cookie/diagnostics, verified PID allow, pending sleepers, bounded private event ring. Only periodic work touches PID batches. Remove revokes cookie before new output; a new attachment cannot use the old one.

- [ ] Write remote test and required-case wiring (task 3) before implementing. Add pure tests for ABI/helpers where independently observable.
- [ ] Implement mandatory TGID + exact ProcessIdentity proof, cgroup as veto only; acquire/reuse pins without creating. Hooks disarm on update/removal; `collect` validates missing/reused membership even without hook. Attach selected mode only, original context passed to fixed per-CPU scratch helper; signed byte lengths checked. OFF completes `next_pid` first and reclaims exact retired/orphaned `(TID,cookie,since_ns)` keys via bounded cursor, never locators from userspace. Perf uses exact online CPU list, rollback and `CLOEXEC`. Carry BSD source and binary notices; no GPL-only copies.
- [ ] Wire periodic scope refresh, length/epoch/owner validation, independent per-job windows and bounded drains (libbpf callback-stop budget supports pre-1.5; consume position commits callback record); filter queued records by cookie, route through existing native writers, include health counters and no replay across partial rejection. Object/Fd/Link RAII, teardown idempotent. Document sample-vs-ns, build-ID offsets, render, coverage and operational bounds.
- [ ] Local: `cmake --preset rpm-system-deps -B <scratch> && cmake --build <scratch>` (static compiler evidence only), inspect BPF sections, list collector, run pure unit and `git diff --check`. Do not start BPF/service/system locally.

### 3. Hosted gate and delivery

Files: `tests/integration/test_cases/{test_job_flamegraph_flow.py,utils.py}`, `tests/integration/test_jobs/job_flamegraph_gate_workload.py`, `tests/integration/presets/{alm9-kernel-attribution.yaml,configs/joblens_core_kernel_attribution.yaml}`, `tests/gate/catalog.yaml`.

- [ ] Reuse `gate_workloads`, exact scheduler/process/job pairing, file cursor, flush/status/cleanup helpers. Run a known ELF spin loop and one-shot nanosleep in the worker, with test-only `gcc`/`readelf` if not preinstalled (no runtime dependency). Compare ON frame to the known built executable/DSO and OFF to its known ELF or libc ID; require separate window(s) with own sample count and measured monotonic 180ms OFF duration (≥160 ms and ≤ measured duration + 50ms, separately marked stack, no unrelated repeats). Assert unique ≤15-byte comm strings; capture target vs control and exercise ON-only, OFF-only, unselected, and both modes. Force old-marker FIFO blocking plus enough sleeping TIDs to fill a test configurably small pending map; observe B `pending_full`, revoke A, verify B recovers within a sweep/30s while old A sleeps, reattach A, release old wait and assert old marker never leaks into new A or B. Cleanup only owned workload/test outputs; preserve both existing NewIO cases unchanged in scope.
- [ ] Register `test_cases/test_job_flamegraph_flow.py::test_job_cpu_flamegraphs[condor]` and `[slurm]` in `tests.required_cases` and include ordinary entry; map new paths to kernel risk. No change to gate rules or existing assertions.
- [ ] Commit scoped files to `codex/job-cpu-flamegraphs`, push to `opensrc`, create draft PR to `develop`, attach it, inspect same-attempt GitHub Actions plan/aggregate and VM JUnit/RPM identity for GitHub merge SHA. Report separate integration results and actual merge rule/approval state; leave draft and unmerged.
