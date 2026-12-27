# JobLens Changelog

## v0.5.3 (2026-12-27)

### Fixed

- Keep heavy folded stacks when a profile hits its output limit. Timed flamegraph previews now show the highest-weight stacks first. ([#44](https://github.com/joblens-org/JobLens/pull/44))
- Retire manually registered HTCondor jobs when the starter has exited, the slot cgroup is confirmed removed and no member process is alive or unverified. Watchers also accept `auto_add: false` as `"off"` after YAML rewrites, keeping job maintenance active. ([#48](https://github.com/joblens-org/JobLens/pull/48))

### Changed

- Reduce CPU and file sampling work by parsing only the required procfs fields. Power accounting reads the incoming task directly on scheduler switches. ([#49](https://github.com/joblens-org/JobLens/pull/49), [#50](https://github.com/joblens-org/JobLens/pull/50))
- Read NewIO and FSMetadata latency histograms together with job counters. NewIO skips file detail scans when details are disabled. If detail allocation fails, job totals still advance and details are marked incomplete. ([#51](https://github.com/joblens-org/JobLens/pull/51))
- Reduce File I/O probe setup and skip unnecessary lookups for tasks outside the job. Multi-operation captures share an exit program on kernels with tracepoint cookie support. ([#47](https://github.com/joblens-org/JobLens/pull/47), [#52](https://github.com/joblens-org/JobLens/pull/52))
- Reuse one validated table of up to 300,000 kernel text symbols across On-CPU and Off-CPU captures until Core exits. ([#53](https://github.com/joblens-org/JobLens/pull/53))

### Upgrade notes

- Upgrade or roll back Core and its BPF objects together. The private I/O map layouts changed; the public latency histograms still have 64 buckets.
- Lower setup CPU does not guarantee shorter job wall time. In a 2-vCPU KVM test, the workload ran slower during Off-CPU capture. As before, a blocked thread that does not resume before the capture deadline can trigger `open_interval`. See [#53](https://github.com/joblens-org/JobLens/pull/53) for measurements.

[Compare 0.5.2 with 0.5.3](https://github.com/joblens-org/JobLens/compare/ver-0.5.2...ver-0.5.3)

---

## v0.5.2 (2026-12-24)

### Fixed

- NewIO and FSMetadata now count only jobs selected for each collector. They validate syscall layouts against the running kernel to prevent incorrect accounting on kernels such as EL9.8. ([#37](https://github.com/joblens-org/JobLens/pull/37))
- CPU profiles distinguish truncated stacks from exact fits, report unresolved frames and sample loss, and split large folded stacks across records. Point captures retain the correct target state after a normal stop. ([#38](https://github.com/joblens-org/JobLens/pull/38))
- Slow probes have more time to start before timing out. Sampling still starts only after the probe is ready. Startup failures include a reason when available. ([#39](https://github.com/joblens-org/JobLens/pull/39))
- File I/O summary captures drain samples without returning extra detail records that made valid summaries appear incomplete. ([#40](https://github.com/joblens-org/JobLens/pull/40))
- Empty off-CPU captures report partial coverage when the pre-start scan found non-runnable threads or could not finish. The new `off_cpu_start` counts describe thread states, not a cause or duration of blocking. ([#41](https://github.com/joblens-org/JobLens/pull/41))

### Changed

- Reduce I/O and scheduler probe overhead. Disabling I/O process details also skips per-process and per-file counter updates in the kernel.
- CPU profiles now retain up to 64 user and 32 kernel frames by default, configurable via `user_depth` and `kernel_depth`. Deeper stacks use more memory and reduce burst capacity; monitor `ring_full` under load.
- The capture startup budget increases from 5 to 20 seconds. Trigger can follow a capture for up to 88 seconds.

### Upgrade notes

- Upgrade or roll back Core and its BPF objects together. Check kernel BTF, readable syscall tracefs formats, BPF task storage and typed fork tracepoint support before rollout. See [kernel compatibility](https://github.com/joblens-org/JobLens/blob/ver-0.5.2/doc/ebpf-kernel-compatibility.md).

[Compare 0.5.1 with 0.5.2](https://github.com/joblens-org/JobLens/compare/ver-0.5.1...ver-0.5.2)

---

## v0.5.1 (2026-12-21)

### Added

- Add backward-compatible dynamic function and USDT count/span observations through the existing capture endpoint.
- Add bounded dynamic target policy controls with configurable duration and function/module blacklists.
- Add Condor and Slurm integration coverage for function count, USDT count, function wall spans, and USDT wall spans.
- Add low-overhead evidence quality, coverage, release, identity and accounting fields across the active CPU/memory, flamegraph, point, span, file-I/O, filesystem metadata, NewIO, network and GPU collectors.
- Add opt-in JobScope summaries for scheduler state, execution cgroup resources and block-I/O counters, with execution fencing and explicit unsupported/partial states.
- Add NodeScope CPU, memory, block-device and network pressure summaries that expose node-only aggregates without job or process identity fields.
- Add regression runners and develop-gate wiring for the new JobScope and NodeScope collectors.

### Fixed

- Keep new collector output compatible with FileWriter deployments by providing a text representation alongside document output.
- Fail closed on stale or incomplete execution cgroup identity, malformed cgroup counters, malformed pressure input and non-authoritative process membership instead of fabricating zero-valued evidence.

## v0.5.0 (2026-12-15)

### Added

- Capture a verified local job for a limited time without changing its persistent collection settings. The five built-in presets cover syscall counts, wall-clock spans, file I/O samples, and on-CPU and off-CPU folded stacks. Read the results by page or follow the NDJSON stream. The final receipt reports coverage, incomplete intervals and resource release.
- Discover configured capture presets and collector output routes without starting a probe. For HTCondor, callers can request the starter's attempt evidence alongside the local execution ID to distinguish a requeued job from its previous run.
- Subscribe to job-scoped collector output through the local FIFO StreamWriter and the authenticated Trigger relay. CPU and NewIO streams include observation windows and omit rates when there is no valid baseline.

### Fixed

- Keep Slurm membership within the correct job step, including nested cgroups, and retire the record when the bound step disappears.
- Allocate a distinct internal JobID when two known scheduler identities request the same number. Preserve duplicate detection for the same identity.
- Prevent concurrent timer changes from leaving duplicate deadlines or reporting running callbacks as queued.
- Create the default FileWriter log directory during installation so a fresh installation can write samples.
- Launch the Trigger's Gunicorn worker with the virtual environment Python and package `gunicorn.conf.py` as runtime code while preserving site YAML files and existing credentials; the RPM release was bumped to 2 so nodes already on 0.5.0-1 upgrade cleanly. ([#19](https://github.com/joblens-org/JobLens/pull/19))
- Accept a Condor `.job.ad` owned by the local account matching Core's recorded job owner, as written by newer HTCondor starters running as the job user, while keeping the existing starter, PID, execution, slot and host checks and rejecting symlinks and group- or world-writable files. ([#20](https://github.com/joblens-org/JobLens/pull/20))
- Complete manual Condor registration facts (owner, scheduler namespace, job-ad path and manager identity) synchronously before the record is published, preserve the manual record's zero discovery read order, and merge the first matching observation during refresh so an accepted monitoring registration is immediately profile-verifiable. ([#23](https://github.com/joblens-org/JobLens/pull/23), [#24](https://github.com/joblens-org/JobLens/pull/24))
- Throttle repeated collector initialization/attach failure logs and GPU NVML initialization failure logs while the collector remains unavailable. ([#23](https://github.com/joblens-org/JobLens/pull/23))
- Bump the RPM release to 3 so nodes already on 0.5.0-2 upgrade cleanly to the rebuilt 0.5.0 package. ([#23](https://github.com/joblens-org/JobLens/pull/23), [#24](https://github.com/joblens-org/JobLens/pull/24))

### Upgrade notes

- Install the Core and its matching BPF objects together: the NewIO detail map key now includes the process birth time. Use the matching Trigger for capture discovery, attempt evidence and streaming.
- Timed captures and the live relay are separate, opt-in features. Review the [capture configuration](https://github.com/joblens-org/JobLens/blob/ver-0.5.0/doc/point-capture-pilot.md) before enabling them. Existing persistent monitoring does not require either feature.

---

## v0.4.1 (2026-12-03)

### Fixed

- Manual job registration and heartbeat refresh now fill missing scheduler attributes on the existing record after confirming the same execution. Slurm jobs recover a missing cluster name and HTCondor jobs recover missing schedd information without changing their `JobID` or overwriting known attributes. New scheduler records without a resolvable cluster namespace are rejected. Previously written samples are unchanged. ([#5](https://github.com/joblens-org/JobLens/pull/5))

---

## v0.4.0 (2026-11-23)

### Job registry and persistence

- `JobRegistry` is now the single source of truth: discovery, registration, merge, removal and collection selection all happen under the record lock, and `JobStore` is reduced to a pure persistence service over LevelDB (`j:` records, `i:` identity index, `h:` archive, `c:` allocator high-water, `m:` metadata) with row codecs, atomic batch writes, tiered durability, recovery fencing and automatic ID allocation.
- Store schema is bumped to 5. An unmarked legacy database is quarantined to `<db>.legacy` on first open and only the allocator watermark is imported; row data is never migrated. Rollback steps and the JobID-reuse caveat are documented in `doc/jobstore_persistence_service.md` §7.
- Runtime projections (dynamic PID attribution, `presumed_live`, the attached collector set) are no longer persisted; they are rebuilt by discovery and re-observation after a restart.
- Scheduler discovery is open-world: the adapter name is the identity (`condor`, `slurm`, any new type), `job_registry_config.auto_discovery_types` is the explicit discovery switch, `capture_all` decides the admission gate, and a new type needs only a watcher and an adapter. A registered adapter exists for jobs from every source whether or not its watcher is enabled.
- The registration path is split into transactions by concern: facts are written in one commit, registration errors are typed, and retirement/archival follow the collection fact.
- Adapters are built once, from the resolved per-adapter settings, **before** the store restores rows, so a restored row decodes through the same settings-driven adapter instance the runtime uses. The kernel-attribution capability gate now always consults the adapter's declared trait.
- A periodic refresh completes and persists an execution-scope fact the record never carried (the slot cgroup / starter pid that became derivable only later), so a job registered before its member process was readable is repaired without re-registration; kernel attribution's reconcile then maps the cgroup. Only empty fact slots are completed — identity and the creation namespace stay frozen. When the record already carries its job-scoped cgroup, the refresh reads membership from that cgroup instead of from the starter's children file: on per-slot layouts the starter lives in the daemon cgroup, where its children only reach the wrapper and the whole execution scope would be dropped.
- Explicit registration evidence (`starter_pid` / `slots_cgroup_path` / `slot`) is accepted only when the cgroup is readable and provably job-scoped (never the shared daemon tree), the same proof the derived facts require. Explicit values win over derivation, never over that proof.
- Internal naming follows the semantics: `DiscoveryTypeSettings` became `SchedulerAdapterSettings`, `MaintenanceConfig::types` became `auto_discovery_types`, and its `enabled` flag became `auto_discovery_enabled`.

### Collection and output

- Collectors emit through explicit channels (`outputs: {document|text|metrics: [...]}`), mutually exclusive with the legacy `use_writers`; each writer declares the payload kind it accepts and bindings are validated at startup.
- Writers gained hard backpressure bounds (`max_pending_records`, `max_pending_bytes`, `max_record_bytes`); `ESWriter` splits bulks by serialized byte size and applies a retry budget with capped backoff.
- The legacy `IOUsageCollector` is removed (`io_collector` instance and the `job_fd_rw_stat` eBPF program); IO data comes from `NewIOUsageCollector` only.
- Scheduler watchers block on ring-buffer wakeups and register on the poll thread; the fixed-slice scan and the dead scan path are gone.

### Trigger

- The listen address now comes from the trigger configuration (`service.host` / `service.port`). `JOBLENS_TRIGGER_BIND` overrides the whole address, `JOBLENS_HOST` / `JOBLENS_PORT` override a single part, and the default remains `127.0.0.1:7592`.
- Manual Condor registration resolves the execution evidence in the Trigger (`ps` for the slot's `condor_starter`, `pstree` for its members, `/proc/<pid>/cgroup` from the first member) and forwards it as `starter_pid` / `slots_cgroup_path`; the core records those facts instead of re-deriving them, and falls back to scanning the request's member pids only when they are absent.
- Configuration files under `/etc/JobLens` now install as `0600` (root only); the `%post` scriptlet tightens permissions left by older releases.

### API

- The Trigger gained a v2 resource surface (jobs / collectors / writers); the v1 routes (`/joblens/job`, `/joblens/jobs`, `/joblens/condor_job`, ...) keep their legacy response shapes.
- Cluster identity fields are unified as `clusterName` / `clusterTag` / `JobNativeID`; query sides can transition on either spelling.
- Job group fields flow through Condor/Slurm collection, persistence, RPC and the Prometheus output.

### Breaking Changes

- `job_registry_config.types` was renamed to `job_registry_config.auto_discovery_types`. A configuration that still carries `types` fails configuration resolution at startup: the error names the new key and the discovery/maintenance stack stays disabled (the service still starts and answers RPC). Silently ignoring the old key would turn discovery off without a word. Update the deployed configuration before upgrading.
- The key's meaning is now strictly "which discovery watchers start". Every registered scheduler adapter is assembled at startup whether or not its watcher is enabled, so manually registered (Trigger / RPC) and restored jobs of a scheduler with discovery off still get their typed facts, per-record refresh, identity and kernel attribution. Previously the adapter for such a scheduler existed only as a lazily built default-configured fallback.
- The heartbeat status replaced `configured_types` with two fields: `configured_adapters` (every assembled adapter) and `auto_discovery_types` (the watchers that are armed). A consumer reading `configured_types` must switch to `auto_discovery_types`.
- Config vocabulary: discovery switches are `job_registry_config.auto_discovery_types` / `.capture_all` / `.reconcile_interval_sec` (no nested section); collector `use_writers` became `outputs`; watcher `auto_collect` / `use_rules` became the `auto_add` tri-state; rule file names must start with the adapter name (`condor*` / `slurm*`).
- A legacy LevelDB store is quarantined under a new name; rollback requires stopping the service, swapping `<db>.legacy` back and reinstalling the old version.
- `io_collector` is gone: remove the instance, `io_collector_config` and the ES `indexs` entry, or jobs referencing it fail to bind.
- ES identity keys were renamed (`JobNativeID` / `clusterName`); query sides must follow or use the dual-key transition.
- This release carries all 0.3.8 security hardening (Trigger loopback default + bearer token, Lua sandbox, etcd TLS, tightened permissions); upgrading straight from 0.3.7 introduces those breaking changes as well.
- `/etc/JobLens` configuration files are now `0600`; non-root operators can no longer read them.

### Documentation

- New `doc/jobstore_persistence_service.md` (store boundary, schema lifecycle and rollback), `doc/job_watcher_integration.md` plus its Chinese edition (how to add a scheduler type), and `doc/scheduler_namespace.md` (Condor namespace semantics); the configuration manual and API docs were updated.

## v0.3.8 (2026-11-08)

### Security Hardening

- **Trigger control plane**: the HTTP gateway now binds `127.0.0.1:7592` by default (`JOBLENS_TRIGGER_BIND` overrides) and requires a bearer token (`JOBLENS_TRIGGER_TOKEN`) for every endpoint except `/`, `/metrics`, `/trigger/health` and `/joblens/healthy`. With no token configured, protected endpoints fail closed with 503 instead of allowing access. Debug mode is refused on non-loopback addresses, and config-triggered core restarts are debounced.
- **Lua rule sandbox**: only `base` (without `load`/`loadfile`/`dofile`/`require`/`collectgarbage`), `string`, `table` and `math` are exposed. `io`, `package`, `os` and `debug` are not loaded, so rules cannot read files, load native libraries or execute commands. Rule execution has an instruction budget (2M) and a memory-delta budget (32 MB); rule files are capped at 256 KB.
- **Rule path safety**: rule names from etcd/RPC must be a single safe filename and are validated against the rules directory with `weakly_canonical` both in C++ and in the Trigger.
- **etcd**: connections require TLS and credentials by default (`JOBLENS_ETCD_*`); missing certificates refuse the connection instead of silently falling back to plaintext.
- **Packaging/permissions**: config files install as `0640`, `/var/JobLens` as `0700`, `/var/lib/joblens` as `0750`; both units set `UMask=0077`, `LimitCORE=0`, `NoNewPrivileges`, `PrivateTmp` and `RestrictSUIDSGID`. `%post` tightens permissions left by older versions and generates a Trigger token in `/etc/JobLens/secrets.env` (0600) when none exists.
- **FileWriter**: refuses symlink targets and, when running as root, world-writable parent directories.
- **RPC**: sends no longer wrap a negative `send()` into `size_t`; requests larger than 4 KiB are drained instead of truncated, with an 8 MiB cap.
- **Dependencies**: Trigger dependencies are locked with hashes (`trigger/requirements.lock`, `pip install --require-hashes`); build-time downloads are verified with sha256.
- **Trigger hardening**: no `shell=True` command construction, 5xx responses return only `internal error` + `request_id`, and `JOBLENS_UPGRADE_TOKEN` is no longer hardcoded.
- **Privacy**: `IOUsageCollector` no longer emits per-fd file paths or mount points unless `collect_file_paths: true`.

### Breaking Changes

- Trigger defaults to loopback; remote callers need an SSH tunnel or an explicit `JOBLENS_TRIGGER_BIND`.
- Trigger HTTP auth is on by default; scripts calling protected endpoints must send the bearer token.
- 5xx bodies no longer contain internal error text; use the `request_id` in the logs.
- IO file paths are off by default.

### Documentation

- Added `doc/security.md` (trust boundary, hardening baseline, upgrade notes) and a Lua sandbox regression runner.

---

## v0.3.7 (2026-10-22)

### Scheduler Correctness and Observability
- Fixed unbounded timer-queue growth when collectors ran slower than their period: `TimerScheduler` previously pushed a callback copy every tick, so a collector blocked for 60 s at 20 Hz queued 1200 duplicate callbacks, each re-contending the same collector lock and able to saturate the entire worker pool. Each timer now keeps at most one queued-or-running callback: a tick arriving while the timer is busy increments `skipped_runs` instead of enqueueing, the ready queue stores timer handles with an upper bound of the number of registered timers, and an overloaded scheduler (deadlines persistently overdue) releases its scheduling lock once per tick so workers, status queries and `cancelTimer` are not starved (`48996ab`).
- Added scheduler/collector/job status visibility through new read-only core RPC methods `CollectorScheduler/status` and `CollectorScheduler/collector_status`, bridged as the bounded HTTP endpoint `GET /joblens/collectors/status`: a per-timer view (idle/queued/running, queued/running durations, `skipped_runs`/`completed_runs`/error counts, worker index), per-collector operations (`init`/`callback`/`lookup_job`/`wait_collector_lock`/`collect`/`write` with success/error counts, last duration, in-progress entries and job attribution including `current_job` with stage), and scheduler-level worker/queue statistics. Snapshots copy observational data under short-held locks and render JSON outside them, so the status RPC stays sub-millisecond while callbacks block and remains readable after scheduler destruction (`48996ab`).

### CPUMemCollector Fixes
- Fixed alive-PID baselines being dropped under low-frequency sampling: baselines exceeding the 300 s TTL are now verified against `/proc/<pid>/stat` and removed only after confirming the process is gone or its `starttime` changed; baselines are retained on permission or parse failures. Added regression tests covering long-period sampling, PID reuse, and stat read failures (`81afb08`).

### IO Detail Collection
- Fixed IO detail collection blocking on remote filesystems: `IOUsageCollector` and `NewIOUsageCollector` no longer call `stat()` on `/proc/<pid>/fd` targets, which could hang the entire collect cycle in remote filesystem authentication (for example AFS); file paths are resolved with `readlink` only and mount information via `/proc/<pid>/mountinfo`. Two downstream-visible behavior changes: file details are no longer restricted to regular and block devices (directories and deleted-but-open files now appear), and the legacy `pos` field — which reported file size rather than the current file offset — is now JSON `null` and text `unknown`. `FileIOInfo` is value-initialized to drop the stale `st_size` dependency (`28f811f`).

### Documentation
- Rewrote `doc/collector_scheduler_status.md` for the new status API and added an IO file metadata section to `doc/configuration.md` (`e078b32`).

---

## v0.3.6 (2026-09-30)

### CPUMemCollector Fixes
- Fixed `cpuPercent` being inflated for jobs sampled later in the same tick: the system-wide `/proc/stat` baseline is now cached per PID, so `Δproc` and `Δtotal` cover the same interval (`8db5461`).
- Stale per-PID baselines are now pruned (300 s TTL, swept at most once per minute) and released on `deinit()`, preventing unbounded growth of `pid_state_dict` (`221a434`).

---

## v0.3.5 (2026-09-29)

### Job Discovery Correctness
- Fixed `get_ppid_of()` reading the `pgrp` field instead of `ppid` while parsing `/proc/<pid>/stat`: HTCondor makes each job process its own process-group leader (`pgrp == pid`), so `starter_pid` was recorded as the job's own PID, then filtered out of the cgroup PID list, leaving `JobPIDs` empty and triggering the `job has no running process, delete it` path about 200 ms after discovery. The Slurm `stepd_pid` resolution and the parent-process check in `get_slurm_job_pids()` were affected the same way (`2429a94`).

### Job Event Drop Observability
- Added a per-CPU `job_event_stats` map to the `job_pid_track` BPF program (slot 0 = overflow drops, slot 1 = successful enqueues) incremented in `push_event`, so events silently discarded when `job_event_rb` is full are now countable instead of corrupting `Job.JobPIDs` without any log; `JobPidTracker` sums the slots across CPUs and exposes `pushed_events()`/`dropped_events()` (`a2db35e`).
- Added the `JobRegistry/pid_tracker_stats` RPC returning `running`/`pushed_events`/`dropped_events`, and the reconcile cycle now logs a warning when new drops appear, making ringbuf overflow directly observable rather than something to be inferred after the fact (`b2af9bf`).
- Added `GET /joblens/pid_tracker/stats` to the Trigger as the HTTP bridge for the RPC above (`6ee1413`).

### Network Usage Collector Correctness
- Extracted `SafeRate` so TCP counter regressions (reset or wrapped statistics) and zero-length intervals report a rate of `0` instead of an abnormal value (`e6cb77a`).
- Mixed the socket inode into the connection hash: the previous four-tuple-only key made a recycled four-tuple inherit the stale baseline of the previous connection (`e6cb77a`).
- Bounded `connection_state_dict` with a 300 s TTL, swept at most once per 60 s, replacing unbounded growth over long-lived collectors (`e6cb77a`).

### Hardware Inventory Correctness
- Reworked Trigger GPU discovery to match PCI class codes (`lspci -nn -d '::0300'/'::0301'/'::0302'/'::0380'`, with a fallback that filters the full output on `[03xx]:` for older `lspci`), replacing the textual `grep '(vga|3d|display)'` scan that misread `3DNAND` in NVMe names and `Root Port 3d` PCI bridges as GPUs (`124a7f6`).
- Excluded BMC graphics adapters (vendor IDs `102b`/`1a03`/`19e5` and known name keywords) such as Matrox/ASPEED/Huawei iBMC from the compute-GPU list, switched vendor detection to a word-boundary regex so substrings like `ati` no longer match unrelated names, and strip trailing `[vendor:device]`/`(rev xx)` suffixes from the model name (`124a7f6`).

---

## v0.3.4 (2026-09-23)

### Collector Correctness and CPU Accounting
- Fixed `CPUMemCollector` reporting astronomical `cpuPercent` values (up to ~1e15) when a PID was recycled: track per-PID `starttime`, reset the baseline on PID reuse, skip the delta when `utime+stime` regresses, and compute the `/proc/stat` delta once per cycle instead of per PID, preventing unsigned 64-bit underflow across jobs sharing the singleton collector (`9c3775e`).
- Fixed `NewIOUsageCollector` deleting still-unseen FDs when a dump was partial or a PID was reused: track dump completeness and compare emitted FDs before removing entries (`3a97014`).
- Commit rate baselines only after all cancellable work, use RAII for netlink and directory handles, and charge a consumed power sample once per cycle across jobs (`5da4536`).
- Added `cluster_name` and `clusterTag` to persisted job information for both Condor and Slurm (`e1695a6`).

### Collector Performance and Robustness
- Read the system CPU counters once per Job and cache `CLK_TCK`; use non-blocking netlink with `EINTR`/`EAGAIN` retries in the socket-backed collectors (`1a393fe`).
- Refactored `NetUsageCollector` to track connection state in an `unordered_map`, parse `/proc/net` with `string_view`, and add socket namespace management and error handling (`f8d2160`).
- Downgraded high-frequency per-sample `debug` logs to `trace` across collectors and writers (`7e690b0`).

### Writer Performance
- Removed redundant `std::any`/JSON/tuple copies, resolve each collector's parser once per flush through a shared batch parser cache, index Prometheus PIDs while preserving output order, and drain accepted records on explicit shutdown or destruction (`d3279a0`).

### Regression Coverage
- Added a `CPUMemCollector` regression that fabricates `/proc/<pid>/stat` to cover PID reuse, counter regression, and normal growth.
- Added `NetUsageCollector` integration coverage for connection ownership, socket sharing, netlink/namespace races, and writer compatibility, plus a runnable entry point (`f8d2160`, `1a393fe`).
- Extended `NewIOUsage` cache regression for dump completeness, PID reuse, and same-PID cross-job isolation (`3a97014`).
- Added `PowerCollector` cache regression covering per-cycle energy accounting across jobs (`5da4536`).
- Added writer hot-path regressions for byte batching, buffering, and parser forwarding (`d3279a0`).

### Validation Scope
- Local verification: `cmake` + Ninja `RelWithDebInfo` build and `cpack -G TGZ` succeeded. The `CPUMemCollector` PID-reuse regression was confirmed to fail against the pre-fix code and pass after the fix.
- Unified RPM/TGZ packaging and cross-distro checks are performed by the `Release` workflow on the `ver-0.3.4` tag; they are not part of this local validation.

---

## v0.3.3 (2026-09-16)

### Elasticsearch Writer Delivery Hardening
- Reworked ESWriter bulk delivery to build per-document NDJSON entries and chunk requests by a byte budget (`max_bulk_bytes`, default 1 MiB) in addition to `batch_size`, keeping payloads within cluster limits when document sizes vary (`1300267`).
- Added bounded exponential backoff with jitter for retryable failures, configurable via `max_retries`, `retry_initial_backoff_ms`, and `retry_max_backoff_ms`; retryable HTTP statuses (408/429/5xx) and transport errors are retried, while permanent failures are dropped with a warning (`1300267`).
- Validated every Bulk item against its submitted document (item shape, status range, `_id` match) so partially failed batches retry only the failed documents and confirmed successes are never resent; ambiguous or inconsistent responses are treated as retryable instead of silently dropped (`1300267`).
- Added an overridable `BaseWriter::on_flush_error()` hook invoked outside the queue lock before the buffer is discarded, letting subclasses act on a failed flush without stalling the writer (`8eafeeb`).

### Collector Runtime Observability
- Added `CollectorRuntime` to track per-collector lifecycle phase, scope/config, job count, timer state, and per-operation (`init`/`deinit`/`callback`/`collect`/`write`) success/error counts and durations (`7bbd260`).
- Exposed `CollectorScheduler/status` and `CollectorScheduler/collector_status` JSON-RPC methods returning whole-scheduler or single-collector snapshots; operations are recorded through an RAII guard, including exception paths (`7bbd260`).
- Fixed `jobid_list` erase calls that omitted the container `end` iterator, and initialized `collector_state` fields to avoid undefined behavior (`7bbd260`).

### Performance and Correctness Fixes
- Eliminated duplicate collector/writer call counting by removing the extra perf counter increment in `CollectorRegistry` and `BaseWriter` (`b9e497d`).
- Indexed the NewIOUsageCollector FD snapshot cache by `job_id` so `collect()` and dead-PID cleanup no longer scan the entire cache (`c72b44d`).
- Initialized connection/process-state structs in NetUsageCollector and default member values in PrometheusExporterWriter to avoid undefined behavior (`ce298fc`).
- Corrected the `addJob` log field name from `type` to `native_id` (`10dfd31`).

### Regression Coverage and Documentation
- Added ESWriter regression coverage for byte batching, partial failure, permanent errors, timeout, exponential backoff, retry chunking, and invalid configuration, with a runnable entry point (`1300267`, `6ee0ac7`).
- Added collector/writer call-count regression coverage (`b9e497d`).
- Added NewIOUsage per-job cache index regression covering detail toggles, file details, rate baselines, same-PID cross-job isolation, ephemeral-process cleanup, and empty-cache refresh (`c72b44d`).
- Added CollectorRuntime status snapshot test coverage (`7bbd260`).
- Documented the ESWriter byte budget, backoff retry, and failure-handling semantics in the configuration manual (`0edc7a9`).

---

## v0.3.2 (2026-09-11)

### IO and Filesystem Metadata Fixes
- Fixed `lookup_hashmap_batch()` discarding valid final-batch entries when libbpf returns `-ENOENT`, restoring process/file details in NewIOUsageCollector and process details in FSMetadataCollector.
- Fixed HASH map cursor storage and address passing between batches, preventing spurious `EFAULT` failures and incomplete results for maps larger than one batch.
- Continue successful short batches until the explicit end-of-traversal result rather than assuming a short batch is the final batch.

### Trigger Robustness
- Recognize legacy RPC error arrays at the client boundary while preserving legitimate list responses. Unsupported writer info methods now reach HTTP 404 handling, and unavailable performance RPC methods reach HTTP 503 handling instead of response-parsing failures.
- Preserve Flask HTTP exceptions in collector/writer performance routes and retain the existing FIFO fallback when RPC function discovery fails.
- Harden Condor starter discovery with argument-vector `ps` execution, separate stdout/stderr, exact process-name and static/dynamic slot matching, PID validation, and explicit rejection of ambiguous starters. Preserve Docker container PID discovery.

### Diagnostics and Regression Coverage
- Added NewIOUsage configuration, eBPF load, cache, aggregation, cleanup, output, and ES serialization diagnostics, plus shared map batch return/count logging.
- Added 15 Trigger regression cases covering RPC errors, HTTP status handling, slot matching, malformed output, stderr isolation, and Docker container discovery.
- Added real-kernel HASH map regression tools for both collector key/value layouts, covering 0, 1, 1023, 1024, 1025, and 2051 entries with count, uniqueness, and field checks.
- Added live IO/metadata workload and verification scripts. Both test execution nodes passed detail-enabled and detail-disabled checks, including growing aggregates/rates and filesystem error statistics.

### Validation Scope
- The fixes were validated on Condor and Slurm test execution nodes using a pre-release `0.3.1` build with build ID `71097aa-fix004`. Live checks used manually registered PIDs, serialized document logs, and successful ESWriter HTTP responses; they do not constitute scheduler auto-discovery or browser validation.
- Real Condor Docker-universe end-to-end validation remains blocked by the test pool's `no match found` scheduling issue. The production source of the reported `I0911` parsing input remains unconfirmed.

---

## v0.3.1 (2026-09)

### Collector List Rework and Output Detail Control
- Reworked the collector list: removed the deprecated `ProcCollector` and added `cpumem_collector`, `io_collector`, and `net_collector` (`c02fd39`). **Breaking**: `ProcCollector` is no longer registered, so any configuration enabling it should be updated.
- Added `include_process_details` configuration to control process/file-level detail output for FSMetadataCollector and NewIOUsageCollector, replacing the previous `summary` flag (`deaab78`, `67ae7b4`).
- Removed the fs_metadata collector sample section from the minimal example config (`c31355a`).

### Per-Job State Isolation and Aggregation Fixes
- Isolated fs_metadata diff baselines by JobID and added per-job/per-process error-rate statistics, wired to the new Prometheus metric (`ba323d5`).
- Isolated NewIOUsageCollector ephemeral-process state and diff baselines by JobID, keyed file aggregation by `(mount_point, fs_type, path)`, and merged read/write mean/variance via the new `welford_utils` (`3195a2d`).

### Unified eBPF Object Resolution
- Added `resolve_bpf_obj()` to locate `.bpf.o` objects via a priority probe (`JOBLENS_BPF_OBJ_DIR` → `<executable dir>/bpf_obj/` → install layout), so manually-built binaries can load eBPF objects (`e941d12`).
- Migrated all collectors, Condor/Slurm watchers, and JobPidTracker to the unified resolver, removing hardcoded `bpf_o_path` members (`36a5bb4`, `71804e2`, `36c1068`, `56d6ea8`).

### New Common Utilities
- Added `mountinfo_utils` for unified `/proc/<pid>/mountinfo` parsing with octal-escape decoding and longest-prefix matching (`9974d1a`).
- Added `welford_utils` for online mean/variance merging with saturation and invalid-input handling (`42635b7`).
- Refactored `io_usage` onto `mountinfo_utils` (`e1a2b4c`).

### Trigger Resilience
- Added a `/etc/JobLens/trigger/config.yaml` → packaged example → built-in fallback chain plus `JOBLENS_CONFIG_PATH` override (`ca77433`).
- Made empty etcd configs non-destructive to the local config, and made local config writes atomic (backup → tmp → fsync → replace) with rollback support (`0526df2`).
- Unified `rpc_call()` to raise `RPCError` when the RPC client is unavailable, returning 503 instead of a 500 `AttributeError` (`3ae44a1`).

### Prometheus
- Exported `job_fs_metadata_errors_per_sec` error-rate gauges from the Prometheus writer (`26b93e7`).

---

## v0.3.0 (2026-08)

### Kernel-Side Job Attribution (eBPF Shared Pinned Maps)
- Introduced shared pinned-map infrastructure: `job_pid_track.bpf.c` pins the `pid2job`/`cgroup2job`/`job_event_rb` maps to bpffs (`/sys/fs/bpf/joblens`) for cross-`.bpf.o` reuse (`1345a60`)
- Added kernel-side `pid2job`/`cgroup2job` self-maintenance with fork/exit lifecycle tracking, so child-process attribution is propagated and cleaned up in-kernel (`9f85614`)
- Made `JobRegistry` own kernel job attribution via a new `JobPidTracker` that consumes fork/exit ringbuf events and runs a low-frequency reconcile loop (`797c54e`)
- Converted collectors to shared-map pure readers (PowerCollector no longer writes `pid2job` itself) with systemd bpffs mount/cleanup guarantees (`c7f657c`, `ee5ac1d`)

### New Collectors
- **FSMetadataCollector**: per-job filesystem metadata operation statistics (open/close/getattr/readdir/rename/unlink/xattr/fsync, etc.) with frequency, latency histograms, and error rates via eBPF, plus Prometheus metrics (`7af2168`, `bfa1b96`, `34f2809`, `1a7ea59`)
- **NewIOUsageCollector**: job/file-centric IO aggregation with VFS syscall-layer semantics, latency histograms, and ephemeral-process handling (`399604c`); removed the `use_ebpf` flag and improved speed calculation with floating-point precision (`1fc9ef6`, `03cd5c8`, `cea40e4`)

### Trigger and Runtime
- Removed the service-registration heartbeat interval and added gRPC fork support (`GRPC_ENABLE_FORK_SUPPORT` + `GRPC_POLL_STRATEGY=poll`) to prevent gunicorn worker fork core dumps (`5e6f348`)
- Added configurable log level resolved from the config file and the environment (`a3478f8`)
- Added initialization/destruction logging to DirectoryWatcher, NetLinkUtils, and TimerScheduler (`cf8b8bb`)

### Configuration and Build
- Added `normalize_cgroup_fs_path` to canonicalize cgroup filesystem paths (`bb09f44`)
- Added build metadata support (`BUILD_ID`/`BUILD_TIME`) propagated through CMake and the unified RPM build (`f319c31`)

### Bug Fixes
- Fixed FSMetadataCollector failing to load by correcting the `fstat` tracepoint name to `newfstat` (`fdd9295`)
- Fixed `cgroup2job` map leakage after job completion by caching `cgroup_id` on `Job` at add time instead of re-resolving at removal (`b90f591`)
- Fixed negative variance overflow in NewIO by switching to the correct Welford online algorithm (`a4123f7`)
- Fixed `lookup_hashmap_batch` EFAULT during concurrent map deletion by restarting traversal from the head (`00caf55`)
- Fixed the core service not auto-restarting after RPM upgrade by removing the `%preun` stop and the redundant `%postun` restart marker (`78fb246`)
- Added missing `rename`/`unlink` tracepoint hooks (non-`*at` variants) to FSMetadataCollector so those operations are collected (`08e782e`)

---

## v0.2.3 (2026-07)

### Patch Release - FileWriter Parser V2 and Collector Attribution Fixes
- Added FileWriter plain-text output support and migrated base/extended collectors onto the new FileWriter text parsing path:
  - Introduced the FileWriter write contract for plain-text output (`449f1c6`)
  - Migrated base and extended collector FileWriter parsing to the text parser flow (`0e8d60b`, `9da0ddb`)
  - Updated deployment, power, and core configuration documentation to describe plain-text FileWriter output (`41a473d`, `1e05820`)
- Added writer parser V2 context and routing support:
  - Added the writer parser V2 context interface (`45c8c63`)
  - Wired FileWriter and external writer parser V2 invocation paths (`7d4ca96`, `ea03f9f`)
  - Documented the writer parser context migration strategy (`65759c1`)
- Expanded FileWriter/parser regression coverage for output-file management, plain-text assertions, configuration conflict fallback, routing override mode, rotation close behavior, and FileWriter routing/close scenarios (`0043b67`, `004de52`, `71bf1b9`, `2e9722d`, `68bf981`, `a02ec7e`, `2b14406`)
- Improved collector/runtime attribution robustness:
  - Added Docker job support by extracting container names and resolving process PIDs (`11725ec`)
  - Added `tgid` fallback for thread-level energy attribution and skipped empty snapshots (`73e166e`, `0c2ca89`)
  - Added debugging context for disappeared processes during collector state handling (`0cad7b3`)
  - Renamed PowerCollector Elasticsearch fields with `sys_`, nested job fields, and `rapl_` prefixes to distinguish system/IPMI/RAPL metrics (`ecf713c`, `3b6799b`)
- Hardened release/RPM validation:
  - Added Fedora static EPEL dependency support and updated RPM verification/release steps (`dd15a04`)
  - Added Python ABI dependency validation so RPM artifacts match the build environment (`8d6646b`)

---

## v0.2.2 (2026-07)

### Patch Release - Trigger Gunicorn Fork-Safety Fix
- Fixed intermittent Trigger health-check failures caused by gRPC/etcd fork-safety issues in Gunicorn preload mode:
  - Disabled Gunicorn application preloading for `joblens-trigger` so etcd3/grpcio resources are initialized inside the worker process instead of being inherited from the master process after `fork()`
  - Avoided gRPC EventEngine `epoll_wait` `Bad file descriptor` errors leaking into `/joblens/healthy` responses when the health endpoint invokes `systemctl` via subprocess
  - Reduced risk of Gunicorn worker aborts caused by grpcio EventEngine state inherited across fork boundaries
- Unified runtime version reporting on `JobLens -v` and passed the packaging version into the Trigger Python package from the RPM spec build flow

---

## v0.2.1 (2026-07)

### Patch Release - Unified RPM Release and Upgrade Fixes
- Fixed release workflow compatibility with unified RPM packaging:
  - Added root-container `sudo` compatibility for Fedora/AlmaLinux release builds without requiring `sudo` to be installed
  - Generated TGZ artifacts from the built RPM install tree instead of stale build directories, with distro-specific names for matrix builds
  - Moved binary dependency diagnostics to the RPM-extracted tree so release jobs no longer depend on rpmbuild's temporary `BUILD` directory after cleanup
  - Tightened RPM verification for `/usr/bin/JobLens` and real `.bpf.o` objects under `lib`/`lib64` paths
  - Hardened checksum generation to fail when release artifacts are missing instead of producing an empty `SHA256SUMS.txt`
- Fixed unified RPM upgrade migration from the old two-package layout by stopping and disabling any pre-existing `joblens-trigger.service` in `%pre` before installing the unified package
- Kept the legacy `scripts/rpm/preinstall.sh` free of duplicate trigger migration logic; the unified RPM's actual install behavior remains defined in `scripts/rpm/joblens-unified.spec`

---

## v0.2.0 (2026-07)

### Power Monitoring
- **PowerCollector**: Added per-job power and energy attribution based on eBPF `sched_switch` tracing and RAPL energy counters (`c7fa630`)
  - Added `trace_sched_runtime` eBPF program and collector-side runtime accounting for job-scoped CPU time attribution (`0703e37`, `3bb8af2`)
  - Added IPMI-based `ipmi_power_watt` reporting for per-job power context (`6c5b10b`)
  - Added anomaly detection for stale BMC/IPMI readings while preserving measured values with warning logs (`ce16c28`, `ec39114`)
  - Switched BPF map dumping to `bpf_map_lookup_batch` for lower overhead (`43092c9`)
  - Introduced global cache with TTL derived from collector frequency; reduced TTL to 90% of interval to avoid stale deduplication (`132fbbe`, `61270c9`, `957955e`)
  - Fixed use-after-free crash in power energy computation (`dbfdf96`)

### Unified Packaging and Release Flow
- **Unified RPM package**: Consolidated Core and Trigger into one `joblens` RPM package (`cf19376`, `60966bd`)
  - Added unified RPM spec and build/verification scripts (`scripts/rpm/joblens-unified.spec`, `scripts/build-unified-rpm.sh`, `scripts/verify-unified-rpm.sh`)
  - Removed deprecated standalone Trigger RPM packaging files (`5d599bf`)
  - Switched CI/CD and deployment documentation to the unified RPM workflow (`fae27c9`, `1101bac`)
  - Used CMake presets for package builds and improved Fedora/AlmaLinux build environment compatibility (`af28d48`, `11fc00e`)
  - Fixed `bpf_obj` installation paths and systemd path leftovers to avoid `/lib`/`lib64` packaging residue (`f4d29f0`, `e30adbc`, `b9afc68`)
  - Added dynamic version injection for `rpmbuild` and fixed Python virtualenv ELF build-id conflicts (`13bc5a4`, `2b83c54`, `b6884ec`)

### Integration Test Infrastructure
- **AlmaLinux 9 integration framework**: Added Vagrant/libvirt-based dual-node integration test topology for HTCondor, Slurm, Trigger API, FileWriter schema, and performance baseline coverage (`c1fa1e5`, `39c821d`, `617ce92`)
  - Added VM provisioning scripts for common system setup, HTCondor, Slurm, and JobLens deployment (`7a319f0`)
  - Added pytest fixtures, SSH/API helpers, retry utilities, demo jobs, and orchestration Makefile targets (`f431481`, `83c2a52`)
  - Added preset schema, runtime environment loader, Vagrantfile template, and demo-job preflight (`53037f0`, `11d7e5f`)
  - Rewrote `run_preset` as a pure Python orchestrator with preset listing/matching, optional preset selection, diagnostics, log export, and cleanup support (`582230c`, `9917780`, `523d9cf`, `83626a5`)
  - Added manual Trigger tracking tests for HTCondor and Slurm jobs (`14d3c6a`, `7d5ace4`)
  - Added AlmaLinux 9 rule-engine integration preset and core config (`56cf871`)

### Collector and Writer Output
- **FileWriter parser**: Added parser support for multiple collector outputs with structured JSONL records and parser error handling (`7675f71`)
- **Writer parser de-duplication**: Consolidated ESWriter/FileWriter parser logic by delegating common parsing to FileWriter (`bb3bf92`)
- **Flattened writer JSON schema**: Moved job metadata fields to top-level JSON output for easier downstream indexing and validation (`709f501`)
- **Elasticsearch internal TLS option**: Added insecure SSL option for internal Elasticsearch deployments (`9c949d1`)
- **Parser failure handling**: Introduced ES parser-failure skip behavior, then reverted the change to preserve release behavior after validation (`0e8a758`, `d6304fa`)

### Trigger, Configuration, and Runtime Behavior
- **Trigger default behavior**: Added config-file existence checks so service registration and rule manager are enabled only when their required configuration is present (`0d6ad7c`)
- **Trigger route clarity**: Included `status` in `JobsListResponse` for clearer API responses (`848e18c`)
- **Trigger config path fix**: Corrected Trigger configuration path usage (`532d6fb`, `9eaa351`)
- **Core config templates**: Added missing `perf_window_size` and `default_use_writers` defaults to prevent service-mode startup/config errors (`8326909`)
- **Job owner propagation**: Populated job `owner`/`user` from `sub_attr` when adding jobs through RPC (`bcbb512`)
- **Condor BPF path fallback**: Added development-build BPF object path fallback for local Condor runs, later removed from RPM deployment path after unified packaging alignment (`143cc70`, `fb38f99`)
- **Scheduler deduplication**: Deduplicated `jobid` in `addJob2Collector` to avoid empty snapshots (`4a34590`)

### Rule Engine Security
- **Sandbox hardening**: Removed unnecessary headers and strengthened rule-engine sandbox behavior (`3942aa1`)

### CI, Diagnostics, and Developer Experience
- Added comprehensive GitHub Actions integration-test workflow and CI diagnostics for KVM/libvirt, Vagrant, RPM build, and runtime startup failures (`ab4ed16`, `28feba7`, `0a69a9d`, `533ef8c`)
- Added eBPF program loading verification and diagnostics for package/runtime validation (`9d0ea5a`)
- Added JobLens startup and journal log capture for deployment troubleshooting (`8339701`, `7e8cba3`)
- Improved RPM/TGZ verification coverage for system-dependency and self-contained build modes (`b356fb0`, `3f9e3cf`, `1721b1e`, `6040297`)
- Added `BUILD_ID` support to CI/release metadata (`751d847`, `c97ddab`)
- Made dependency/build helper scripts more container-friendly for CI and RPM build environments (`710d873`)

### Documentation
- Updated minimal deployment documentation for unified RPM installation and clarified configuration requirements (`1101bac`, `3376e76`)
- Added Chinese power solution comparison documentation for power attribution design references (`doc/power_solution_comparison_zh.md`)
- Updated project overview, RPM information, and resource requirements in README/deployment docs (`e5eb5bb`)

---

## v0.1.1 (2026-06)

### Patch Release
- Updated project version to `0.1.1` as a focused fix release (`63b6915`)

### Packaging and Upgrade Fixes
- Fixed runtime lookup path for `bpf_obj` files so installed packages can locate eBPF objects correctly (`aa590ce`)
- Fixed CMake packaging logic for install/package generation (`035f5f2`)
- Corrected RPM config-file attributes and upgrade handling so user-managed configuration is preserved during RPM upgrades (`fcc37fd`, `e82db68`)
- Added pre/post-install diagnostic handling for package installation and upgrade troubleshooting (`efd3fc1`)

### Configuration and Documentation
- Simplified `config.example.yaml` to a minimal default example for clearer first-time deployment (`49158db`)
- Updated configuration documentation to match the simplified example and current runtime behavior (`49158db`)

---

## v0.1.0 (2026-06)

### Open Source Release Preparation
- **Open source baseline**: Prepared JobLens for public release with Apache-2.0 license, refreshed English/Chinese README files, and aligned documentation with the open-source project structure (`72ab52d`, `ad1b706`, `30cdc2d`, `649ad11`)
- Removed legacy/private deployment scripts, old test utilities, GitLab-only CI config, and obsolete packaging files from the public tree (`e86863c`, `4dc3c37`)
- Switched default project documentation to English while keeping Chinese documentation available (`23f3588`, `426c649`, `1f03912`)

### Build and Dependency System
- **CMake packaging migration**: Migrated build and packaging flow to CMake/CPack with dedicated install and packaging logic (`75bdfb5`, `8bb4e3b`)
- Added `CMakePresets.json` and standardized local/CI build presets (`75bdfb5`, `8bb4e3b`)
- Replaced SQLite persistence dependency with LevelDB and removed SQLite-related dependency paths from the open-source build (`4dc3c37`)
- Added environment dependency installation script and fixed Ubuntu/AlmaLinux dependency gaps, including LevelDB and `nlohmann_json` discovery (`d9c3768`, `5c0840c`, `3e49c2d`, `9a198ea`)
- Added bpftool-based automatic `vmlinux.h` generation and removed generated `vmlinux.h` from git tracking to reduce repository size (`7b5b596`)
- Fixed CI build type/variable handling and bpftool installation robustness (`bdd7462`, `21127e2`, `76b50df`)

### RPM and Release Automation
- Added GitHub Actions CI/release workflows for building, packaging, uploading, and publishing release artifacts (`481b214`, `cb71539`, `a685ec8`)
- Standardized RPM packaging for Core and Trigger packages, including Python Trigger RPM packaging and RPM-compliant package metadata (`e74cdc2`, `864ff26`, `686f4a6`)
- Packaged default configuration into RPM artifacts and aligned package names/paths with the new naming convention (`c50f28f`, `705b4fc`)
- Added download retry support and release workflow fixes for artifact naming, release content, and package publishing (`c3b88c9`, `062f3b1`, `6b87f36`)
- Added multi-version dependency support in release/CI workflows (`5db12f4`)

### Trigger and Runtime Configuration
- Standardized Trigger startup configuration discovery so Trigger resolves its config path consistently across packaged and local runs (`ae32c04`)
- Updated Trigger README and runtime documentation to match the public package layout (`1f03912`, `1f1446b`)
- Added default config packaging and refreshed example configuration for service-mode deployment (`c50f28f`)

### Documentation
- Added and updated API documentation, configuration manuals, development guide, and minimal deployment suite docs for the open-source release (`30cdc2d`, `649ad11`, `1f1446b`)
- Added architecture and data-flow documentation assets for public project overview (`30cdc2d`)

### CI Stabilization
- Fixed multiple CI/release workflow issues across Ubuntu and AlmaLinux build environments, including package install, artifact verification, release upload, and rerun stability (`5897de5`, `34533f7`, `481537e`, `71e35f1`, `2ca05f6`, `bc322c5`, `e7c7356`, `f45b730`, `8ea9d36`, `bc4daac`)

---

## v0.0.19 (2026-05)

### Bug Fix - Missing sub_attr in requests causing silent collector failure
- **Root Cause**: When adding `job.condor`/`job.slurm` jobs via HTTP API, the `sub_attr` field was missing from requests, causing C++ side `json2JobOpt` to throw an `out_of_range` exception. `addJob` was never called and collectors never started, yet HTTP returned success (`c50c12f`).
- **Fixes**:
  - Added `sub_attr: Optional[Dict]` optional field to `JobRequest`/`CondorJobRequest`/`SlurmJobRequest` schemas (`schemas.py`)
  - `job_handler` auto-fills `sub_attr` defaults for condor/slurm types: condor gets `{cluster_id:0, proc_id:0}`, slurm gets `{job_id:JobID, step_id:0}`
  - `add_condorjob`/`add_slurmjob` include `sub_attr` when constructing requests (`tools.py`)
  - Check `status` field in `job_opt()` RPC return value; return 500 error on failure instead of silent success (`routes.py`)

### Bug Fix - findJob TOCTOU race condition crash
- **Root Cause**: Time window exists between read lock and write lock in `findJob`. With 8 concurrent timer threads, a job could be deleted by another thread, causing `jobs_.at()` to throw `_Map_base::at` exception (`11bb7cc`)
- **Fix**: Use `jobs_.find()` instead of `jobs_.at()` inside write lock section; gracefully returns `std::nullopt` when job is deleted during the gap (`job_registry.cpp`)

### Bug Fix - SQLite concurrent transaction error
- **Root Cause**: Multiple collector threads concurrently calling `findJob` → `delJob` → `end_job_in_db`, starting `SQLite::Transaction` concurrently on the shared `job_db` connection, triggering `cannot start a transaction within a transaction` error (`87f35e0`)
- **Fix**: Added `db_mtx_` mutex to serialize `job_db` transaction operations in `persist_new_job`, `update_job_info`, `end_job_in_db`, and `persist_job_id_counter` (`job_registry.hpp`, `job_registry.cpp`)

### RPM Package Fix
- Added `rm -f /var/JobLens/JobLens.lock` in `%post` phase of `joblens.spec` and `joblens-dev.spec` to clean up stale lock files from abnormal exits, preventing post-install service startup failure (`95d0b6f`)

### Service Registration Optimization
- Re-registration no longer unregisters first then registers; instead filters matching keys in the registry and updates them directly, reducing unnecessary etcd operations (`d1ad30c`)

---

## v0.0.18 (2026-05)

### Trigger Reliability Enhancement
- **Independent helper process architecture**: Refactored Trigger into a fully independent JobLens helper process, ensuring it can always start and serve status queries
  - Added Trigger self-status endpoints (`/` root path, `/trigger/health`) that do not depend on JobLens RPC (`4396b5f`)
  - Independent fault tolerance per component: RPC client, service registrar, Etcd client, ConfigManager, RuleManager — failure of any single component does not block overall startup
  - Components automatically degrade to local mode on failure, preventing cascading failures (`323ddec`)
- **Startup robustness improvement**: RPC connection failure no longer prevents Trigger startup; service remains running even when some features are unavailable
- **Startup fault tolerance**: Added exception handling in `tools.py` for missing config files and incomplete RPC configuration, preventing startup errors (`847ec34`)
- **Systemd policy adjustment**: Trigger startup failure no longer triggers repeated restarts; `Restart` changed from `always` to `no` (`64174b5`)

### Cluster Information Enhancement
- **Full cluster discovery**: Upgraded cluster discovery interface from flat label lists to structured data
  - Added `ClusterDiscoveryEntry` type with `type`, `tag`, `name` fields
  - HTCondor cluster name obtained via `condor_config_val COLLECTOR_HOST` with port number automatically stripped
  - Slurm cluster name obtained via `scontrol show config` `ClusterName`
- **`cluster_name` common attribute**: Added `cluster_name` field to Job struct
  - Condor jobs get cluster name from `COLLECTOR_HOST`
  - Slurm jobs get cluster name from `SLURM_CLUSTER_NAME` environment variable
- **clusterTag logic optimization**: Condor job `clusterTag` changed to parse `scheduler_name` from `GlobalJobId`, more accurately identifying scheduler instances (`5c63a6e`)

### Job Identification Enhancement
- **NativeJobID**: Added `NativeJobID` field to Job struct, storing the scheduler's native job ID
  - Condor format: `cluster_id.proc_id`
  - Slurm format: `job_id.step_id`
  - Database persistence supports `native_job_id` column with automatic migration for legacy table schemas (`1a9ce9f`)

### ES Writer Enhancement
- **Document unique ID**: ES writes generate deterministic `_id` in format `{cluster_name}_{clusterTag}_{NativeJobID}_{timestamp_ns}`, preventing duplicate data (`929a6af`, `e86051f`)

### Configuration and Bug Fixes
- **Config management adjustment**: ConfigManager disabled by default; use Puppet for configuration management instead (`df99a1f`)
- **etcd priority fix**: Fixed issue where `etcd_priority` set to `false` still actively synced etcd configuration, preventing unnecessary remote overwrites (`52e702a`)
- **Trigger version iteration**: Trigger version updated to `0.0.11` (`98227a1`)
- **Default config update**: Condor rule filtering disabled by default; ES index names simplified, `clusterTag` prefix variable removed (`197ee7a`)

---

## v0.0.17 (2026-04)

### GPU Monitoring
- **GPUUsageCollector**: Added GPU utilization collector with dynamic NVML loading for monitoring
  - Supports runtime loading of `libnvidia-ml.so` via `dlopen`, no hard dependency
  - Supports Compute and Graphics process matching
  - Supports SM utilization, memory usage, and GPU utilization collection
  - Supports `summary` mode for cross-process data aggregation
  - Compatible with ESWriter and PrometheusExporterWriter

### Multi-Cluster Support
- **Automatic cluster tag discovery**: Added `cluster_info.py` module for automatic HTCondor/Slurm cluster tag detection
  - Obtains HTCondor Schedd names via `condor_status`
  - Obtains Slurm ClusterName via `scontrol show config`
  - Automatically carries `cluster_tags` metadata during service registration
- **Agent support**: Populates `clusterTag` field in Job struct (`77023fb`)

### Bug Fixes
- **IO rate calculation error**: Fixed operator precedence issue in `io_usage_collector.cpp` causing incorrect IO read/write rate calculation
  - `a - b / c` corrected to `(a - b) / c` (`e138ed8`)
- **ES Writer robustness**: Fixed uninitialized `parse_ret` in `flush_impl` (`2373e87`)
- **Configuration defaults**: Fixed exceptions caused by missing default values in config items
  - `auto_add_condorjob` / `auto_add_slurmjob` default set to `false`
  - Writer performance stats enabled by default, window size defaults to 1000
  - ES `batch_size` defaults to 1, `write_timeout` defaults to 5s, `index_prefix` defaults to "collector"
- **Trigger recursive deadlock fix**: `Lock` replaced with `RLock` in `new_config_manager.py`; mode switching logic moved outside lock scope (`2dfcbfc`)
- **Role info format fix**: Added JSON decoding for `role_info` in `rule_manager.py` (`91c8b36`)
- **Removed mock logic**: Deleted mock restart code (`c9a02c3`)

### Trigger Enhancement
- **RPM packaging refactor**: Trigger packaging migrated to Python 3.13 venv architecture
  - Creates venv during build, packages with `venv/bin/shiv`
  - Creates venv in `%post` phase at runtime; systemd uses venv Python interpreter
- **Dependency updates**: Adjusted `requirements.txt` dependency versions; added `grpcio`; constrained `protobuf`
- **Removed debug output**: Deleted extraneous `print(response)` in `rpc_client.py`

### Configuration Changes
- **RPC path adjustment**: Unix socket path migrated from `/tmp/JobLens/` to `/var/JobLens/` (`658279b`)
- **Rule directory consolidation**: Condor and Slurm rule directories merged into unified `/etc/JobLens/rules/`
- **Fixed config file being emptied**: Restored valid content in RPM default config
  - When `config.yaml` becomes `{}` after upgrade, reinstalling this RPM overwrites with the package's full config
  - **Next version** will add back `%config(noreplace)` flag to avoid conflicts with Puppet-managed config

### Code Cleanup
- Removed extraneous debug prints and verbose log output
- Deleted residual mock test utility code
- Fixed netlink config file defaults

---

## v0.0.16 (2026-04)

### Rule Engine
- **Rule Engine implementation**: Implemented rule engine and invocation interface with Lua-based custom rules
  - Added RuleManager with support for referencing collector data in rule conditions
  - Directory watching for automatic rule file loading
  - Provided Condor job utility Lua scripts
  - Added RuleManager unit test framework
  - Fixed RuleManager initialization parameter name, using `etcd_workdir` instead of `etcd_rules_prefix`

### Job Monitoring Enhancement
- **Slurm job auto-monitoring**: Automatic Slurm job monitoring via eBPF
  - Added `trace_slurm_stepd` eBPF program
  - Added SlurmJobWatcher for automatic Slurm job discovery
  - Provided Slurm job rule config examples (default, partition filter, user filter)
- **Condor job enhancement**:
  - Added automatic JobID generation; supports using JobID 0 for auto-generation
  - Supports job lookup by `sub_attr` matching
  - Added interface to manually add all Condor jobs
  - Enriched Condor job attribute collection
  - Migrated auto-trigger job addition logic, reserving extension patterns for more computing systems

### Trigger Architecture Refactor
- **Architecture upgrade**: Large-scale Trigger architecture refactor
  - Added `app_factory` application factory pattern
  - Added `etcd_client` for etcd interaction
  - Added `service_registrar` service registration component
  - Added `email_notifier` email alert module
  - Added hardware info retrieval endpoint
- **ConfigManager refactor**: Rewrote ConfigManager with etcd raw content management and sync status features
- **Mock environment**: Added JobLens Trigger mock tool and simulation data
  - Added `Dockerfile.trigger.mock` and `docker-compose.mock.yml`
  - Supports simulated RPC and health check testing

### Stability and Operations
- Added post-install automatic service restart mechanism for improved robustness
- Provided virtual execution environment support
- Fixed compilation warnings
- Optimized robustness checks when no CollectorNames are present

---

## v0.0.15 (2026-03)

### Configuration Management
- **Config management RPC methods**: Added RPC interface supporting YAML-to-JSON conversion
- **Config update**: Updated default config to disable auto-adding condorjob

### Data Persistence
- **Database recovery optimization**: Updated JobRegistry's `addJob` method to support job recovery from database

### Code Quality
- **Type consistency fix**: Modified `addJob2Collector` method, updated `jobid` type to `size_t` for consistency

### CI/CD
- Updated `.gitlab-ci.yml` with build rules supporting execution on `main` and `develop` branches

---

## v0.0.13 (2026-01)

### Build and Packaging
- **RPM package build support**: Full RPM package build support
  - Added `joblens.spec` and `joblens-trigger.spec`
  - Added `build-rpm.sh` build script
  - Added `joblens-dev.spec` and `joblens-trigger-dev.spec` supporting different packages for `develop` and `main` branches
- **GitLab CI enhancement**: Updated CI config to support RPM build, upload, and dependency installation

### Trigger Deployment Optimization
- **shiv packaging support**: Added `entrypoint.py` and `setup.py` for shiv packaging
- **Version management**: Added `version.py` for unified Trigger version management
- **Deployment script updates**: Optimized trigger deployment and installation process

### Stability and Bug Fixes
- **Database persistence fix**: Fixed database persistence related bugs
- **CPU collection fix**: Fixed `cpupercent` collection bug and lrucache creation bug
- **Performance fix**: Fixed idle CPU resource consumption bug
- **Core dump optimization**: Modified post-critical handling logic to directly throw exceptions for easier coredump acquisition
- **Auto-delete Job**: Added automatic Job deletion logic

### Documentation
- Updated README documentation
- Added JobLens Trigger Service README documentation
- Added development collaboration guidelines (`develop_guide.md`)

### Miscellaneous
- Provided upgrade interface
- Supported manual config sync disable
- Reduced info log output

---

## v0.0.12 (2025-12)

### eBPF Collector Enhancement
- **Fine-grained file IO monitoring**: Added eBPF-based single file content reading for fine-grained file IO monitoring
  - Added job_fd_basic.h header defining file descriptor tracking data structures
  - Implemented job_fd_basic.bpf.c kernel-side code supporting file read/write event tracing
  - Refactored job_fd_rw_stat.bpf.c code, optimized IO statistics logic
  - Updated io_usage_collector to support new eBPF file monitoring features
- **Performance optimization**: Added spin_lock.hpp spinlock implementation for improved concurrency performance
- **Data structure optimization**: Updated bpf_types.h, optimized eBPF data structure definitions

### Job Management Optimization
- **Job ID parsing optimization**: Modified job ID parsing logic in condor_job.hpp for improved job identification accuracy
- **Job update interface enhancement**: Improved CollectorScheduler's job update interface for more flexible job config updates
  - Added CollectorScheduler::updateJob method implementation
  - Optimized job status update flow

### Data Persistence and Storage
- **SQLite database persistence**: Implemented SQLite database persistence for service registration data
  - Implemented DatabaseManager class in scripts/JSRC.py
  - Supports CRUD operations for service information
  - Added periodic backup mechanism, defaulting to every 24 hours
  - Supports automatic service info recovery after system restart
- **Elasticsearch optimization**: Added index sharding support, optimized ES write performance
  - Implemented index sharding logic in es_writer.cpp

### Performance Monitoring and Statistics
- **Scheduler performance statistics**: Added performance statistics to TimerScheduler
  - Added performance counters to monitor scheduler runtime status
  - Implemented statistics collection and reporting
  - Optimized timer scheduling algorithm

### Prometheus Integration Optimization
- **Metric format optimization**: Updated Prometheus metric format in trigger/tools.py
  - Optimized joblens_format_metrics function for more standard Prometheus text protocol
  - Unified HELP and TYPE declarations to avoid duplicate output
  - Supports multi-dimensional labels including jobid, pid, name, etc.
  - Added thread count metric (slurm_job_threads_count)

### Concurrency and Stability
- **Trigger concurrency fix**: Fixed concurrency errors in trigger/app.py
  - Optimized gunicorn.conf.py config, adjusted worker count and work mode
  - Fixed multi-worker concurrent access issues
- **Process concurrency bug fix**: Fixed process concurrency bugs in scripts/JSRC.py
  - Optimized concurrency control for service registration and heartbeat checks

### Deployment and Operations
- **Deployment script optimization**: Updated installation and deployment scripts
  - Supports version selection and base URL construction
  - Added version info output
  - Optimized trigger deployment process
- **Error handling enhancement**: Optimized error handling and log output
  - Modified error reporting logic for improved error message readability
  - Removed BPF module debug prints to reduce log noise

### Bug Fixes
- Fixed parse_uint64 function logic error ensuring correct handling of post-decimal characters
- Fixed JobLens and JobLens-Trigger download link and package name symbol issues
- Fixed trigger concurrent access errors
- Fixed process concurrency bugs
- Fixed job ID parsing logic issues

---

## v0.0.11 (2025-12)

### Core Feature Enhancement
- **Prometheus metrics integration**: Added ability to retrieve Prometheus-type metric values via JobLens, supporting export of collected data in Prometheus format
  - Added Prometheus data parsing functionality
  - Optimized Prometheus exporter output format
- **Job update interface**: Added job update interface for dynamic job config and status updates
- **Rule engine**: Implemented Lua-based rule engine for custom collection and processing rules
- **Auto config update**: Implemented automatic config update mechanism for runtime dynamic config updates

### Collector Optimization
- **Collector type setting**: Added method to set collector type for more flexible collector configuration
- **Run frequency optimization**: Modified run frequency retrieval for more precise frequency control
- **Basic info collection**: Added lightweight basic info collection using the lightest netlink method
- **IO collection enhancement**: Added file IO read/write detail functionality (kernel-side eBPF implementation)
  - Implemented IO collection initialization eBPF content
  - Implemented IO BPF kernel-side code
- **Auto job addition**: Added automatic Condor Starter launch job addition

### System Architecture Improvements
- **SO version dependency resolution**: Resolved dynamic library version dependency issues for improved system compatibility
- **Service registry**: Added service registry with interactive CLI
- **Database error handling**: Added database access error handling for improved system robustness
- **Deployment script updates**: Updated deployment scripts, optimized deployment flow

### Bug Fixes
- Fixed parse_uint64 function logic error ensuring correct decimal point handling
- Fixed JobLens and JobLens-Trigger download link and package name symbol issues
- Fixed multiple issues discovered during debugging

---

## v0.0.10 (2025-11)

### Configuration Management Enhancement
- **Default config support**: Added default config file support to simplify deployment
- **ES password authentication**: Added Elasticsearch password authentication for improved security
- **Auto install update**: Updated auto-install content for optimized installation experience
- **Timezone handling**: Restored timezone config to ensure time data accuracy

### Interactive Experience Improvements
- **Terminal-like usage support**: Added Ctrl+C and Ctrl+D terminal-like usage support
- **Version retrieval optimization**: Modified version retrieval to include more information
- **Deployment script enhancement**: Updated deployment scripts with debug info

### Bug Fixes
- Fixed multiple issues discovered during debugging

---

## v0.0.9 (2025-10)

### Performance Optimization
- **String split optimization**: Optimized string splitting implementation for improved parsing performance
- **Mount point lookup optimization**: Optimized mount point lookup logic with caching for better performance
- **Memory management optimization**: Added BitmapU64 class to optimize pid_inode_dict memory management
- **Inode management optimization**: Refactored NetUsageCollector::ParseProcNetFile method, using unordered_set instead of BitmapU64 for better performance

### Code Quality Improvement
- **Null-safe handling**: Updated JobRegistry::findJob method to return std::optional<Job> type, resolving dangling pointer issues
- **Return type optimization**: Modified flush_impl return type to bool for success/failure status feedback
- **Concurrent write fix**: Fixed concurrent write bug for improved data consistency

### Stability Enhancement
- **PID detection**: Added pre-collection PID detection for increased system robustness
- **Log output optimization**: Reduced unnecessary log output for improved performance
- **Deployment script optimization**: Modified deployment scripts with debug info

### Rollback Operations
- Rolled back BitmapU64 class related implementation
- Rolled back NetUsageCollector refactoring
- Rolled back string split optimization implementation

---

## v0.0.8 (2025-10)

### Core Features
- **Service registry**: Added service registry with interactive CLI interface
- **Job info persistence**: Added Job info persistence for easier system recovery
- **Basic info collection**: Added lightweight basic info collection using the lightest netlink method

### Configuration and Deployment
- **Log level adjustment**: Adjusted log level to info, optimized log output
- **Core dump limit**: Added core dump limits to service deployment scripts
- **Server address update**: Modified server addresses and target paths in push scripts
- **Runtime path optimization**: Modified runtime file paths for optimized file management
- **SQL statement optimization**: Modified SQL statement format for improved database operation efficiency

### Trigger Features
- **Job slot interface**: Added job slot interface for adding jobs
- **Trigger updates**: Updated trigger functionality, optimized job management
- **Auto-start**: Added auto-start functionality

### Bug Fixes
- Fixed job_restore related issues
- Fixed multiple issues discovered during debugging

---

## v0.0.7 (2025-09)

### Performance Monitoring
- **Performance stats**: Added perfcount to Writer for performance counting
- **Collector performance collection**: Added collector performance collection for monitoring collector runtime status
- **Performance counter refactor**: Moved perf_counter to a single file for optimized code structure

### CI/CD Integration
- **GitLab CI config**: Comprehensively updated .gitlab-ci.yml for complete CI workflow
- **CI deployment**: Added CI deployment support for automated deployment
- **CMake enhancement**: Updated CMake config for optimized build flow

### Code Quality
- **Header includes**: Added necessary header includes to fix compilation issues
- **Debug optimization**: Continued debugging optimization for improved system stability

---

## v0.0.6 (2025-09)

### Build System
- **CMake fully automated build**: Enhanced CMake for fully automated build flow
- **Auto dependency handling**: Added automatic dependency handling to simplify compilation

### IO Statistics Optimization
- **IO stats method change**: Modified IO statistics approach to avoid Linux kernel zombie process IO stats affecting collection
- **Execution logic strengthening**: Strengthened execution logic for improved system stability

### Child Process Management
- **Child process update rewrite**: Rewrote child process update method, optimized child process management
- **Auto child process update**: Added automatic child process update

### Testing and Debugging
- **Test file updates**: Updated test files for increased test coverage
- **New test cases**: Added new test cases
- **Concurrency bug fix**: Resolved multi-threaded concurrency bugs

### Configuration Management
- **Version config added**: Added version configuration management
- **Auto-start**: Added auto-start functionality

---

## v0.0.5 (2025-09)

### Data Types and Safety
- **JobID type update**: Updated JobID to uint64 type for larger job range support
- **Null-safe handling**: Updated JobRegistry::findJob method using std::optional<Job> type for safer null handling
- **Data summary support**: Updated CPUMemCollector and IOUsageCollector config params with summary option for cross-process data aggregation

### Monitoring and Alerting
- **JobLensWatchdog**: Added JobLensWatchdog class for monitoring JobLens service status
- **RPC client**: Added RPCClient class for C++ RPC server communication, supporting service restart and job list management
- **Job serialization**: Added dump_job function for Job object serialization; updated regRPChandle method to return job info

### Time Format
- **UTC+8 time format**: Updated format_utc8 function using standard format for UTC+8 time output
- **ESWriter time handling**: Updated ESWriter with format_utc8 function for UTC+8 time format handling

### Job Management Tools
- **Job find script**: Added find_job.sh script, optimized child process acquisition
- **Job add script**: Added add_job.py script for test job addition simulation

### Deployment Scripts
- **push2server script update**: Updated push2server.sh script with modified server address and script copy plus permission setup
- **deploy script optimization**: Updated deploy.sh script using wildcards for JobLens package matching, simplified file path definitions
- **Target path refactor**: Refactored push2server.sh script, unified target path variables, simplified code structure

---

## v0.0.4 (2025-09)

### Performance Optimization
- **Thread pool adjustment**: Adjusted max_collector_threads to 8, optimized concurrency performance
- **TimerScheduler optimization**: Adjusted TimerScheduler default worker thread count to 8
- **IOUsageCollector optimization**: Optimized IOUsageCollector result processing logic, switched to push_back for better performance
- **CollectorScheduler fix**: Fixed initialization logic in CollectorScheduler constructor

### Memory Management
- **Physical memory retrieval**: Added physical memory retrieval function, optimized process info parsing logic
- **Memory percentage calculation**: Supported memory percentage calculation and summary data processing

### Testing
- **Job simulation test**: Added simulated job testing, supporting load simulation via child process and writing job info to config file

### Data Storage
- **ES index optimization**: Updated ESWriter, changed index prefix to "joblens", optimized default index warning logic to avoid duplicate warnings

### Configuration Management
- **Frequency calculation fix**: Fixed frequency retrieval logic in collector config, supporting frequency calculation from period
- **Summary mode support**: Added summary field to connection struct, supporting summary mode during initialization and collection

---

## v0.0.3 (2025-09)

### RPC Support
- **RPC functionality added**: Added RPC support and timeout config, optimized job processing logic
- **Kafka integration**: Added KafkaWriter for writing data to Kafka

### Feature Enhancement
- **Summary feature**: Added summary functionality for data aggregation
- **Auto child process update**: Added automatic child process update for optimized process management
- **Log level config**: Added log level configuration for flexible log output control

### Testing and Debugging
- **ES server test**: Added ES server connectivity test and timeout functionality
- **Related tests added**: Added related test files for improved test coverage

### Project Structure
- **Directory coupling removal**: Modified project structure to remove directory coupling
- **Documentation updates**: Updated partial README documentation

### Bug Fixes
- **Netlink fix**: Fixed netlink bugs
- **Collection frequency fix**: Fixed collection frequency bugs
- **ES Writer fix**: Fixed ES Writer bugs
- **Exit bug fix**: Fixed incorrect exit behavior

---

## v0.0.2 (2025-09)

### Stress Testing
- **Disk stress test**: Added disk read/write stress test script with integrated test invocation
- **Network collection test**: Added network collection test tool

### Configuration Management
- **Frequency parameter optimization**: Changed freq to floating point for more precise frequency control

### RPC Communication
- **RPC bug fix**: Fixed RPC bugs for improved communication stability

### Deployment Optimization
- **Server config**: Modified server and deployment script config
- **Package deployment**: Modified packaging and deployment scripts, optimized deployment flow

---

## v0.0.1 (2025-09)

### Initial Release

#### Core Architecture
- **Collector registry**: Added collector registry with automatic collector registration mechanism
- **System collector types**: Added system-level collector framework supporting multiple collector types
- **Writer manager**: Implemented Writer manager supporting multiple data output methods

#### Collector Implementation
- **CPU/Memory collector**: Implemented cpumem_collector for CPU and memory usage collection
- **IO usage collector**: Implemented io_usage_collector for IO usage statistics
- **Network usage collector**: Implemented net_usage_collector for network traffic collection
- **Process collector**: Rewrote proc_collector, optimized process info collection

#### Writer Implementation
- **Elasticsearch Writer**: Implemented es_writer for writing data to Elasticsearch
- **File Writer**: Implemented file_writer for writing data to files
- **Prometheus exporter**: Added Prometheus exporter writer for Prometheus-format data export

#### Job Management
- **Job registry**: Implemented JobRegistry for managing job lifecycle
- **Job info persistence**: Added job info persistence for system recovery
- **Condor job support**: Differentiated job types, added CondorJob auto PID update

#### RPC Communication
- **Local RPC implementation**: Implemented local RPC using Unix sockets as the external interaction interface
- **RPC Python client**: Added RPC Python client and config
- **FIFO RPC removal**: Removed FIFO RPC implementation, unified to Unix socket RPC

#### Configuration Management
- **Config file support**: Added YAML format config file support
- **Command-line arguments**: Beautified program CLI argument format for enhanced usability
- **Help documentation**: Added Collector and Writer help documentation viewing

#### Deployment and Operations
- **Deployment scripts**: Added deployment scripts for automated deployment
- **JobLens Trigger**: Added joblens-trigger component providing Flask interface
- **Service monitoring**: Added job status monitoring
- **Auto directory creation**: Added automatic directory creation for improved usability

#### Testing
- **Smoke test**: Completed smoke testing for basic functionality verification
- **Remote testing**: Added remote testing functionality
- **Stress testing**: Added stress test scripts

#### Code Quality
- **Auto-registration**: Added automatic Collector and Writer registration
- **Log standardization**: Standardized log functions, modified collection function call signatures
- **Project structure optimization**: Modified project format, removed directory coupling

#### Bug Fixes
- Fixed multiple bugs discovered during debugging
- Fixed job addition validation issues
- Fixed Writer related bugs
- Fixed collector initialization issues
