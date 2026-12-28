# Node profiler capture pilot

This pilot is **off by default**. On a trusted node, set `point_capture.enabled: true`
in both Core and Trigger and keep node token authentication enabled. These are
node/backend endpoints, not direct end-user APIs; the token does not carry
per-user or per-job grants. The existing `/jobs/<JobID>/profile/stream` transport
and persistent collection selection are independent of captures.

## Presets

Core reads `point_capture.presets` once at startup. Each key is a registered
preset name matching `[a-z][a-z0-9-]{0,63}`. An entry has an optional
`enabled` switch (default true), `params` (default `{}`), and a
`record: {schema: ..., kind: ...}` contract supported by its producer.
See [the Core example](../config/config.example.yaml) for the five built-ins.
The first registered record shape is the default if omitted; the integration
gate config specifies it explicitly so the gate can check the wire format.
A configured record shape selects a supported format; it cannot rename an
unrelated payload. Invalid entries are logged and disabled independently.

In this format only enabled entries can run; `presets: {}` disables them all.
For compatibility, old configs with no `presets` key or just legacy flat option
maps retain their implicit point preset. When converting such a node, add
`point-getrusage` to the explicit allowlist if it is wanted.

Trigger forwards well-formed names without accepting probe options from the
caller. Core returns `400 invalid_request` for an unknown name and
`409 capture_preset_unconfigured` for a registered name with no usable recipe.
No persistent selection or Writer is created by this API.

With node authentication, `GET /joblens/v2/captures/presets` takes no query
parameters and returns e.g. `{"status":"ok","presets":["file-io","point-getrusage"]}`.
Trigger requires the same supported worker as capture follow. Core's
same-user `captures/presets` RPC takes `{}` and lists only the sorted names
from the running session's validated recipes; an empty allowlist returns
`[]`. The query exposes no options or paths, opens no probe, and consumes
no follow reader. It does not promise that a specific target can be attached
or that a slot is free. Capture disabled on either side returns HTTP 503
`capture_disabled`; unsupported follow returns HTTP 503 `stream_unavailable`.

`GET /joblens/v2/captures/capabilities` returns the additive arm contract and
the packaged follow-worker facts, for example:
`{"status":"ok","protocol_version":1,"capture_protocol_version":1,
"limits":{"max_active":4,"max_slots":16,"max_records":64,
"max_record_bytes":65536,"retention_seconds":300},
"follow_supported":true,"follow_max_readers":2}`.
This endpoint is read-only and takes no query parameters. The limits describe
Core's retained in-memory session and Trigger's current follow reader budget;
they do not promise that a particular job can attach or that a slot is free.

When `point_capture.dynamic.enabled` is true, the existing `POST /captures`
request accepts an optional `params` object for the `point-getrusage` and
`span-wall` presets. The original five-field request remains valid and
unchanged. Dynamic params use the same PointCount/SpanWall option grammar as
node configuration and are checked against the configured duration and
function/module blacklist. The request cannot provide BPF code, raw addresses,
arguments, stacks, or a new collector type.

Example dynamic function count:

```json
{
  "JobID": "42",
  "execution_id": "<verified-execution-id>",
  "preset": "point-getrusage",
  "duration_ms": 5000,
  "request_id": "unique-request-id",
  "params": {
    "target": {"kind": "function", "module": {"basename": "app"}, "name": "process_event"},
    "group_by": "member"
  }
}
```

Example dynamic strict wall span:

```json
{
  "JobID": "42",
  "execution_id": "<verified-execution-id>",
  "preset": "span-wall",
  "duration_ms": 5000,
  "request_id": "unique-span-request-id",
  "params": {
    "mode": "function",
    "target": {"kind": "function", "module": {"basename": "app", "build_id": "<lowercase-build-id>"}, "name": "process_event"},
    "pairing": "strict",
    "tail_us": 1000
  }
}
```

Dynamic requests still require a verified `execution_id`; target resolution,
coverage, open intervals, target mapping failures, ring loss, release, and
partial results retain normal capture semantics. A blacklist rejection returns
`capture_target_denied` and does not arm a probe.

| Preset | Record payload and node configuration |
| --- | --- |
| `point-getrusage` | Unchanged `point_count/v1` syscall counts per verified member. |
| `span-wall` | `span_wall/v1` sample per retained strict, same-thread completed span, with both kernel monotonic endpoints. Configure the function (or paired USDT markers) and ELF selector. A span may begin in one report bank and complete in another. The session uses the bounded tail bank (32 per bank) for actual completed observations, not the normal collector's `tail_us` output filter. |
| `file-io` | `file_io_sample/v1` sample for each retained syscall entry/exit pair. Configure operations, `sample_every`, identity and optional tail/stack sampling. Underlying bank totals and ring watermarks establish loss/coverage; a sampled-out call is not a sample. |
| `file-io-summary` | `file_io_sample/v1` per-window summary with operation counts, request-size histograms, sampling and counter-conservation quality. It drains the same bounded ring but does not return per-call records. |
| `on-cpu` | `job_cpu_flamegraph/v1` folded stack samples in periodic nonempty snapshots; `unit: samples`. Each contribution is an actual CPU-clock sample instant. Configure `mode: oncpu` and sample frequency. |
| `off-cpu` | `job_cpu_flamegraph/v1` folded stacks weighted by completed blocking time; `unit: nanoseconds`. Configure `mode: offcpu` and wait/rate limits. Unfinished waits are not completed or replayed into a later session. |

The span, file I/O and flamegraph paths do not emit empty report records or claim
that a live handle implies a nonzero observation. Each new capture owns a fresh
verified member set and private kernel state; work from a different job or a
previous capture is never recovered by changing the cursor.

## Adding a preset（新增一个 preset）

For a new preset, change two places: the collector's `.cpp` file and the
Core YAML on the target node. Here is a minimal example for a producer that
measures completed reads.

**1. Register the producer in its collector `.cpp`.** Include
[`collector/capture_preset.hpp`](../include/collector/capture_preset.hpp)
and put this declaration below your `ReadLatencyProducer` implementation:

```cpp
namespace joblens::capture {
namespace {
ProducerFactory configureReadLatency(const nlohmann::json& params, const RecordShape&) {
    if (!params.empty()) throw std::invalid_argument("read-latency takes no parameters");
    return [](const Job& job, uint64_t generation) {
        return std::make_unique<ReadLatencyProducer>(job, generation);
    };
}

const PresetRegistration readLatency{
    "read-latency", {{"read_latency/v1", "sample"}}, configureReadLatency};
} // namespace
} // namespace joblens::capture
```

The static declaration registers the wire name, supported `{schema, kind}`
pairs and configure function. [CMake](../CMakeLists.txt) discovers collector
`.cpp` files under `src/` and links their objects directly into `JobLens`:
an unreferenced static archive member could otherwise be dropped along with
its registration. Duplicate names fail at startup. Core calls the configure
function when reading the node config; validate parameters there and capture
them by value in the factory if needed. The factory runs for each new capture
and receives the bound job and generation. See the
[point producer](../src/collector/point_count_collector.cpp) for a working example.

Emit one payload per observation with decimal-string `observed_begin_ns` and
`observed_end_ns` from `CLOCK_MONOTONIC`. The session supplies `capture_id`,
`job_id`, `seq` and the selected record shape. If a payload already has a
`schema` or `kind`, it must agree; the session drops a conflicting record.
If samples were lost or a read was still open at stop, report `producer_loss`
or `open_interval` in [`Batch::faults`](../include/collector/profile_session.hpp)
and emit only the observations you have. An armed capture can end with
`coverage_state: partial` even when it drained its remaining tail
(`tail_complete: true`); an unfinished read has no measured latency to emit.
A banked producer can use [`BankProducer`](../include/collector/bank_producer.hpp)
to rotate under the stop fence and drain outside it.

**2. Enable the matching contract in the target Core YAML.** Merge the entry
under `point_capture.presets.<name>`, alongside any presets the node already
uses, then restart Core. For the kernel gate the target is
[this Core YAML](../tests/integration/presets/configs/joblens_core_kernel_attribution.yaml).

```yaml
point_capture:
  enabled: true
  presets:
    read-latency:
      params: {}
      record: {schema: read_latency/v1, kind: sample}
```

The YAML key must match the registered name and `record` must select one
whole registered pair. If omitted, Core uses the first pair; the gate needs
the pair explicitly so it can check real records against it. On a node with
the capture pilot enabled, Trigger already forwards this name. The kernel
gate discovers each enabled preset from its deployed Core YAML for each
enabled scheduler: pytest collection, required test IDs and the verdict use
that contract without another preset list. Its generic check starts a
capture, reads records and stops it; a domain test can additionally check
the measured values against a known workload.

## Capture without a reader

For the single-node Condor MCP pilot, Spectra requests
`GET /joblens/v2/jobs/<JobID>?include_stream_identity=true&include_attempt=true`.
Only a verified local execution is eligible. Trigger reads the starter's
current working directory and matches the starter PID and birth ticks before
and after reading `.job.ad`. The starter must belong to root or condor.
HTCondor can write the ad as the job user: a regular file owned by root,
condor or the local account matching Core's recorded owner is accepted.
Symlinks and group- or world-writable files are rejected. The ad is a
snapshot, not authorization: Trigger still checks the owner, schedd,
native ID, slot and host, and Spectra compares the attempt with the live
scheduler before binding. A successful `attempt_witness` carries
`global_job_id`, `num_job_starts` (zero is valid), `job_current_start_date`
and `remote_host`. Missing or inconsistent evidence gives no usable witness;
Spectra must refuse the grant or tool call. This does not change the legacy
job lookup or start a capture.

All paths below are relative to `/joblens/v2`. The start request refers to the
verified `execution_id` obtained from `GET /jobs/<JobID>?include_stream_identity=true`.
It supplies a decimal-string `JobID`, that `execution_id`, `preset` (a configured name),
integer `duration_ms` (100–60,000), and a unique `request_id`. Reuse `request_id`
when retrying the same start request, not when starting another capture.
The start request body is limited to 64 KiB; a larger body returns HTTP 413
before the request reaches Core.

| Endpoint | Behavior |
| --- | --- |
| `POST /captures` | Returns `200` with a capture receipt (`202` for the original `point-getrusage` preset). Wait for `phase: "running"` if the caller must synchronize with probe arming. |
| `GET /captures/<id>` | Returns the capture receipt, including `coverage_state`, `tail_complete`, `released`, and `last_seq`. |
| `DELETE /captures/<id>` | Requests stop; poll the receipt until `phase: "ended"`. Does not delete results. |
| `GET /captures/<id>/records?after_seq=0` | Returns one page from the same capture's append-only log. Advance after the final returned record and continue while `more` is true. `more: false` on a running capture does not mean collection is finished. |

Core allows 20 seconds from enqueue to the final arm check, including queue
time and probe preparation. Only an armed probe starts the requested
`duration_ms` window. The budget prevents a late start; it does not interrupt
a blocking kernel operation or cap cleanup time.

An unobserved `reason: "attach_failed"` can include a fixed `failure_reason`:
`start_timeout` (queue or setup exhausted the budget), `probe_setup_failed`
(probe construction), `execution_unverified`, `execution_mismatch` (including
changed membership), `registry_unavailable`, or `arm_failed` (probe refused
activation). Older nodes omit this field. See the Core journal for stage,
elapsed time and details. A stop or retirement during startup keeps its own
reason. No startup failure is a measurement of zero activity.

The kernel admission deadline is `CLOCK_MONOTONIC`. Registry retirement or a
change to the bound member set revokes admission without waiting for a reader.
An inherited PID mapping is a hint, not proof of step membership. Fork hints
are coalesced by job and serviced on the maintenance heartbeat, independently
of the periodic full scan. A bound step is re-read before publishing a change.
Arming can fail with `execution_unverified` while that check is outstanding
or the bound step membership is incomplete. Re-read the execution before
requesting another capture.
A stopped or ended capture can be read by its own capture ID after the job exits. Reattach creates a separate
capture ID and sequence, even on the same execution. The log is kept in Core RAM
for up to five minutes after sealing, not persisted across Core restarts. Core
bounds the pilot to four active captures (one per job), 16 retained slots (including active
captures), and 64 records of at most 64 KiB each per capture. A terminal receipt is not a promise of
complete coverage: inspect `coverage_state`, `tail_complete`, and `released`.
Probe failure, job exit, and incomplete final drains can leave partial or
unobserved results. `kernel_quality_flags` is a decimal string: low bits are the
common probe flags. Bit 6 (`64`, `membership_uncertain`) means a verified
member spawned a new process during this window. The child is **not** added
to the frozen set. Even a child that exits before the registry refresh can
make coverage partial. The flag is conservative: it does not prove that the
child stayed in the step or executed any particular operation. Creating a
thread in an existing TGID does not set it. An absent flag is not proof of
complete process-tree coverage (for example, a pre-window fork or migration).
Bit 16 reports producer/sample coverage loss, bit 17 an
unfinished interval, and bit 18 an observation that could not be verified.
A truncated, omitted, or unresolved sample can make coverage partial even if
the remaining tail was drained. A censored interval is not synthesized as a
completed span, call, or stack.

### Off-CPU waits already in progress

After a successful arm, `off-cpu` receipts also carry `off_cpu_start`. This
is a single pre-arm scan of verified members' Linux thread states, **not**
a synthetic sample. `begin_ns` and `end_ns` are decimal CLOCK_MONOTONIC
timestamps for that scan, before the measurement window. `runnable` (R),
`sleeping` (S), `uninterruptible` (D) and `other` are integer thread counts.
The worker visits at most 512 task entries. Treat the counts as lower
bounds on what was seen if `complete` is false (e.g. unreadable or
disappearing tasks, a changed process identity or a truncated scan).
Even a complete scan is not atomic: thread state may change before arm.

A thread sleeping before the window has no recorded switch-out in that
window. If the scan found non-runnable threads or was incomplete, an
otherwise clean **empty** result is `partial`, even with flags 0 and a
complete drain. Nonempty profiles retain the measured weights and normal
coverage rules. A sleeping wrapper or idle thread need not be a bottleneck:
the counts neither identify a cause nor prove continuous blocking. Check
progress and CPU use before concluding the job is stuck. Older nodes may
omit the field; absence is not evidence of zero sleepers.

## Read backlog, then follow

`GET /captures/<id>/stream?after_seq=0` uses the same node token. It replies with
NDJSON using the following frame types, each with the same `capture_id`:

- `meta`: protocol `version: 1`, the accepted `after_seq`, and the initial
  `capture` snapshot. The snapshot's `last_seq` is not an acknowledgement that
  any of those records have been received.
- `record`: the same `record` object returned by `/records`. Its decimal-string
  `seq` is strictly increasing within this capture.
- `heartbeat`: no record and no cursor change.
- `end`: the terminal `capture` receipt, sent only after all records following
  the cursor. The receipt's `last_seq` is the final high-water mark.
- `error`: the read failed after headers (for example `not_found`,
  `rpc_unavailable`, or `follow_deadline`); this is not `end`.

The server drains available pages and polls the **same log** from the last
record it sent, so no switch to a separate live queue can lose the records
written during replay. The client saves `seq` only after receiving and processing
a complete `record` line. On an error, disconnect or EOF without `end`, resume
with that saved sequence (or use `/records`). The cursor is scoped to the same
capture ID; Core rejects a cursor ahead of its log. A missing or expired capture
returns HTTP `404` if detected before headers. Opening or closing a reader does
not start, stop, retain, or renew a capture.

Follow is supported only by the packaged Trigger's verified Gunicorn 21.2.0
single `gthread` worker with eight threads. It allows two concurrent follow
readers (HTTP `429` on exhaustion), with an 88-second request budget, one-second
internal RPC deadline, four-second idle heartbeat, and two-second socket write
timeout. Those limits are separate from the capture's retention and deadline.
This does not enable or require v1 streaming. No reverse-proxy integration is
claimed by this pilot.
