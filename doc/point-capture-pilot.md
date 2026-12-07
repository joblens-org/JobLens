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

| Preset | Record payload and node configuration |
| --- | --- |
| `point-getrusage` | Unchanged `point_count/v1` syscall counts per verified member. |
| `span-wall` | `span_wall/v1` sample per retained strict, same-thread completed span, with both kernel monotonic endpoints. Configure the function (or paired USDT markers) and ELF selector. A span may begin in one report bank and complete in another. The session uses the bounded tail bank (32 per bank) for actual completed observations, not the normal collector's `tail_us` output filter. |
| `file-io` | `file_io_sample/v1` sample for each retained syscall entry/exit pair. Configure operations, `sample_every`, identity and optional tail/stack sampling. Underlying bank totals and ring watermarks establish loss/coverage; a sampled-out call is not a sample. |
| `on-cpu` | `job_cpu_flamegraph/v1` folded stack samples in periodic nonempty snapshots; `unit: samples`. Each contribution is an actual CPU-clock sample instant. Configure `mode: oncpu` and sample frequency. |
| `off-cpu` | `job_cpu_flamegraph/v1` folded stacks weighted by completed blocking time; `unit: nanoseconds`. Configure `mode: offcpu` and wait/rate limits. Unfinished waits are not completed or replayed into a later session. |

The span, file I/O and flamegraph paths do not emit empty report records or claim
that a live handle implies a nonzero observation. Each new capture owns a fresh
verified member set and private kernel state; work from a different job or a
previous capture is never recovered by changing the cursor.

## Adding a preset

1. Add a producer translation unit under `src/`. Next to its implementation,
   declare a `const PresetRegistration` with the wire name, supported
   `{schema, kind}` pairs, and a configuration function (see
   [the interface](../include/collector/capture_preset.hpp)). That function
   validates the node parameters and returns a factory bound to them. Only the
   factory handles a live job. Emit payloads with monotonic observation bounds;
   the session adds the selected schema, kind, job/capture ID and sequence.
   A banked probe can derive from `BankProducer`, which rotates under the
   stop fence and drains outside it. Other producers implement `Producer`.
2. Add an entry to the Core YAML for the node on which the preset should run.
   In the kernel gate, edit the deployed Core YAML. Test collection, the strict
   required node IDs and the verdict all use its enabled record contracts.
   A configured but unlinked producer fails the native registration test and
   cannot pass the HTTP record check.

CMake directly links all `src/**/*.cpp` objects into `JobLens` and rechecks the
glob when building. Keep registration units out of unreferenced static archive
members. A duplicate wire name is a startup error. The generic gate checks
start, records and stop; existing domain tests also check actual counts, spans,
I/O or folded stacks against their workload.

## Capture without a reader

All paths below are relative to `/joblens/v2`. The start request refers to the
verified `execution_id` obtained from `GET /jobs/<JobID>?include_stream_identity=true`.
It supplies a decimal-string `JobID`, that `execution_id`, `preset` (a configured name),
integer `duration_ms` (100–60,000), and a unique `request_id`. Reuse `request_id`
when retrying the same start request, not when starting another capture.

| Endpoint | Behavior |
| --- | --- |
| `POST /captures` | Returns `200` with a capture receipt (`202` for the original `point-getrusage` preset). Wait for `phase: "running"` if the caller must synchronize with probe arming. |
| `GET /captures/<id>` | Returns the capture receipt, including `coverage_state`, `tail_complete`, `released`, and `last_seq`. |
| `DELETE /captures/<id>` | Requests stop; poll the receipt until `phase: "ended"`. Does not delete results. |
| `GET /captures/<id>/records?after_seq=0` | Returns one page from the same capture's append-only log. Advance after the final returned record and continue while `more` is true. `more: false` on a running capture does not mean collection is finished. |

The kernel admission deadline is `CLOCK_MONOTONIC`. Registry retirement or a
change to the bound member set revokes admission without waiting for a reader.
A stopped or ended capture can be read by its own capture ID after the job exits. Reattach creates a separate
capture ID and sequence, even on the same execution. The log is kept in Core RAM
for up to five minutes after sealing, not persisted across Core restarts. Core
bounds the pilot to four active captures (one per job), 16 retained slots (including active
captures), and 64 records of at most 64 KiB each per capture. A terminal receipt is not a promise of
complete coverage: inspect `coverage_state`, `tail_complete`, and `released`.
Probe failure, job exit, and incomplete final drains can leave partial or
unobserved results. `kernel_quality_flags` is a decimal string: low bits are the
common probe flags, bit 16 reports producer/sample coverage loss, bit 17 an
unfinished interval, and bit 18 an observation that could not be verified.
A truncated, omitted, or unresolved sample can make coverage partial even if
the remaining tail was drained. A censored interval is not synthesized as a
completed span, call, or stack.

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
readers (HTTP `429` on exhaustion), with a 75-second request budget, one-second
internal RPC deadline, four-second idle heartbeat, and two-second socket write
timeout. Those limits are separate from the capture's retention and deadline.
This does not enable or require v1 streaming. No reverse-proxy integration is
claimed by this pilot.
