# Per-job CPU flamegraphs

JobLens can write folded stacks for a selected job on the local compute node.
`JobFlamegraphCollector` is one type with two independently selectable instances.
**ON-CPU** answers *where sampled CPU execution landed* (counts); **OFF-CPU**
answers *where threads switched out to sleep and how long until they ran again*
(thread-nanoseconds, including run-queue delay after wake-up).

## Opt in

Add these instances to the existing `collectors_config.collectors` list; the
shipped configuration leaves both commented out. `file_writer` is the example's
existing native FileWriter. Use append mode and configure its output routes if
you want separate output files instead of mixing NDJSON and existing text records.

```yaml
collectors_config:
  collectors:
    # Keep the other configured collectors.
    - {name: oncpu_flamegraph, type: JobFlamegraphCollector, config: oncpu_flamegraph_config}
    - {name: offcpu_flamegraph, type: JobFlamegraphCollector, config: offcpu_flamegraph_config}
oncpu_flamegraph_config:
  mode: oncpu
  sample_hz: 49
  freq: 1
  outputs: {text: [file_writer]}
offcpu_flamegraph_config:
  mode: offcpu
  min_block_us: 1000
  max_offcpu_per_cpu: 100
  freq: 1
  outputs: {text: [file_writer]}
```

Select either or both **instance names** through the existing collection
selection (e.g. `PUT /joblens/v2/jobs/<JobID>/collection` with
`{"collectors":["oncpu_flamegraph","offcpu_flamegraph"]}`; include any other
collectors you want to retain as this replaces the selection). Use the decimal
**internal JobID** from the job list, not the scheduler's native number.
Each node and each distinct tracked execution (e.g. Slurm step) is separate.
`applied_collectors` confirms attachment, not successful sample delivery.
A native `document` output can instead be routed to a document-capable writer.
Only give profiling data access to authorized operators.

| Setting | Default | Range / meaning |
|---|---:|---|
| `mode` | required | `oncpu` or `offcpu` |
| `freq` | standard collector frequency | Userspace output schedule only; normally 1 Hz |
| `sample_hz` | 49 | 1–99, ON only: software CPU-clock sampling per online CPU |
| `user_depth` | 64 | 1–64, maximum user frames retained per sample |
| `kernel_depth` | 32 | 1–32, maximum kernel frames retained per sample |
| `min_block_us` | 1,000 | 1–1,000,000, OFF only: minimum completed interval |
| `max_offcpu_per_cpu` | 100 | 1–200, OFF only: stack-walk budget per CPU/second |
| `pending_limit` | 4,096 | 8–4,096, OFF only: node-mode pending sleep entries |

## Render a graph

Each profile record is a single NDJSON line with `schema: job_cpu_flamegraph/v1`,
`job_id`, `job_native_id`, `cluster_name`, `cluster_tag`, `collector`, `mode`,
`unit`, `sample_id`, `timestamp_unix_ms`, `folded`, `total_weight` and
`diagnostics`. Stack rows in `folded` are already root-to-leaf and weighted;
no `stackcollapse` step is required. Extract one JobID and mode. For an output
file shared with non-JSON writers, `fromjson?` skips ordinary text lines:

```sh
jq -Rr --arg job '42' --arg mode 'oncpu' '
  fromjson? | select(.schema == "job_cpu_flamegraph/v1" and .job_id == $job and .mode == $mode)
  | .folded | select(length > 0) | rtrimstr("\n")
' /var/log/joblens/output.log > job42.oncpu.folded
flamegraph.pl --countname samples --title 'Job 42 ON-CPU' job42.oncpu.folded > job42.oncpu.svg
```

For OFF use `--arg mode 'offcpu'` and `--countname nanoseconds`. Never combine ON
and OFF weights. Profiles are independent deltas of records newly drained;
the timestamp is the callback observation time, not each event's occurrence
time. Multiple threads can be off-CPU concurrently, so their total may exceed
elapsed wall time. Preempted and other runnable switch-outs, short waits,
unfinished sleeps at detach, and unsampled events are not counted. There is no
final-window delivery guarantee.

`u:<Build ID>+0x<file offset>` is a checked user frame. A symbolizer can resolve
it later from the matching ELF/debug file, translating the file offset using
its program headers. Live user function-name/DWARF and JIT symbolization are not
part of this collector. On Linux this path uses kernel-native callchain walking;
frame-pointer-enabled userspace produces better stacks. Kernel frames in core
text use `k:<symbol>` when available. Raw user and kernel virtual addresses are
never written; failed resolution becomes an explicit unresolved marker.

At capture preparation or a new membership epoch, Core indexes each verified
TGID's executable mappings. It uses only procfs `exe` and `map_files` handles
with matching device/inode, not pathnames from the job. A frame must match
one GNU build ID in this member and exactly one intersection of an executable
mapping and a file-backed executable ELF LOAD range (exclusive end).
Unsigned wraparound, non-code bytes and ambiguous offsets do not enter
`folded` as user references or appear in `frame_refs`. Their stack position
becomes `[user-unresolved]`; the sample retains its weight.

The index is a snapshot, not a loader event stream. A newly loaded library,
an inaccessible image, duplicate ID or a budget miss can leave an ID
unverified. The index considers up to 4096 executable file mappings and
1024 files per binding, with up to 128 program headers and 16 KiB of notes
per file. No procfs or ELF reads occur in the sample callback.

On-CPU and Off-CPU reuse one kernel text table after the first successful
read of `/proc/kallsyms`. It is bounded to 300,000 symbols and remains
in memory until Core exits. Module entries, unreadable tables and masked
addresses are not cached. Each capture still owns its own probes and
window. A blocking interval that has not switched back in before the
deadline can produce `open_interval` even if the probes detach cleanly.

## Coverage, bounds and diagnostics

This collector needs the existing JobLens kernel tracker/pinned maps and the
kernel's perf, BTF, tracepoint and BPF stack-helper support. JobLens verifies
same-boot process start evidence in the bound job before accepting a stack.
A cgroup match alone never authorizes capture. Newly forked/short-lived or
otherwise unverified members may be absent. CPU online topology changes take
effect the next time the ON instance starts. Unsupported probes fail that
collector's initialization instead of falling back to unfiltered capture.

Per instance the ring is 4 MiB; a drain handles at most 2,048 records and is
spaced by at least 250 ms (not a latency guarantee). Up to 64 active job bindings,
8,192 verified process keys in total and 512 per job are supported. The periodic collector retains up to 64
user and 32 kernel frames and 64 folded stacks per job/window;
additional stack weight goes to `[other-stacks]` and `clipped_weight`.
Windows rank stacks by descending accumulated weight (samples or blocked
nanoseconds), using the folded path to break ties. To let late hot stacks
compete without unbounded memory, the candidate table compacts from over
4× the output limit to 2×. Ranking after compaction is approximate: dropped
weight stays clipped even if that path returns. `stack_window` reports input
sample count, retained stack count, truncation and rank basis. Its
`stacks_total` is the distinct count, or null after candidate compaction.

For example, `pending_full: 8` means eight OFF switch-outs could not reserve a
pending slot for that job, so the reported nanoseconds underestimate captured
blocking time. `rate_limited`, `locator_error` and `ring_full` diagnose other
losses; they are per-binding deltas, not estimates of missed time. A positive
`omitted_members` counts unverified or capped known members in that snapshot.
`unresolved_samples`/`stack_unavailable` distinguish missing useful frames from
no observed activity. `instance_pending_reclaimed_total` is mode-wide lifetime
maintenance, not loss attributed to the current job. If `ring_full` grows,
reduce the frequency of kernel stack walks or the number of selected jobs.
Writer backpressure uses the standard writer diagnostics.

The sampler requests one extra frame on each side. Only a returned extra
frame proves depth truncation. A short unwind does not prove a full chain:
frame pointers and kernel stack-walking support matter. Deploy Core and
`job_flamegraph.bpf.o` together; the private map and ring layouts changed.
The pending map now holds 2,400 bytes per value (formerly 696) and the 4 MiB
ring has less burst capacity; check `ring_full` under concurrency.

For timed on/off captures, configure both depths in the preset's `params`.
Each reporting interval retains up to 256 distinct rows, split into records
of at most 64 rows to fit the 64 KiB envelope. Parts share interval bounds;
do not add durations. Each folded row appears once. Sum `total_weight` and
`clipped_weight` across parts. When `frame_refs_truncated` is true the
structured preview was shortened; use `folded` for all retained frames.
The first part carries `stack_window` for the interval. Parts are packed
heaviest first. The timed structured preview ranks (comm, user frame)
pairs by inclusive weight **within each part**, counting recursion once
per stack. Compare `frame_refs_returned` with `frame_refs_total`; neither
is a global distinct count. The session still stops on overflow of the
64-record log: later intervals are unobserved, not zero.

For each capture take the maximum of cumulative `ring_full`, `pending_full`,
`locator_error`, `rate_limited`, and `stack_unavailable` counters. Sum the
remaining snapshot diagnostics. `user_depth_exceeded` and `kernel_depth_exceeded`
may overlap; `stack_at_limit_samples` counts their union. `unresolved_user_samples`
counts samples with any retained IP fallback even if another frame resolved.
This does not prove the ELF lacks a build ID. Missing newer fields on old
nodes are unknown, not zero. Final receipts include aggregate faults even
if an interval produced no stack record.

`invalid_user_offset_samples` counts samples with at least one wrapped or
out-of-range/ambiguous offset. `unverified_user_samples` counts samples
whose reported user reference could not be checked against the index.
These deltas may overlap with each other and with IP fallback. Do not sum
them to derive a loss rate. See [capture quality bits](point-capture-pilot.md).

## Upstream provenance

The ON-CPU attach loop adapts BCC `libbpf-tools/profile.c` at
`c31a1ca305f787ba53e001ead45ebf65233a32cf` under its BSD-2-Clause option (notice
in `licenses/BCC-profile.BSD-2-Clause`, also shipped in binary packages).
BCC `offcputime` and the Linux scheduler trace ABI informed the OFF design, but
its GPL-2.0-only BPF implementation was not copied. See the design for the
selection and pinned sources. FlameGraph rendering is an external step.
