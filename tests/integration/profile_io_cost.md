# File I/O capture: opt-in libbpf phase timings

This is a test-only translation unit for a standalone C++17 runner that calls
the production collector. It has no main function. Do not add it to JobLens or
enable it on shared services. Use an isolated test machine for kernel runs.

## Build

Compile with the runner's libbpf headers and production flags. Link the object
into the runner **before** the normal libraries (including libbpf), with the
following GNU ld flags. Wrap all six symbols together; close keeps the verifier
buffer lifetime correct. These flags intercept direct calls in the linked
objects, not libbpf's internal calls in a shared library.

```sh
c++ -std=c++17 -O2 -c tests/integration/profile_io_cost.cpp -o "$tmp/profile_io_cost.o"
wraps=-Wl,--wrap=bpf_object__open_file,--wrap=btf__load_vmlinux_btf,--wrap=bpf_object__load,--wrap=bpf_program__attach,--wrap=bpf_program__attach_trace,--wrap=bpf_object__close
# Add "$tmp/profile_io_cost.o" "$wraps" to the existing standalone runner link command.
```

Use libbpf with per-program log buffers and levels (tested with 1.5 headers).
Build the baseline and candidate with the **same wrapper**, and use the correct
BPF object for each runner. No runtime dependency other than those of JobLens.

## Collect

Use separate processes and fresh files in a private directory. Keep the target,
load, capture settings and warm-up policy fixed. The PID, process birth ticks,
JobLens ID and generation below must come from an already authorized test job;
the wrapper never creates a job, attaches a new probe itself, or changes identity
maps. Example for the standalone capture runner:

```sh
umask 077
JOBLENS_PROFILE_IO_COST="$tmp/timing.jsonl" \
  "$runner" "$pid" "$birth_ticks" "$job_id" "$generation" 1000 file-io
# Use the next valid generation and the same parameters for a separate diagnostics run.
JOBLENS_PROFILE_IO_COST="$tmp/stats.jsonl" JOBLENS_PROFILE_IO_VERIFY=1 \
  "$runner" "$pid" "$birth_ticks" "$job_id" "$next_generation" 1000 file-io
```

Without JOBLENS_PROFILE_IO_COST, wrappers pass through, including when the
verification flag alone is set. The log appends; use a different file per
process or keep the PID, TID and timestamps. For a sequential loop, group
events by start_ns within the runner's monotonic create/release intervals.
Retain events outside those intervals separately (e.g. process startup).
Never mix instrumented timings into primary unwrapped job or neighbor results.

## Interpret

- Each event has phase, per-process seq, pid, tid, start_ns (CLOCK_MONOTONIC),
  wall_ns, thread_cpu_ns (CLOCK_THREAD_CPUTIME_ID), rc, and optional program.
  Negative rc identifies a failed call. close is void; rc=0 means it returned.
- open_file parses the object. load_vmlinux_btf measures only explicit
  btf__load_vmlinux_btf calls (e.g. prototype checks). load measures the
  complete bpf_object__load call including relocations, maps, verifier and JIT.
  attach and attach_trace measure the individual link operations, not the
  object's load. close is object cleanup only; link destruction and other
  collector teardown belong to the runner's broader release measurement.
- With JOBLENS_PROFILE_IO_VERIFY=1 each autoload program requests BPF_LOG_STATS (4). The load
  event includes programs[].name, log_setup_rc, log_bytes, processed_insns and
  verify_us. Only the kernel's explicit "verification time N usec" line
  contributes verify_us. Missing stats are JSON null, never an inferred zero.
  verify_count counts reporting programs; aggregate verify_us is null unless
  every autoload program reported and the load succeeded. A reported literal
  zero is retained. Raw verifier text is not logged.
- Kernel verifier times are **nested** in load, not additional costs, and not
  thread CPU. Never label load or its residual as verifier/JIT time. Compare
  like-for-like modes; enabling stats, formatting JSON and writing the phase
  log can change external timing. If setup fails, a load fails or a trace is
  missing, report the diagnostic gap rather than treating it as a speedup.
