# Local Core profile stream (v1)

This is a same-host, same-service-UID interface on the existing Core AF_UNIX RPC
socket, not a public HTTP endpoint. `joblens/capabilities` with
`{"include_profile_stream":true}` returns `"profile_stream_version":1` even if
no writer is configured. `jobs/get` with `{"JobID":"42","include_stream_identity":true}`
adds `execution_id` only for a verified, current manager. Neither query starts collection.

Example reservation (values illustrative, not a live stream):

```json
{"method":"streams/open","params":{"JobID":"42","execution_id":"exec-A","collector_name":"profile","format":"framed"}}
{"status":"ok","stream_id":"r1-1","basename":"r1-1.fifo","device":"38","inode":"991"}
```

Open the basename relative to the trusted `/run/JobLens/profile` directory FD
with `O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`. Check the type, device and
inode using `fstat`. With the read FD held, call `streams/activate` with
`{"stream_id":"r1-1"}`. Only a complete, matching `meta` frame proves the stream
is ready. Keep one five-second deadline for this handshake. Empty reads before
activation are not terminal. No second reader may share the FIFO; reconnect by
opening a new lease, not by retrying a lost reservation. A pending lease expires
in five seconds. `streams/close` with the same parameter is idempotent; it does
not stop collectors. Both commands return `{"status":"ok"}` on success, or
`{"status":"error","code":"…","msg":"…"}` on failure. A framed stream requires an
actual 512 KiB pipe or activation fails with `profile_capacity_unavailable`.

Each frame contains two unsigned big-endian 32-bit lengths (metadata and body),
then compact UTF-8 JSON metadata and raw body bytes. Check the header, type and
stream identity before reading the body. Limits: 16 KiB metadata, 256 KiB JSON
body for `ndjson`, 4 MiB raw body for `framed`. `ndjson` identifies a JSON body,
not newline-delimited bytes on the FIFO. `observed_begin_ns` and `observed_end_ns`
are same-node monotonic decimal strings. A cumulative counter is a current
snapshot, not replay. `BasicInfoCollector`'s document route uses the earliest
contributing taskstats baseline; an interval spanning activation is only
filtered from the live stream, not from persistent output.

An idle active stream can carry `heartbeat`. `meta`, `heartbeat`, `gap`, and
`end` have no body. A complete `end` supplies `reason` and `ok`; `gap` reports
loss followed by an unsuccessful end if the pipe is writable. EOF without a
complete end is an interruption, including when a partially sent frame stalls.

## Byte vectors

Each line is an independent hex vector with whitespace added for legibility;
consume the four lines in order to simulate a framed stream that overflowed.
The profile body here is exactly `00 0a ff` (including NUL and newline).

```text
meta: 0000008000000000 7b 22 4a 6f 62 49 44 22 3a 22 34 32 22 2c 22 63 6f 6c 6c 65 63 74 6f 72 5f 6e 61 6d 65 22 3a 22 70 72 6f 66 69 6c 65 22 2c 22 65 78 65 63 75 74 69 6f 6e 5f 69 64 22 3a 22 65 78 65 63 2d 41 22 2c 22 66 6f 72 6d 61 74 22 3a 22 66 72 61 6d 65 64 22 2c 22 73 74 72 65 61 6d 5f 69 64 22 3a 22 72 31 2d 31 22 2c 22 74 79 70 65 22 3a 22 6d 65 74 61 22 2c 22 76 65 72 73 69 6f 6e 22 3a 31 7d
profile: 000000b200000003 7b 22 63 68 61 6e 6e 65 6c 22 3a 22 62 69 6e 61 72 79 22 2c 22 6f 62 73 65 72 76 65 64 5f 62 65 67 69 6e 5f 6e 73 22 3a 22 37 31 30 30 30 30 30 31 22 2c 22 6f 62 73 65 72 76 65 64 5f 65 6e 64 5f 6e 73 22 3a 22 37 31 30 30 30 30 30 31 22 2c 22 70 61 79 6c 6f 61 64 5f 66 6f 72 6d 61 74 22 3a 22 66 69 78 74 75 72 65 22 2c 22 72 65 63 6f 72 64 5f 69 64 22 3a 22 72 75 6e 3a 30 3a 30 22 2c 22 73 65 71 75 65 6e 63 65 22 3a 31 2c 22 73 74 72 65 61 6d 5f 69 64 22 3a 22 72 31 2d 31 22 2c 22 74 79 70 65 22 3a 22 70 72 6f 66 69 6c 65 22 7d 00 0a ff
gap: 0000003700000000 7b 22 72 65 61 73 6f 6e 22 3a 22 71 75 65 75 65 5f 66 75 6c 6c 22 2c 22 73 74 72 65 61 6d 5f 69 64 22 3a 22 72 31 2d 31 22 2c 22 74 79 70 65 22 3a 22 67 61 70 22 7d
end: 0000004200000000 7b 22 6f 6b 22 3a 66 61 6c 73 65 2c 22 72 65 61 73 6f 6e 22 3a 22 71 75 65 75 65 5f 66 75 6c 6c 22 2c 22 73 74 72 65 61 6d 5f 69 64 22 3a 22 72 31 2d 31 22 2c 22 74 79 70 65 22 3a 22 65 6e 64 22 7d
```

`run_output_tests.sh` tests the real FIFO, short writes, and frame boundaries.
`run_collection_rpc_test.sh` covers the complete handshake and selection
invariance. Set `JOBLENS_STREAM_BENCH_DIR` to a new output directory when running
the latter runner to collect the synthetic paired benchmark rather than the
regression suite. The benchmark is local, not a node rollout or production SLO.
