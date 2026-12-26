# Resolve CPU and File I/O user frames locally (recipe v1)

Run [profile_symbolize.py](../scripts/profile_symbolize.py) on the Agent host with
Python 3 and GNU binutils (`readelf`, `c++filt`, `addr2line`). Select the exact
executable or shared object from a trusted local copy of the job's build or
container. A matching filename or source revision is insufficient. Do not use
paths, commands or download instructions from the profile. The script does not
run the target or contact a node.

```sh
python3 scripts/profile_symbolize.py --elf ./artifacts/app < summary.json
# Optional: a detached debug file from the same build.
python3 scripts/profile_symbolize.py --elf ./artifacts/app \
    --debug ./artifacts/app.debug < records.json
```

Supply one JSON object on stdin. For a Spectra result, use the summary object
containing `frame_refs`. Each reference needs its own architecture, offset kind,
20-byte GNU build ID and hexadecimal file offset. If present, `frame` must agree.
For example, this is the shape of one CPU reference; the ID and offset below
are illustrative, not a lookup for an arbitrary local file.

```json
{
  "protocol_version": 1,
  "preset": "on-cpu",
  "records": 5,
  "unit": "samples",
  "frame_refs": [{
    "frame": "u:0123456789abcdef0123456789abcdef01234567+0x1080",
    "arch": "x86_64",
    "offset_kind": "elf_file_offset",
    "build_id": "0123456789abcdef0123456789abcdef01234567",
    "offset": "0x1080",
    "weight": 3
  }]
}
```

File I/O sample references use `sampled_calls` and `sampled_bytes` instead of
CPU weight. Aggregate I/O operation summaries have no stack to resolve.
Never reconstruct missing provenance from a capability descriptor.

A Core v1 record or a page `{"records":[...]}` also works:

- CPU: `folded` takes precedence over the record's second, possibly truncated
  `frame_refs` view. Use the original `mode` and `unit` pair (`oncpu` and `samples`
  or `offcpu` and `nanoseconds`) and `stack_provenance` with `arch=x86_64`,
  `user_frame_format=build_id+offset` and `offset_kind=elf_file_offset`.
  Each `[user-unresolved]` stays unknown. Kernel frames are not resolved here.
- File I/O: `stack.state` must be `available` or `partial`. Each entry in
  `stack.frames` has a build ID and a **decimal string** `file_offset`, and
  inherits `stack.arch` and `stack.offset_kind`. `file_ref` identifies the
  object being accessed, not the executing code. A partial stack has already
  lost slots; positions refer only to the retained entries.

## Read the result

The JSON `results` array carries zero-based `record` and summary `index`, or
raw CPU `row` and `positions` (excluding the command label), or I/O
`retained_indices` (indices in the compacted array).
Repeated references in one stack share a result with all their positions.
One stack can contribute weight to multiple distinct frames. **Do not sum
frame weights** to estimate window totals. Keep samples, off-CPU nanoseconds,
I/O calls and bytes separate. Preserve `stack_quality` and
`frame_refs_truncated` when present: summary truncation limits the references
seen here, not the number of samples collected.

Run once per candidate ELF, correlating by record and index or position.
Only `function_only` and `source_line` establish a function; the latter also
has `locations` in inline order, innermost first, with file basenames and
positive lines. Consult source only at the matching revision. All other
statuses leave the reference unresolved. A valid input can produce entirely
unresolved results and exit successfully; malformed input exits nonzero.

| Status examples | Interpretation |
| --- | --- |
| `invalid_provenance`, `conflicting_reference`, `invalid_offset` | Missing or contradictory metadata, unsupported version or malformed offset. |
| `missing_artifact`, `module_mismatch`, `invalid_build_id` | Supply the correct local files. Never pad, truncate or guess an ID. |
| `offset_out_of_range`, `ambiguous_segment`, `invalid_segment` | No safe mapping from file byte to executable address. |
| `unknown_symbol`, `ambiguous_symbol` | No unique defined, nonzero function range. A nearby export is not evidence. |
| `artifact_error` | Check the trusted file and GNU binutils installation. |

The resolver checks little-endian x86-64 ET_EXEC/ET_DYN and the complete
nonzero GNU ID, including any supplied debug file. Build IDs identify a build,
not immutable file contents; use stable trusted artifacts. There is no hash or
IP fallback. For file offset `F`, require a single executable `PT_LOAD` in the
runtime file with `p_offset <= F < p_offset + p_filesz` and valid file and
address bounds. Compute `V = p_vaddr + (F - p_offset)` once: e.g. `0x1080` in
a segment starting at file byte `0x1000` and VMA `0x401000` gives `0x401080`.
Do not subtract ASLR or adjust return addresses. The tool conservatively
requires an executable section and an unambiguous covering function symbol
even for line lookup; DWARF-only functions can remain unknown. It does not
infer lines from a stripped file's nearest symbol.

Run the offline regression suite with GCC and GNU binutils:

```sh
python3 tests/integration/test_profile_symbolize.py
```
