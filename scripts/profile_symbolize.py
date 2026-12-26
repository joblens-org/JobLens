#!/usr/bin/env python3
"""Resolve JobLens v1 user frames against one trusted local ELF. See doc/profile-symbolize.md."""
import argparse
from bisect import bisect_left
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import subprocess
import sys


LIMIT = 1 << 64
ARCH = "x86_64"
KIND = "elf_file_offset"
CPU = "job_cpu_flamegraph/v1"
IO = "file_io_sample/v1"
FRAME = re.compile(r"u:([0-9a-fA-F]{40})\+(0x[0-9a-fA-F]{1,16})")
QUALITY = {
    "missing_provenance", "unresolved_user_slot_weight", "unresolved_user_leaf_weight",
    "available", "partial", "missing", "unavailable", "disabled", "unknown",
    "missing_depth_limit", "depth_limit_reached", "missing_build_ids", "unwind_failed",
    "unsupported", "unknown_reason", "missing_frames",
}


def compatible(obj):
    """Reject explicit contradictions, even when the reference itself looks valid."""
    if not isinstance(obj, dict):
        return False
    for key in ("ref_version", "protocol_version", "recipe_version", "capture_protocol_version",
                "profile_stream_version"):
        if key in obj and (type(obj[key]) is not int or obj[key] != 1):
            return False
    return (obj.get("schema", CPU) in (CPU, IO)
            and "sha256" not in obj and obj.get("arch", ARCH) == ARCH
            and obj.get("offset_kind", KIND) == KIND
            and obj.get("user_frame_format", "build_id+offset") == "build_id+offset"
            and obj.get("kernel_frames", "symbolized_or_unresolved") == "symbolized_or_unresolved")


def valid_record(record):
    mapping = record.get("source_mapping", {})
    if (not compatible(record) or not compatible(record.get("stack_provenance", {}))
            or not compatible(mapping) or mapping.get("mode", "local_elf") != "local_elf"
            or mapping.get("requires_same_binary", True) is not True):
        return False
    if record.get("kind", "sample") != "sample":
        return False
    if "folded" in record:
        mode = record.get("mode")
        expected = {"oncpu": ("on-cpu", "samples"), "offcpu": ("off-cpu", "nanoseconds")}
        if mode not in expected:
            return False
        preset, unit = expected[mode]
        return (record.get("schema", CPU) == CPU and "stack" not in record
                and record.get("preset", preset) == preset and record.get("unit") == unit)
    if "stack" in record:
        stack = record["stack"]
        return (record.get("schema", IO) == IO and record.get("preset", "file-io") == "file-io"
                and len(stack.get("frames", [])) <= 16
                and (stack.get("state") not in ("available", "partial")
                     or stack.get("reason") not in ("unwind_failed", "unsupported")))
    if "preset" in record:
        # A summary may omit the unit, but it cannot contradict its preset.
        formats = {"on-cpu": (CPU, "samples"), "off-cpu": (CPU, "nanoseconds"),
                   "file-io": (IO, "bytes")}
        if record["preset"] not in formats:
            return False
        schema, unit = formats[record["preset"]]
        return record.get("schema", schema) == schema and record.get("unit", unit) == unit
    return True


def uint(value, decimal=False):
    pattern = r"[0-9]{1,20}" if decimal else r"0x[0-9a-fA-F]{1,16}"
    if isinstance(value, str) and re.fullmatch(pattern, value):
        n = int(value, 10 if decimal else 16)
        if n < LIMIT:
            return n
    return None


def reference(ref, parent, *, raw_io=False):
    """Return only validated fields. Never echo arbitrary record or path text."""
    if not isinstance(ref, dict):
        return {"status": "invalid_reference"}
    build = ref.get("build_id")
    if (not isinstance(build, str) or not re.fullmatch("[0-9a-fA-F]{40}", build)
            or build == "0" * 40):
        return {"status": "invalid_build_id"}
    result = {"build_id": build.lower()}
    offset = uint(ref.get("file_offset" if raw_io else "offset"), raw_io)
    if offset is None:
        return dict(result, status="invalid_offset")
    result["offset"] = hex(offset)
    if raw_io:
        result["file_offset"] = ref["file_offset"]
    if "frame" in ref:
        frame = ref["frame"]
        match = FRAME.fullmatch(frame) if isinstance(frame, str) else None
        if not match or match[1].lower() != build.lower() or uint(match[2]) != offset:
            return dict(result, status="conflicting_reference")
    if ("offset" if raw_io else "file_offset") in ref:
        return dict(result, status="conflicting_reference")

    source = parent if raw_io else ref
    if (source.get("arch") != ARCH or source.get("offset_kind") != KIND
            or not compatible(ref) or not compatible(parent)):
        return dict(result, status="invalid_provenance")
    return result


def grouped(frames, field="positions"):
    """Count one occurrence per retained stack, preserving all positions."""
    unique = {}
    for index, row in enumerate(frames):
        key = (row.get("build_id"), row.get("offset")) if "status" not in row else index
        unique.setdefault(key, row).setdefault(field, []).append(index)
    return unique.values()


def cpu_rows(record):
    provenance = record.get("stack_provenance")
    if not isinstance(provenance, dict) or provenance.get("user_frame_format") != "build_id+offset":
        provenance = {}
    for line_index, line in enumerate(record["folded"].splitlines()):
        stack, _, weight = line.rpartition(" ")
        unit = record.get("unit")
        comm, *tokens = stack.split(";")
        if not uint(weight, True) or not re.fullmatch(r"[!-~]{1,96}", comm):
            yield {"row": line_index, "status": "invalid_stack"}
            continue
        frames = []
        kernel = False
        invalid = False
        for token in tokens:
            match = FRAME.fullmatch(token)
            if kernel and (match or token == "[user-unresolved]"):
                invalid = True
            if match:
                frames.append(reference(dict(provenance, build_id=match[1], offset=match[2]), record))
            elif token == "[user-unresolved]":
                frames.append({"status": "user_unresolved"})
            elif re.fullmatch(r"k:[!-~]{1,96}", token) or token == "[kernel-unresolved]":
                kernel = True
                frames.append({"status": "kernel_frame"})
            else:
                invalid = True
                frames.append({"status": "invalid_reference"})
        for row in grouped(frames) if frames else [{"status": "no_user_frames"}]:
            if invalid:
                row.setdefault("status", "invalid_stack")
            yield dict(row, row=line_index, weight=int(weight), unit=unit)


def io_rows(record):
    stack = record["stack"]
    state = stack.get("state")
    if state not in ("available", "partial") or not stack.get("frames"):
        yield {"status": "stack_unavailable"}
        return
    frames = (reference(ref, stack, raw_io=True) for ref in stack["frames"])
    for row in grouped(frames, "retained_indices"):
        row["state"] = state
        if uint(record.get("transferred_bytes"), True) is not None:
            row.update(sampled_calls=1, sampled_bytes=record["transferred_bytes"])
        yield row


def rows(record):
    # Raw CPU records carry a truncated secondary frame_refs view. Never sum both.
    if "folded" in record:
        yield from cpu_rows(record)
    elif "stack" in record:
        yield from io_rows(record)
    elif isinstance(record.get("frame_refs"), list):
        for index, ref in enumerate(record["frame_refs"]):
            row = reference(ref, record)
            if isinstance(ref, dict):
                for key in ("weight", "sampled_calls", "sampled_bytes"):
                    value = ref.get(key)
                    if (type(value) is int and 0 <= value < LIMIT) or uint(value, True) is not None:
                        row[key] = value
            if record.get("unit") in ("samples", "nanoseconds"):
                row["unit"] = record["unit"]
            yield dict(row, index=index)
    else:
        raise ValueError("expected frame_refs, folded or stack")


def normalize(doc):
    # Spectra's "records" is a count; Core's page contains an array.
    records = doc["records"] if isinstance(doc.get("records"), list) else [doc]
    output = {"results": []}
    for index, record in enumerate(records):
        valid = valid_record(doc) and valid_record(record)
        for row in rows(record):
            if not valid:
                row.setdefault("status", "invalid_provenance")
            output["results"].append(dict(row, record=index))
    if isinstance(doc.get("stack_quality"), dict):
        output["stack_quality"] = {
            key: n for key, n in doc["stack_quality"].items()
            if key in QUALITY and type(n) is int and 0 <= n < LIMIT
        }
    if isinstance(doc.get("frame_refs_truncated"), bool):
        output["frame_refs_truncated"] = doc["frame_refs_truncated"]
    return output


def tool(*args, data=""):
    env = dict(os.environ, LC_ALL="C", DEBUGINFOD_URLS="")
    return subprocess.run(args, input=data, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", check=True, env=env).stdout


@lru_cache(maxsize=1)
def readelf_options():
    # Newer binutils may follow a debuglink by default; older releases lack -wN.
    return ["-wN"] if "no-follow-links" in tool("readelf", "--help") else []


class Artifact:
    """GNU readelf -W uses single-line rows. Operate only on explicitly supplied artifacts."""

    def __init__(self, path, *, debug=False):
        self.path = path.absolute()
        size = self.path.stat().st_size
        info = tool("readelf", *readelf_options(), "-WhlnS", self.path)
        if not (re.search(r"Class:\s+ELF64\b", info)
                and re.search(r"Data:.*little endian", info)
                and re.search(r"Machine:\s+Advanced Micro Devices X86-64\b", info)
                and re.search(r"Type:\s+(EXEC|DYN)\b", info)):
            raise ValueError("module_mismatch")
        ids = re.findall(r"Build ID: ([0-9a-fA-F]+)", info)
        if len(ids) != 1 or len(ids[0]) != 40 or int(ids[0], 16) == 0:
            raise ValueError("invalid_build_id")
        self.build = ids[0].lower()
        self.loads = []
        self.sections = {}
        self.lines = ".debug_line " in info and ".debug_info " in info
        for row in info.splitlines():
            fields = row.split()
            if fields[:1] == ["LOAD"] and not debug:
                off, addr, _, length, mem = (int(v, 16) for v in fields[1:6])
                if off + length > size or length > mem or addr + mem > LIMIT:
                    raise ValueError("invalid_segment")
                if "E" in "".join(fields[6:-1]):
                    self.loads.append((off, addr, length))
            section = re.match(r"^\s*\[\s*(\d+)\]\s+(\S+)\s+(\S+)\s+(\w+)\s+(\w+)\s+(\w+)\s+\w+\s+(\w+)", row)
            if section:
                index, name, kind, addr, off, length, flags = section.groups()
                if ("A" in flags and "X" in flags and not name.startswith((".plt", ".iplt"))
                        and (kind == "PROGBITS" or debug)):
                    self.sections[index] = (int(addr, 16), int(off, 16), int(length, 16))

    def address(self, offset):
        candidates = [addr + offset - off for off, addr, length in self.loads
                      if off <= offset < off + length]
        if not candidates:
            raise ValueError("offset_out_of_range")
        if len(candidates) != 1:
            raise ValueError("ambiguous_segment")
        return candidates[0]

    def symbols(self):
        for line in tool("readelf", *readelf_options(), "-Ws", self.path).splitlines():
            fields = line.split(None, 7)
            if len(fields) != 8 or fields[3] not in ("FUNC", "IFUNC"):
                continue
            _, value, size, kind, _, _, index, name = fields
            if index not in self.sections:
                continue
            base, _, length = self.sections[index]
            start = int(value, 16)
            end = start + int(size, 0)
            if base <= start <= end <= base + length:
                yield start, end, kind, name.split("@")[0]


def locations(artifact, addresses):
    """-a marks boundaries even when -i returns several function/file pairs."""
    if not artifact.lines or not addresses:
        return {}
    data = "".join(f"{addr:#x}\n" for addr in addresses)
    output = tool("addr2line", "-afCis", "-e", artifact.path, data=data)
    result = {}
    chunks = re.split(r"(?m)^0x([0-9a-fA-F]+)\n", output)
    for key, chunk in zip(chunks[1::2], chunks[2::2]):
        lines = chunk.splitlines()
        chain = []
        for name, source in zip(lines[::2], lines[1::2]):
            pos = re.fullmatch(r"([^/]+):([1-9][0-9]*)(?: \(discriminator \d+\))?", source)
            if pos and pos[1] != "??" and name != "??":
                chain.append({"function": name, "file": pos[1], "line": int(pos[2])})
        if chain:
            result[int(key, 16)] = chain
    return result


def resolve(results, elf, debug):
    image = Artifact(elf)
    symbols = Artifact(debug, debug=True) if debug else image
    if symbols.build != image.build:
        raise ValueError("module_mismatch")

    pending = {}
    for row in results:
        if "status" in row:
            continue
        if row["build_id"] != image.build:
            row["status"] = "module_mismatch"
            continue
        offset = uint(row["offset"])
        try:
            address = image.address(offset)
        except ValueError as exc:
            row["status"] = str(exc)
            continue
        if not any(base <= address < base + length and off + address - base == offset
                   for base, off, length in image.sections.values()):
            row["status"] = "unknown_symbol"
            continue
        pending.setdefault(address, []).append(row)
    if not pending:
        return

    # Never accept addr2line's nearest export as range evidence.
    addresses = sorted(pending)
    candidates = {addr: set() for addr in addresses}
    for start, end, kind, name in symbols.symbols():
        # A zero-length symbol cannot establish a range, but can make its entry ambiguous.
        first = bisect_left(addresses, start)
        last = bisect_left(addresses, max(start + 1, end), first)
        for address in addresses[first:last]:
            candidates[address].add((start, end, kind, name))
    matched = {}
    for addr, options in candidates.items():
        if len(options) == 1:
            start, end, kind, name = next(iter(options))
            if start < end and kind == "FUNC":
                matched[addr] = name
                continue
        for row in pending[addr]:
            row["status"] = "ambiguous_symbol" if options else "unknown_symbol"

    if matched:
        names = tool("c++filt", data="".join(name + "\n" for name in matched.values())).splitlines()
        if len(names) != len(matched):
            raise ValueError("invalid_symbol")
        sources = locations(symbols, matched)
        for addr, function in zip(matched, names):
            for row in pending[addr]:
                row.update(status="function_only", function=function)
                if addr in sources:
                    row.update(status="source_line", locations=sources[addr])


def unique_fields(items):
    obj = dict(items)
    if len(obj) != len(items):
        raise ValueError("duplicate JSON key")
    return obj


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--elf", type=Path, required=True, help="trusted local executable or DSO")
    parser.add_argument("--debug", type=Path, help="matching local detached debug file")
    args = parser.parse_args()
    try:
        doc = json.load(sys.stdin, object_pairs_hook=unique_fields)
        output = normalize(doc)
        results = output["results"]
    except (ValueError, AttributeError, TypeError):
        parser.error("expected a JSON profile summary, record or records page")

    try:
        resolve(results, args.elf, args.debug)
    except (OSError, subprocess.CalledProcessError, ValueError) as exc:
        status = "artifact_error"
        if isinstance(exc, OSError) and exc.filename not in ("readelf", "addr2line", "c++filt"):
            status = "missing_artifact"
        elif str(exc) in ("module_mismatch", "invalid_build_id", "invalid_segment"):
            status = str(exc)
        for row in results:
            row.setdefault("status", status)
    print(json.dumps(output, ensure_ascii=True))


if __name__ == "__main__":
    main()
