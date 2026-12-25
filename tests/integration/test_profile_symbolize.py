"""Offline CLI contract. Compile fixtures but never execute them."""
import json
from pathlib import Path
import re
import struct
import subprocess
import sys
import tempfile
import unittest


CLI = Path(__file__).resolve().parents[2] / "scripts/profile_symbolize.py"
PROVENANCE = {"arch": "x86_64", "offset_kind": "elf_file_offset"}
BUILD_ID = "ab" * 20
SOURCE = """\
static inline __attribute__((always_inline)) int inside(int a) {
    return a * 5 + 17;
}
__attribute__((noinline)) int outside(int a) {
    return inside(a);
}
int main(int argc, char **argv) { return outside(argc); }
#ifdef ALIAS
extern int also(int) __attribute__((alias("outside")));
#endif
"""


def compile_elf(directory, *options, identity="0x" + BUILD_ID):
    elf = directory / "app"
    subprocess.run(["gcc", "-O2", "-g", "-fcf-protection=none", *options, "-Wl,--build-id=" + identity,
                    directory / "fixture.c", "-o", elf], check=True)
    # Independent truth: objdump labels the symbol with its file offset.
    dump = subprocess.check_output(["objdump", "-dF", elf], text=True)
    label = re.search(r"<(?:outside|also)> \(File Offset: 0x([a-f0-9]+)\):", dump)
    offset = int(label[1], 16)
    return elf, offset


def ref(offset, **fields):
    return {**PROVENANCE, "build_id": BUILD_ID, "offset": hex(offset), **fields}


class Symbolize(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        (self.directory / "fixture.c").write_text(SOURCE)
        self.elf, self.offset = compile_elf(self.directory, "-no-pie")

    def run_cli(self, data, *args, full=False):
        result = subprocess.run([sys.executable, CLI, "--elf", self.elf, *args],
                                input=json.dumps(data), capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn(str(self.directory), result.stdout)
        output = json.loads(result.stdout)
        return output if full else output["results"]

    def reject(self, rows, reason=None):
        self.assertTrue(rows)
        for row in rows:
            self.assertNotIn("function", row)
            self.assertNotIn("locations", row)
            self.assertNotIn(row["status"], ("function_only", "source_line"))
            if reason:
                self.assertEqual(row["status"], reason)

    def test_exec_pie_and_dso_support_inline_locations(self):
        for flags in [("-no-pie",), ("-pie", "-fPIE"), ("-shared", "-fPIC")]:
            with self.subTest(flags=flags):
                _, offset = compile_elf(self.directory, *flags)
                frame = f"u:{BUILD_ID}+{hex(offset)}"
                rows = self.run_cli({"frame_refs": [ref(offset, frame=frame, weight=8),
                                                     ref(offset, sampled_calls=2, sampled_bytes=30)]})
                self.assertEqual(rows[0]["weight"], 8)
                self.assertEqual(rows[1]["sampled_bytes"], 30)
                self.assertEqual(rows[1]["sampled_calls"], 2)
                for row in rows:
                    self.assertEqual(row["status"], "source_line")
                    self.assertEqual(row["function"], "outside")
                    self.assertEqual(row["locations"], [
                        {"function": "inside", "file": "fixture.c", "line": 2},
                        {"function": "outside", "file": "fixture.c", "line": 5}])

    def test_invalid_or_conflicting_evidence_cannot_name_a_function(self):
        good = ref(self.offset)
        refs = [{k: v for k, v in good.items() if k != key} for key in good]
        refs += [ref(self.offset, **fields) for fields in [
            {"arch": "aarch64"}, {"offset_kind": "runtime_ip"},
            {"frame": f"u:{BUILD_ID}+0x1"}, {"frame": f"u:{'12'*20}+{hex(self.offset)}"},
            {"build_id": "12" * 20}, {"build_id": "ab" * 19}, {"build_id": "00" * 20},
            {"sha256": "0" * 64}, {"file_offset": "10"}, {"ref_version": 2}]]
        refs += [dict(good, offset=value) for value in [
            str(self.offset), self.offset, 0.5, True, "-1", "0x10000000000000000"]]
        rows = self.run_cli({"frame_refs": refs})
        self.assertEqual(len(rows), len(refs))
        self.reject(rows)
        self.reject(self.run_cli({"frame_refs": [good], "arch": "aarch64"}))
        self.reject(self.run_cli({"frame_refs": [good], "stack_provenance": {"arch": "aarch64"}}))
        self.reject(self.run_cli({"frame_refs": [good], "ref_version": True}))
        self.reject(self.run_cli({"frame_refs": [dict(good, schema="future/v2")]}))

    def test_missing_and_changed_artifact_are_explicit(self):
        sample = {"frame_refs": [ref(self.offset)]}
        self.elf.rename(self.directory / "old")
        self.reject(self.run_cli(sample), "missing_artifact")
        compile_elf(self.directory, identity="0x" + "cd" * 20)
        self.reject(self.run_cli(sample), "module_mismatch")

    def test_spectra_record_count_and_quality_are_not_a_raw_records_page(self):
        summary = {"preset": "on-cpu", "unit": "samples", "records": 5, "protocol_version": 1,
                   "frame_refs": [ref(self.offset, weight=7)], "frame_refs_truncated": True,
                   "source_mapping": {"mode": "local_elf", "recipe_version": 1,
                                      "offset_kind": "elf_file_offset"},
                   "stack_quality": {"missing_provenance": 1, "unresolved_user_leaf_weight": 2,
                                     "unresolved_user_slot_weight": 4, "private": 5}}
        output = self.run_cli(summary, full=True)
        self.assertEqual(output["results"][0]["function"], "outside")
        self.assertTrue(output["frame_refs_truncated"])
        self.assertEqual(output["stack_quality"], {"missing_provenance": 1,
                         "unresolved_user_leaf_weight": 2, "unresolved_user_slot_weight": 4})
        for conflict in [{"protocol_version": 2}, {"schema": "job_cpu_flamegraph/v2"},
                         {"unit": "nanoseconds"}, {"preset": "span-wall"},
                         {"preset": "file-io"}, {"schema": "file_io_sample/v1"},
                         {"source_mapping": {"recipe_version": 2}},
                         {"source_mapping": {"offset_kind": "elf_vaddr"}},
                         {"source_mapping": {"mode": "remote"}},
                         {"stack_provenance": {"kernel_frames": "ip"}}]:
            self.reject(self.run_cli(dict(summary, **conflict)), "invalid_provenance")

    def test_load_end_hole_nonexec_and_juno_wrapped_offset(self):
        loads = subprocess.check_output(["readelf", "-lW", self.elf], text=True)
        rx = next(line.split() for line in loads.splitlines()
                  if line.lstrip().startswith("LOAD ") and " E " in line)
        end = int(rx[1], 16) + int(rx[4], 16)
        rows = self.run_cli({"frame_refs": [ref(v) for v in (1, end, end + 1, 0xffffffffffc00003)]})
        self.reject(rows, "offset_out_of_range")

    def test_wrong_machine_overflow_and_overlapping_loads(self):
        original = self.elf.read_bytes()
        phoff, = struct.unpack_from("<Q", original, 32)
        entry, count = struct.unpack_from("<HH", original, 54)
        headers = [phoff + entry * i for i in range(count)]
        rx = next(i for i in headers if struct.unpack_from("<II", original, i) == (1, 5))
        other = next(i for i in headers if struct.unpack_from("<II", original, i) == (1, 4))
        for index, data in [(18, struct.pack("<H", 183)),
                            (rx + 16, struct.pack("<Q", 2**64 - 1)),
                            (other, original[rx:rx + entry])]:
            self.elf.write_bytes(original[:index] + data + original[index + len(data):])
            self.reject(self.run_cli({"frame_refs": [ref(self.offset)]}))

    def test_unknown_id_short_id_and_alias_are_not_definite(self):
        for identity in ("none", "0xab", "0x" + BUILD_ID + "cd"):
            _, offset = compile_elf(self.directory, identity=identity)
            self.reject(self.run_cli({"frame_refs": [ref(offset, build_id="ab" + "00" * 19),
                                                    ref(offset)]}))
        _, offset = compile_elf(self.directory, "-DALIAS")
        self.reject(self.run_cli({"frame_refs": [ref(offset)]}), "ambiguous_symbol")

    def test_stripped_without_symbols_explicit_debug_and_wrong_debug(self):
        debug = self.directory / "app.debug"
        subprocess.run(["objcopy", "--only-keep-debug", self.elf, debug], check=True)
        subprocess.run(["strip", "--strip-all", self.elf], check=True)
        subprocess.run(["objcopy", "--add-gnu-debuglink=" + str(debug), self.elf], check=True)
        sample = {"frame_refs": [ref(self.offset)]}
        self.reject(self.run_cli(sample))
        row, = self.run_cli(sample, "--debug", debug)
        self.assertEqual((row["status"], row["function"]), ("source_line", "outside"))
        debug.write_bytes(debug.read_bytes().replace(bytes.fromhex(BUILD_ID), b"Z" * 20))
        self.reject(self.run_cli(sample, "--debug", debug), "module_mismatch")

    def test_dynsym_only_and_gap_after_function(self):
        _, offset = compile_elf(self.directory, "-shared", "-fPIC")
        subprocess.run(["strip", "--strip-all", self.elf], check=True)
        exports = subprocess.check_output(["nm", "-DS", self.elf], text=True)
        size = int(next(line.split()[1] for line in exports.splitlines() if line.endswith(" T outside")), 16)
        rows = self.run_cli({"frame_refs": [ref(offset), ref(offset + size)]})
        self.assertEqual(rows[0]["status"], "function_only")
        self.assertEqual(rows[0]["function"], "outside")
        self.assertNotIn("locations", rows[0])
        self.reject(rows[1:])

    def test_raw_cpu_preserves_unknowns_weights_and_recursion(self):
        frame = f"u:{BUILD_ID}+{hex(self.offset)}"
        cpu = {"folded": f"comm;{frame};[user-unresolved];{frame} 34\n",
               "unit": "nanoseconds", "mode": "offcpu", "frame_refs": [ref(0)],
               "stack_provenance": {**PROVENANCE, "user_frame_format": "build_id+offset"}}
        known, missing = self.run_cli({"records": [cpu]})
        self.assertEqual(known["function"], "outside")
        self.assertEqual((known["positions"], known["weight"], known["unit"]),
                         ([0, 2], 34, "nanoseconds"))
        self.assertEqual(missing["positions"], [1])
        self.reject([missing], "user_unresolved")
        cpu["stack_provenance"]["kernel_frames"] = "raw"
        self.reject(self.run_cli(cpu))
        del cpu["stack_provenance"]["kernel_frames"]
        del cpu["stack_provenance"]["arch"]
        self.reject(self.run_cli(cpu))

    def test_raw_cpu_malformed_stack_does_not_establish_a_function(self):
        frame = f"u:{BUILD_ID}+{hex(self.offset)}"
        cpu = {"mode": "offcpu", "unit": "nanoseconds", "folded": f"comm;{frame} 12",
               "stack_provenance": {**PROVENANCE, "user_frame_format": "build_id+offset"}}
        for change in [{"unit": "samples"}, {"capture_protocol_version": 2},
                       {"preset": "on-cpu"}, {"folded": f";{frame} 12"},
                       {"folded": f"comm;{frame} 0"}, {"folded": f"comm;k:foo;{frame} 12"},
                       {"folded": f"comm;{frame};[kernel-unresolved];[user-unresolved] 12"}]:
            with self.subTest(change=change):
                self.reject(self.run_cli(dict(cpu, **change)))

    def test_io_inherits_stack_evidence_and_rejects_conflicts(self):
        frame = {"build_id": BUILD_ID, "file_offset": str(self.offset)}
        sample = {"file_ref": "/private/path", "stack": {
            **PROVENANCE, "state": "partial", "frames": [frame, frame,
                dict(frame, arch="aarch64"), dict(frame, file_offset=hex(self.offset))]}}
        rows = self.run_cli(sample)
        self.assertNotIn("/private/path", str(rows))
        self.assertNotIn("positions", rows[0])
        self.assertEqual((rows[0]["function"], rows[0]["retained_indices"], rows[0]["state"]),
                         ("outside", [0, 1], "partial"))
        self.reject(rows[1:])
        self.reject(self.run_cli(dict(sample, ref_version=2)))
        self.reject(self.run_cli(dict(sample, arch="aarch64")))
        self.reject(self.run_cli(dict(sample, kind="summary")))
        self.reject(self.run_cli(dict(sample, stack=dict(sample["stack"], frames=[frame] * 17))))
        self.reject(self.run_cli(dict(sample, stack=dict(sample["stack"], reason="unwind_failed"))))
        self.reject(self.run_cli(dict(sample, preset="file-io-summary")))
        sample["stack"]["state"] = "unavailable"
        self.reject(self.run_cli(sample))


if __name__ == "__main__":
    unittest.main()
