"""Synthetic archive and exact-binary smoke tests for verify-release.py."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shlex
import tempfile
import tarfile
import textwrap
import time
import unittest
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "verify-release.py"
REPOSITORY = "https://github.com/example/spacedeck"
REVISION = "0123456789abcdef0123456789abcdef01234567"
VERSION = "0.2.0"
TARGET = "x86_64-unknown-linux-musl"
ROOT = f"spacedeck-{VERSION}-{TARGET}"
SOURCE_ROOT = Path(__file__).resolve().parents[3]

_SPEC = importlib.util.spec_from_file_location("verify_release", SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
verify_release = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(verify_release)


def elf(machine: int = 62, *, interp: bool = False, bad_ph_range: bool = False) -> bytes:
    data = bytearray(128)
    data[:7] = b"\x7fELF\x02\x01\x01"
    import struct

    struct.pack_into(
        "<HHIQQQIHHHHHH", data, 16, 2, machine, 1, 0x400040, 64,
        0, 0, 64, 56, 1, 0, 0, 0,
    )
    struct.pack_into(
        "<IIQQQQQQ", data, 64, 3 if interp else 1, 5, 0,
        0x400000, 0, len(data), len(data), 0x1000,
    )
    if bad_ph_range:
        struct.pack_into("<Q", data, 64 + 8, len(data) + 1)
    return bytes(data)


def members() -> dict[str, tuple[str, int, bytes | None]]:
    return {
        ROOT: ("dir", 0o755, None),
        f"{ROOT}/cockpit": ("dir", 0o755, None),
        f"{ROOT}/spacedeck": ("file", 0o755, elf()),
        f"{ROOT}/README.md": (
            "file", 0o644,
            f"# Spacedeck\n[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n".encode(),
        ),
        f"{ROOT}/CHANGELOG.md": (
            "file", 0o644,
            f"## [{VERSION}] — Candidate\n[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n".encode(),
        ),
        f"{ROOT}/LICENSE-APACHE": (
            "file", 0o644, (SOURCE_ROOT / "LICENSE-APACHE").read_bytes(),
        ),
        f"{ROOT}/LICENSE-MIT": ("file", 0o644, (SOURCE_ROOT / "LICENSE-MIT").read_bytes()),
        f"{ROOT}/LICENSE-CDLA-Permissive-2.0": (
            "file", 0o644,
            b"Community Data License Agreement - Permissive - Version 2.0\n",
        ),
        f"{ROOT}/cockpit/cockpit.js": (
            "file", 0o644,
            b'const wasm = new URL("cockpit_bg.wasm", import.meta.url);\n'
            b"async function __wbg_init() { return wasm; }\n",
        ),
        f"{ROOT}/cockpit/cockpit_bg.wasm": (
            "file", 0o644, b"\0asm\x01\0\0\0\x00\x02\x01x",
        ),
    }


class VerifyReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="spacedeck-verify-release-")
        self.directory = Path(self.temporary.name)
        self.archive = self.directory / f"{ROOT}.tar.gz"
        self.checksum = self.directory / f"{ROOT}.tar.gz.sha256"
        self.cdla_patch = mock.patch.object(
            verify_release, "CDLA_LICENSE_SHA256",
            hashlib.sha256(members()[f"{ROOT}/LICENSE-CDLA-Permissive-2.0"][2]).hexdigest(),
        )
        self.cdla_patch.start()

    def tearDown(self):
        self.cdla_patch.stop()
        self.temporary.cleanup()

    def write_archive(self, edits=None, extra=None, duplicate=None):
        items = members()
        if edits:
            edits(items)
        if extra:
            items[extra[0]] = extra[1]
        with tarfile.open(self.archive, "w:gz", format=tarfile.USTAR_FORMAT) as output:
            for name, (kind, mode, data) in items.items():
                info = tarfile.TarInfo(name + ("/" if kind == "dir" else ""))
                info.mode = mode
                info.uid = 1000  # Host ownership is metadata, not a package contract.
                info.gid = 1000
                info.type = {
                    "dir": tarfile.DIRTYPE,
                    "file": tarfile.REGTYPE,
                    "symlink": tarfile.SYMTYPE,
                }[kind]
                if kind == "symlink":
                    info.linkname = "spacedeck"
                info.size = 0 if data is None else len(data)
                output.addfile(info, io.BytesIO(data) if data is not None else None)
                if name == duplicate:
                    output.addfile(info, io.BytesIO(data))
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.checksum.write_text(f"{digest}  {self.archive.name}\n", encoding="ascii")

    def inspect(self):
        return verify_release.inspect_archive(
            self.archive, self.checksum, TARGET, REPOSITORY, REVISION, VERSION
        )

    def test_valid_exact_package_shape_modes_licenses_docs_and_elf(self):
        self.write_archive()
        evidence, contents = self.inspect()
        self.assertEqual(evidence["target"], TARGET)
        self.assertEqual(evidence["version"], VERSION)
        self.assertEqual(evidence["binary"]["elf"]["machine"], "x86_64")
        self.assertEqual(evidence["binary"]["sha256"], hashlib.sha256(contents[f"{ROOT}/spacedeck"]).hexdigest())
        self.assertEqual(len(evidence["members"]), 10)
        self.assertEqual(len(evidence["source_identity_label_sha256"]), 64)
        self.assertEqual(evidence["source_binding"], "external workflow invocation; identity label only")
        self.assertEqual(len(evidence["harness_sha256"]), 64)
        self.assertEqual(len(evidence["package_docs_helper_sha256"]), 64)
        self.assertEqual(
            evidence["cockpit"]["javascript"]["syntax_check"],
            "node --check (module; not executed)",
        )
        self.assertEqual(evidence["cockpit"]["wasm"]["version"], 1)
        self.assertEqual(
            evidence["trusted_license_reference_sha256"]["LICENSE-APACHE"],
            hashlib.sha256((SOURCE_ROOT / "LICENSE-APACHE").read_bytes()).hexdigest(),
        )
        self.assertIn("Cargo.lock checksum", evidence["trusted_license_reference_source"]["LICENSE-CDLA-Permissive-2.0"])

    def test_cli_writes_machine_readable_source_artifact_binary_harness_binding(self):
        self.write_archive()
        evidence_path = self.directory / "evidence.json"
        result = verify_release.main([
            "--archive", str(self.archive), "--checksum", str(self.checksum),
            "--target", TARGET, "--repository", REPOSITORY, "--revision", REVISION,
            "--version", VERSION, "--evidence", str(evidence_path),
        ])
        self.assertEqual(result, 0)
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
        self.assertEqual(evidence["archive"]["sha256"], hashlib.sha256(self.archive.read_bytes()).hexdigest())
        self.assertEqual(evidence["binary"]["sha256"], hashlib.sha256(members()[f"{ROOT}/spacedeck"][2]).hexdigest())
        self.assertEqual(evidence["revision"], REVISION)
        self.assertIsNone(evidence["smoke"])

    def test_rejects_traversal_duplicate_unexpected_link_and_missing_member(self):
        cases = (
            (lambda items: items.update({f"{ROOT}/../escape": ("file", 0o644, b"x")}), None, None, "archive member path"),
            (None, None, f"{ROOT}/spacedeck", "duplicate archive member"),
            (None, (f"{ROOT}/extra", ("file", 0o644, b"x")), None, "unexpected archive member"),
            (lambda items: items.pop(f"{ROOT}/cockpit/cockpit.js"), None, None, "missing required members"),
        )
        for edit, extra, duplicate, message in cases:
            with self.subTest(message=message):
                self.write_archive(edit, extra, duplicate)
                with self.assertRaisesRegex(verify_release.VerificationError, message):
                    self.inspect()

    def test_rejects_links_wrong_modes_wrong_arch_and_wrong_docs(self):
        def bad_mode(items):
            items[f"{ROOT}/spacedeck"] = ("file", 0o644, elf())

        def bad_arch(items):
            items[f"{ROOT}/spacedeck"] = ("file", 0o755, elf(183))

        def bad_docs(items):
            items[f"{ROOT}/README.md"] = ("file", 0o644, b"# No revision links\n")

        for edit, message in (
            (bad_mode, "wrong mode"), (bad_arch, "ELF architecture mismatch"),
            (bad_docs, "relative links|repository revision"),
        ):
            with self.subTest(message=message):
                self.write_archive(edit)
                with self.assertRaisesRegex(verify_release.VerificationError, message):
                    self.inspect()

        # A symlink is rejected before any extraction is attempted.
        self.write_archive(extra=(f"{ROOT}/spacedeck-link", ("symlink", 0o777, None)))
        with self.assertRaisesRegex(verify_release.VerificationError, "unexpected archive member|unsupported archive member type"):
            self.inspect()

    def test_rejects_wrong_document_revision_version_and_spdx_license(self):
        def wrong_revision(items):
            name = f"{ROOT}/CHANGELOG.md"
            text = items[name][2].decode().replace(REVISION, "f" * 40)
            items[name] = ("file", 0o644, text.encode())

        def wrong_version(items):
            name = f"{ROOT}/CHANGELOG.md"
            text = f"## [0.1.0] - Old release\n[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n"
            items[name] = ("file", 0o644, text.encode())

        def wrong_license(items):
            name = f"{ROOT}/LICENSE-CDLA-Permissive-2.0"
            items[name] = ("file", 0o644, b"Unrelated license text\n")

        for edit, message in (
            (wrong_revision, "repository revision"),
            (wrong_version, "no section for version"),
            (wrong_license, "trusted reference"),
        ):
            with self.subTest(message=message):
                self.write_archive(edit)
            with self.assertRaisesRegex(verify_release.VerificationError, message):
                self.inspect()

    def test_rejects_reference_style_docs_even_with_revision_link(self):
        contents = (
            f"[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n[guide][g]\n\n[g]: https://example.test/guide\n",
            f"[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n[web](<https://example.test>)\n",
            f"[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n[web](https://example.test \"title\")\n",
            f"[plan]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n![image](https://example.test/image.png)\n",
        )
        for document in contents:
            def reference_doc(items):
                items[f"{ROOT}/README.md"] = ("file", 0o644, document.encode())

            with self.subTest(document=document):
                self.write_archive(reference_doc)
                with self.assertRaisesRegex(verify_release.VerificationError, "package-docs contract|not fully revision-linked"):
                    self.inspect()

    def test_rejects_short_and_malformed_elf_and_glibc_interpreter(self):
        cases = (
            (lambda items: items.update({f"{ROOT}/spacedeck": ("file", 0o755, b"\x7fELF\x02\x01\x01" + b"x" * 13)}), "not an ELF executable"),
            (lambda items: items.update({f"{ROOT}/spacedeck": ("file", 0o755, elf(bad_ph_range=True))}), "program table or entry point is out of range|segment extends beyond"),
            (lambda items: items.update({f"{ROOT}/spacedeck": ("file", 0o755, elf(interp=True))}), "dynamic interpreter"),
        )
        for edit, message in cases:
            with self.subTest(message=message):
                self.write_archive(edit)
                with self.assertRaisesRegex(verify_release.VerificationError, message):
                    self.inspect()

    def test_locked_cdla_source_version_and_checksum_are_pinned(self):
        with mock.patch.object(verify_release, "CDLA_LICENSE_VERSION", "9.9.9"):
            with self.assertRaisesRegex(verify_release.VerificationError, "Cargo.lock has"):
                verify_release._trusted_licenses()

    def test_rejects_malformed_wasm_and_javascript(self):
        for name, contents, message in (
            ("cockpit_bg.wasm", b"this is not wasm", "WebAssembly v1 header"),
            ("cockpit_bg.wasm", b"\0asm\x01\0\0\0\x01\x7f", "extends beyond"),
            ("cockpit.js", b"function __wbg_init() { new URL('cockpit_bg.wasm'", "node --check rejected"),
            ("cockpit.js", b'async function __wbg_init() { new URL("cockpit_bg.wasm", import.meta.url); ] }', "node --check rejected"),
        ):
            with self.subTest(name=name, message=message):
                def edit(items):
                    member = f"{ROOT}/cockpit/{name}"
                    items[member] = ("file", 0o644, contents)
                self.write_archive(edit)
                with self.assertRaisesRegex(verify_release.VerificationError, message):
                    self.inspect()

    def test_node_parser_accepts_generated_regex_and_never_executes_javascript(self):
        source = (
            b'const builtInMatches = /\\[object ([^\\]]+)\\]/.exec(toString.call(val));\n'
            b'const wasm = new URL("cockpit_bg.wasm", import.meta.url);\n'
            b'async function __wbg_init() { return wasm; }\n'
            b'throw new Error("syntax check must not execute this module");\n'
        )
        result = verify_release._check_javascript(source)
        self.assertEqual(result["syntax_check"], "node --check (module; not executed)")
        invalid = source.replace(b"return wasm;", b"const broken = ;")
        with self.assertRaisesRegex(verify_release.VerificationError, "node --check rejected"):
            verify_release._check_javascript(invalid)

    def test_explicit_node_outside_system_path_parses_module_without_execution(self):
        real_node = verify_release.shutil.which("node")
        self.assertIsNotNone(real_node, "Node is required for the real parser regression")
        real_node = str(real_node)
        node = self.directory / "private-tools" / "node"
        node.parent.mkdir()
        receipt = self.directory / "node-invocation.txt"
        node.write_text(
            "#!/bin/sh\n"
            f"printf '%s\\n' \"$*\" \"$PATH\" > {shlex.quote(str(receipt))}\n"
            f"exec {shlex.quote(real_node)} \"$@\"\n",
            encoding="utf-8",
        )
        node.chmod(0o755)
        self.assertNotIn(str(node.parent), verify_release.SYSTEM_PATH.split(":"))
        source = (
            b'const wasm = new URL("cockpit_bg.wasm", import.meta.url);\n'
            b"async function __wbg_init() { return wasm; }\n"
            b'throw new Error("syntax check must not execute this module");\n'
        )
        with mock.patch.dict(os.environ, {"SPACEDECK_VERIFY_NODE": str(node)}):
            evidence = verify_release._check_javascript(source)
        self.assertEqual(evidence["syntax_check"], "node --check (module; not executed)")
        self.assertEqual(evidence["exit"], 0)
        self.assertEqual(
            receipt.read_text(encoding="utf-8").splitlines(),
            ["--check --input-type=module", verify_release.SYSTEM_PATH],
        )

    def test_invalid_explicit_node_refuses_without_system_path_fallback(self):
        fallback = "/system/path/node"
        selections = (
            "",
            "relative/node",
            str(self.directory / "missing-node"),
            str(self.directory),
        )
        non_executable = self.directory / "not-executable-node"
        non_executable.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        selections += (str(non_executable),)
        source = members()[f"{ROOT}/cockpit/cockpit.js"][2]
        for selection in selections:
            with self.subTest(selection=selection):
                with mock.patch.dict(os.environ, {"SPACEDECK_VERIFY_NODE": selection}):
                    with mock.patch.object(verify_release.shutil, "which", return_value=fallback) as which:
                        with self.assertRaisesRegex(verify_release.VerificationError, "SPACEDECK_VERIFY_NODE"):
                            verify_release._check_javascript(source)
                which.assert_not_called()

    def test_unset_explicit_node_uses_restricted_system_path(self):
        fallback = "/usr/bin/node"
        source = members()[f"{ROOT}/cockpit/cockpit.js"][2]
        with mock.patch.dict(os.environ):
            os.environ.pop("SPACEDECK_VERIFY_NODE", None)
            with mock.patch.object(verify_release.shutil, "which", return_value=fallback) as which:
                with mock.patch.object(verify_release, "_node_check", return_value=0) as node_check:
                    evidence = verify_release._check_javascript(source)
        which.assert_called_once_with("node", path=verify_release.SYSTEM_PATH)
        self.assertEqual(node_check.call_args.args[0], fallback)
        self.assertEqual(evidence["exit"], 0)

    def test_missing_node_is_an_explicit_tool_error(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("SPACEDECK_VERIFY_NODE", None)
            with mock.patch.object(verify_release.shutil, "which", return_value=None):
                with self.assertRaisesRegex(verify_release.VerificationError, "required JavaScript syntax checker `node` is missing"):
                    verify_release._check_javascript(members()[f"{ROOT}/cockpit/cockpit.js"][2])

    def test_checksum_name_and_digest_are_bound_to_archive(self):
        self.write_archive()
        self.checksum.write_text("0" * 64 + f"  {self.archive.name}\n", encoding="ascii")
        with self.assertRaisesRegex(verify_release.VerificationError, "does not match"):
            self.inspect()

    def test_smoke_helper_checks_exact_binary_outputs_and_exit(self):
        binary = self.directory / "spacedeck"
        environment_file = self.directory / "private-env.txt"
        script = (
            "#!/bin/sh\n"
            "if [ \"$1\" = --version ]; then env > ENV_FILE; stat -c 'runtime_mode=%a' \"$XDG_RUNTIME_DIR\" >> ENV_FILE; echo 'spacedeck 0.2.0'; "
            "else echo 'Usage: spacedeck'; fi\n"
        )
        binary.write_text(script.replace("ENV_FILE", str(environment_file)), encoding="utf-8")
        binary.chmod(0o755)
        result = verify_release._run_smoke(binary, ["--version", "--help"], VERSION, 2, 1024)
        self.assertEqual([check["exit"] for check in result["checks"]], [0, 0])
        self.assertTrue(result["private_state"])
        self.assertEqual(result["host_architecture"], verify_release.platform.machine().lower())
        self.assertTrue(result["xdg_roots_private"])
        self.assertTrue(result["short_tmp"])
        self.assertTrue(result["state_sentinels_unchanged"])
        self.assertTrue(result["process_groups_clean"])
        environment = dict(
            line.split("=", 1)
            for line in environment_file.read_text(encoding="utf-8").splitlines()
            if "=" in line
        )
        self.assertEqual(environment["PATH"], "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
        for name in (
            "HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
            "XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS",
        ):
            self.assertNotEqual(environment[name], os.environ.get(name))
            self.assertIn("spacedeck-release-smoke-", environment[name])
        self.assertTrue(environment["TMPDIR"].startswith("/tmp/sdt."))
        self.assertLess(len(environment["TMPDIR"]), 20)
        self.assertFalse(Path(environment["TMPDIR"]).exists())
        self.assertEqual(environment["runtime_mode"], "700")
        binary.write_text("#!/bin/sh\necho wrong\n", encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "did not report"):
            verify_release._run_smoke(binary, ["--version"], VERSION, 2, 1024)
        binary.write_text("#!/bin/sh\necho 'spacedeck 10.2.0'\n", encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "did not report"):
            verify_release._run_smoke(binary, ["--version"], VERSION, 2, 1024)
        binary.write_text("#!/bin/sh\nprintf 'x%.0s' $(seq 1 2048)\n", encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "output exceeded"):
            verify_release._run_smoke(binary, ["--help"], VERSION, 2, 1024)

        child_pid_path = self.directory / "overflow-child.pid"
        binary.write_text(textwrap.dedent("""\
            #!/bin/sh
            sleep 30 >/dev/null 2>&1 &
            echo "$!" > CHILD_PID_PATH
            dd if=/dev/zero bs=2048 count=1 2>/dev/null | tr '\\0' x
            """).replace("CHILD_PID_PATH", str(child_pid_path)), encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "output exceeded"):
            verify_release._run_smoke(binary, ["--help"], VERSION, 2, 1024)
        child_pid = int(child_pid_path.read_text(encoding="ascii"))
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with self.assertRaises(ProcessLookupError):
            os.kill(child_pid, 0)

    def test_smoke_kills_spawned_child_and_checks_private_state_sentinels(self):
        binary = self.directory / "spacedeck"
        child_pid_path = self.directory / "child.pid"
        binary.write_text(textwrap.dedent("""\
            #!/bin/sh
            sleep 30 >/dev/null 2>&1 &
            echo "$!" > CHILD_PID_PATH
            echo 'spacedeck 0.2.0'
            """).replace("CHILD_PID_PATH", str(child_pid_path)), encoding="utf-8")
        binary.chmod(0o755)
        with self.assertRaisesRegex(verify_release.VerificationError, "spawned child processes"):
            verify_release._run_smoke(binary, ["--version"], VERSION, 2, 1024)
        child_pid = int(child_pid_path.read_text(encoding="ascii"))
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with self.assertRaises(ProcessLookupError):
            os.kill(child_pid, 0)

        child_pid_path.unlink()
        binary.write_text(textwrap.dedent("""\
            #!/bin/sh
            sleep 30 >/dev/null 2>&1 &
            echo "$!" > CHILD_PID_PATH
            wait
            """).replace("CHILD_PID_PATH", str(child_pid_path)), encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "timed out"):
            verify_release._run_smoke(binary, ["--help"], VERSION, 1, 1024)
        child_pid = int(child_pid_path.read_text(encoding="ascii"))
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with self.assertRaises(ProcessLookupError):
            os.kill(child_pid, 0)

        binary.write_text(textwrap.dedent("""\
            #!/bin/sh
            printf changed >> "$XDG_STATE_HOME/spacedeck/audit.jsonl"
            echo 'spacedeck 0.2.0'
            """), encoding="utf-8")
        with self.assertRaisesRegex(verify_release.VerificationError, "sentinel changed"):
            verify_release._run_smoke(binary, ["--version"], VERSION, 2, 1024)

    def test_native_smoke_refuses_cross_architecture(self):
        contents = {f"{ROOT}/spacedeck": elf()}
        with mock.patch.object(verify_release.platform, "machine", return_value="aarch64"):
            with self.assertRaisesRegex(verify_release.VerificationError, "requires x86_64 host"):
                verify_release.run_native_smoke(TARGET, contents, VERSION)


if __name__ == "__main__":
    unittest.main()
