#!/usr/bin/env python3
"""Inspect and optionally smoke-test one Spacedeck release archive.

This verifier accepts the archive layout emitted by release.yml. It validates
all tar members before creating a private, bounded extraction for native smoke
checks. Evidence is JSON and binds the source identity, archive, binary, and
this harness by SHA-256. The source repository/revision hash labels the
invocation; workflow evidence must bind that label to the dispatched commit.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import signal
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import time

try:
    import package_docs
except ImportError:  # Script execution from a different working directory.
    import importlib.util

    _spec = importlib.util.spec_from_file_location(
        "package_docs", Path(__file__).with_name("package-docs.py")
    )
    if _spec is None or _spec.loader is None:
        raise
    package_docs = importlib.util.module_from_spec(_spec)
    sys.modules["package_docs"] = package_docs
    _spec.loader.exec_module(package_docs)


MAX_ARCHIVE_BYTES = 512 * 1024 * 1024
MAX_MEMBER_BYTES = 256 * 1024 * 1024
MAX_TOTAL_BYTES = 512 * 1024 * 1024
MAX_MEMBERS = 32
MAX_SMOKE_OUTPUT = 64 * 1024
SYSTEM_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
SMOKE_TIMEOUT_SECONDS = 15
VERSION_RE = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[.-][0-9A-Za-z.-]+)?\Z")
REVISION_RE = re.compile(r"[0-9a-fA-F]{40}\Z")
TARGETS = {
    "x86_64-unknown-linux-musl": ("x86_64", 62),
    "aarch64-unknown-linux-musl": ("aarch64", 183),
}
# The lockfile's dependency license is pinned to webpki-root-certs 1.0.10.
# Digest provenance: SHA-256 of that installed crate's LICENSE file.
CDLA_LICENSE_VERSION = "1.0.10"
CDLA_CRATE_SHA256 = "58ec80e73fd8baf57bf0d9615554c75348bda990d6d5bbeab964dd068319fecb"
CDLA_LICENSE_SHA256 = "e271993808fec50ab29350b39539cdec611a9103f827e0aa26d61da70e2d33f8"
MAX_SMOKE_CLEANUP_SECONDS = 3


class VerificationError(ValueError):
    """An archive or invocation failed a release acceptance check."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_member_name(name: str) -> str:
    if not name or "\\" in name or name.startswith("/"):
        raise VerificationError(f"unsafe archive member path: {name!r}")
    path = PurePosixPath(name)
    if any(part in {"", ".", ".."} for part in name.split("/")):
        raise VerificationError(f"non-canonical archive member path: {name!r}")
    normalized = path.as_posix()
    if normalized != name.rstrip("/"):
        raise VerificationError(f"non-canonical archive member path: {name!r}")
    return normalized


def expected_members(root: str) -> dict[str, tuple[str, int]]:
    """Return the release.yml member set and exact modes."""

    regular = {
        f"{root}/spacedeck": ("file", 0o755),
        f"{root}/README.md": ("file", 0o644),
        f"{root}/CHANGELOG.md": ("file", 0o644),
        f"{root}/LICENSE-APACHE": ("file", 0o644),
        f"{root}/LICENSE-MIT": ("file", 0o644),
        f"{root}/LICENSE-CDLA-Permissive-2.0": ("file", 0o644),
        f"{root}/cockpit/cockpit.js": ("file", 0o644),
        f"{root}/cockpit/cockpit_bg.wasm": ("file", 0o644),
    }
    return {root: ("dir", 0o755), f"{root}/cockpit": ("dir", 0o755), **regular}


def _read_member(archive: tarfile.TarFile, member: tarfile.TarInfo) -> bytes:
    stream = archive.extractfile(member)
    if stream is None:
        raise VerificationError(f"cannot read regular archive member: {member.name}")
    with stream:
        return stream.read(MAX_MEMBER_BYTES + 1)


def _trusted_licenses() -> dict[str, str]:
    root = Path(__file__).resolve().parents[2]
    lock = (root / "Cargo.lock").read_text(encoding="utf-8")
    packages = re.findall(r"(?ms)^\[\[package\]\]\s*\n(.*?)(?=^\[\[package\]\]|\Z)", lock)
    dependency_sources = []
    for package in packages:
        if re.search(r'(?m)^name = "webpki-root-certs"$', package):
            version = re.search(r'(?m)^version = "([^"]+)"$', package)
            checksum = re.search(r'(?m)^checksum = "([^"]+)"$', package)
            if version and checksum:
                dependency_sources.append((version.group(1), checksum.group(1)))
    if dependency_sources != [(CDLA_LICENSE_VERSION, CDLA_CRATE_SHA256)]:
        raise VerificationError(
            "trusted CDLA license reference is pinned to webpki-root-certs "
            f"{CDLA_LICENSE_VERSION} ({CDLA_CRATE_SHA256}); Cargo.lock has {dependency_sources}"
        )
    return {
        "LICENSE-APACHE": sha256_file(root / "LICENSE-APACHE"),
        "LICENSE-MIT": sha256_file(root / "LICENSE-MIT"),
        "LICENSE-CDLA-Permissive-2.0": CDLA_LICENSE_SHA256,
    }


def _check_license(name: str, contents: bytes, trusted: dict[str, str]) -> str:
    digest = hashlib.sha256(contents).hexdigest()
    if digest != trusted[name]:
        raise VerificationError(f"license bytes differ from trusted reference: {name}")
    return digest


def _check_docs(
    readme: bytes, changelog: bytes, repository: str, revision: str, version: str
) -> None:
    expected_prefix = f"{repository}/blob/{revision}/"
    for name, data in (("README.md", readme), ("CHANGELOG.md", changelog)):
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise VerificationError(f"packaged document is not UTF-8: {name}") from exc
        try:
            rendered = package_docs._render_document(
                data,
                Path(__file__).resolve().parents[2],
                name,
                repository,
                revision,
            )
        except package_docs.PackageDocsError as exc:
            raise VerificationError(f"packaged document violates package-docs contract: {name}: {exc}") from exc
        if rendered != data:
            raise VerificationError(f"packaged document is not fully revision-linked: {name}")
        destinations = re.findall(r"\]\(([^)]+)\)", text)
        relative = [
            destination
            for destination in destinations
            if not re.match(r"(?:[A-Za-z][A-Za-z0-9+.-]*:|//|#|\?)", destination)
        ]
        if relative:
            raise VerificationError(f"packaged document retains relative links: {name}")
        linked = [destination for destination in destinations if "/blob/" in destination]
        if not linked or any(not destination.startswith(expected_prefix) for destination in linked):
            raise VerificationError(
                f"packaged document links do not match repository revision: {name}"
            )
    try:
        changelog_text = changelog.decode("utf-8")
    except UnicodeDecodeError as exc:  # already checked above; keep helper total.
        raise VerificationError("CHANGELOG.md is not UTF-8") from exc
    if not re.search(rf"(?m)^## \[{re.escape(version)}\](?:\s|$)", changelog_text):
        raise VerificationError(f"CHANGELOG.md has no section for version {version}")


def _check_elf(binary: bytes, target: str) -> dict[str, object]:
    machine_name, expected_machine = TARGETS[target]
    if len(binary) < 64 or binary[:4] != b"\x7fELF":
        raise VerificationError("spacedeck is not an ELF executable")
    elf_class, endian = binary[4], binary[5]
    if elf_class != 2 or endian != 1 or binary[6] != 1:
        raise VerificationError("spacedeck must be a little-endian 64-bit ELF")
    (
        _ident, elf_type, machine, version, entry, phoff, shoff, _flags,
        ehsize, phentsize, phnum, shentsize, shnum, _shstrndx,
    ) = struct.unpack_from("<16sHHIQQQIHHHHHH", binary)
    if machine != expected_machine:
        raise VerificationError(
            f"ELF architecture mismatch: expected {machine_name} ({expected_machine}), got {machine}"
        )
    if elf_type not in (2, 3):
        raise VerificationError(f"unsupported ELF executable type: {elf_type}")
    if version != 1 or ehsize != 64 or phentsize != 56 or phnum in (0, 0xFFFF):
        raise VerificationError("invalid or unsupported ELF64 header or program table")
    if entry == 0 or phoff < 64 or phoff + phentsize * phnum > len(binary):
        raise VerificationError("ELF64 program table or entry point is out of range")
    if shnum == 0xFFFF or (shnum and (shentsize != 64 or shoff < 64 or shoff + shentsize * shnum > len(binary))):
        raise VerificationError("ELF64 section table is out of range or unsupported")
    if shnum and _shstrndx not in (0, 0xFFFF) and _shstrndx >= shnum:
        raise VerificationError("ELF64 section-name index is out of range")
    if _shstrndx == 0xFFFF:
        raise VerificationError("ELF64 extended section-name indexing is unsupported")
    if not shnum and _shstrndx != 0:
        raise VerificationError("ELF64 has a section-name index without a section table")
    if not shnum and (shoff != 0 or shentsize not in (0, 64)):
        raise VerificationError("ELF64 extended section numbering is unsupported")

    program_headers = []
    known_program_types = {
        0, 1, 2, 3, 4, 5, 6, 7,
        0x6474E550, 0x6474E551, 0x6474E552, 0x6474E553,
    }
    has_load_segment = False
    entry_is_loadable = False
    for index in range(phnum):
        header = struct.unpack_from("<IIQQQQQQ", binary, phoff + index * phentsize)
        p_type, _p_flags, p_offset, p_vaddr, _paddr, p_filesz, p_memsz, _align = header
        if p_type not in known_program_types:
            raise VerificationError(f"unsupported ELF64 program-header type: {p_type:#x}")
        if p_offset + p_filesz > len(binary):
            raise VerificationError("ELF64 segment extends beyond the executable")
        if p_type == 1:
            has_load_segment = True
            if p_vaddr <= entry < p_vaddr + p_memsz:
                entry_is_loadable = True
            if p_filesz > p_memsz:
                raise VerificationError("ELF64 load segment has filesz greater than memsz")
        elif p_type == 3:
            raise VerificationError("musl release ELF must not request a dynamic interpreter")
        elif p_type == 2:
            if p_filesz % 16:
                raise VerificationError("ELF64 dynamic table has invalid entry size")
            terminated = False
            for offset in range(p_offset, p_offset + p_filesz, 16):
                tag, _value = struct.unpack_from("<qQ", binary, offset)
                if tag == 1:
                    raise VerificationError("musl release ELF must not require shared libraries")
                if tag == 0:
                    terminated = True
                    break
            if not terminated:
                raise VerificationError("ELF64 dynamic table has no terminator")
        program_headers.append(p_type)
    if not has_load_segment:
        raise VerificationError("ELF64 executable has no loadable segment")
    if not entry_is_loadable:
        raise VerificationError("ELF64 entry point is outside every loadable segment")

    if shnum:
        if struct.unpack_from("<I", binary, shoff + 4)[0] != 0:
            raise VerificationError("ELF64 section zero is not SHT_NULL")
        for index in range(shnum):
            sh_type = struct.unpack_from("<I", binary, shoff + index * shentsize + 4)[0]
            sh_offset, sh_size = struct.unpack_from("<QQ", binary, shoff + index * shentsize + 24)
            if sh_type != 8 and sh_offset + sh_size > len(binary):
                raise VerificationError("ELF64 section extends beyond the executable")
    return {
        "class": 64,
        "endianness": "little",
        "machine": machine_name,
        "type": elf_type,
        "program_headers": program_headers,
        "static_musl_contract": True,
    }


def _check_wasm(contents: bytes) -> dict[str, object]:
    if len(contents) < 8 or contents[:4] != b"\0asm" or contents[4:8] != b"\x01\0\0\0":
        raise VerificationError("cockpit wasm must have the WebAssembly v1 header")
    cursor = 8
    last_rank = -1
    seen = set()
    ranks = {1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 13: 6, 6: 7, 7: 8, 8: 9, 9: 10, 12: 11, 10: 12, 11: 13}
    sections = 0
    while cursor < len(contents):
        section_id = contents[cursor]
        cursor += 1
        if section_id > 13:
            raise VerificationError(f"invalid WebAssembly section id: {section_id}")
        size = 0
        shift = 0
        for _ in range(5):
            if cursor >= len(contents):
                raise VerificationError("truncated WebAssembly section length")
            byte = contents[cursor]
            cursor += 1
            size |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                break
        else:
            raise VerificationError("oversized WebAssembly section length")
        if size > 0xFFFFFFFF or size == 0:
            raise VerificationError("invalid WebAssembly section size")
        end = cursor + size
        if end > len(contents):
            raise VerificationError("WebAssembly section extends beyond the file")
        if section_id:
            rank = ranks[section_id]
            if section_id in seen or rank <= last_rank:
                raise VerificationError("duplicate or out-of-order WebAssembly section")
            seen.add(section_id)
            last_rank = rank
        cursor = end
        sections += 1
        if sections > 1024:
            raise VerificationError("WebAssembly module has too many sections")
    if sections == 0:
        raise VerificationError("WebAssembly module contains no sections")
    return {"version": 1, "sections": sections, "bytes": len(contents)}


def _check_javascript(contents: bytes) -> dict[str, object]:
    try:
        source = contents.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise VerificationError("cockpit.js is not valid UTF-8") from exc
    if not source or not re.search(
        r"new\s+URL\s*\(\s*['\"](?:\./)?cockpit_bg\.wasm['\"]", source
    ):
        raise VerificationError("cockpit.js does not reference cockpit_bg.wasm")
    if not re.search(r"(?:async\s+)?function\s+__wbg_init\b", source):
        raise VerificationError("cockpit.js has no wasm-bindgen initializer")
    if "SPACEDECK_VERIFY_NODE" in os.environ:
        node = os.environ["SPACEDECK_VERIFY_NODE"]
        try:
            executable = Path(node)
            valid_node = (
                executable.is_absolute()
                and executable.is_file()
                and os.access(executable, os.X_OK)
            )
        except (OSError, ValueError):
            valid_node = False
        if not valid_node:
            raise VerificationError(
                "SPACEDECK_VERIFY_NODE must name an absolute executable regular file"
            )
    else:
        node = shutil.which("node", path=SYSTEM_PATH)
        if node is None:
            raise VerificationError("required JavaScript syntax checker `node` is missing from system PATH")
    with tempfile.TemporaryDirectory(prefix="sdjs.", dir="/tmp") as temp:
        root = Path(temp)
        result = _node_check(node, contents, root)
    return {"utf8": True, "wasm_reference": True, "initializer": True,
            "syntax_check": "node --check (module; not executed)", "exit": result}


def _node_check(node: str, source: bytes, root: Path) -> int:
    import selectors

    env = {
        "PATH": SYSTEM_PATH,
        "HOME": str(root / "home"),
        "TMPDIR": str(root / "tmp"),
        "LANG": "C",
        "LC_ALL": "C",
    }
    Path(env["HOME"]).mkdir(mode=0o700)
    Path(env["TMPDIR"]).mkdir(mode=0o700)
    process = subprocess.Popen(
        [node, "--check", "--input-type=module"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        close_fds=True,
        start_new_session=True,
    )
    assert process.stdout is not None and process.stderr is not None
    assert process.stdin is not None
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ, "stdout")
    selector.register(process.stderr, selectors.EVENT_READ, "stderr")
    selector.register(process.stdin, selectors.EVENT_WRITE, "stdin")
    os.set_blocking(process.stdin.fileno(), False)
    output = {"stdout": bytearray(), "stderr": bytearray()}
    source_offset = 0
    deadline = time.monotonic() + SMOKE_TIMEOUT_SECONDS
    try:
        while selector.get_map() or process.poll() is None:
            if time.monotonic() >= deadline:
                raise VerificationError("node --check timed out")
            for key, _ in selector.select(min(0.1, max(0, deadline - time.monotonic()))):
                if key.data == "stdin":
                    try:
                        source_offset += os.write(
                            process.stdin.fileno(), source[source_offset : source_offset + 65536]
                        )
                    except (BrokenPipeError, OSError):
                        selector.unregister(process.stdin)
                        process.stdin.close()
                        continue
                    if source_offset == len(source):
                        selector.unregister(process.stdin)
                        process.stdin.close()
                    continue
                chunk = os.read(key.fileobj.fileno(), min(4096, MAX_SMOKE_OUTPUT + 1))
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                destination = output[key.data]
                if len(destination) + len(chunk) > MAX_SMOKE_OUTPUT:
                    raise VerificationError("node --check output exceeded the size limit")
                destination.extend(chunk)
        return_code = process.wait(timeout=1)
    finally:
        selector.close()
        leaked_children = _cleanup_process_group(process)
        if not process.stdin.closed:
            process.stdin.close()
        process.stdout.close()
        process.stderr.close()
    if leaked_children:
        raise VerificationError("node --check spawned child processes; process group was cleaned")
    if return_code != 0:
        detail = output["stderr"].decode("utf-8", errors="replace")[:2000]
        raise VerificationError(f"node --check rejected cockpit.js: {detail}")
    return return_code


def _verify_checksum(archive_path: Path, checksum_path: Path) -> tuple[str, str]:
    archive_digest = sha256_file(archive_path)
    try:
        if not stat.S_ISREG(checksum_path.lstat().st_mode):
            raise VerificationError("checksum path must be a regular file")
        payload = checksum_path.read_text(encoding="ascii")
    except VerificationError:
        raise
    except (OSError, UnicodeError) as exc:
        raise VerificationError(f"cannot read checksum file: {checksum_path}") from exc
    match = re.fullmatch(r"([0-9a-fA-F]{64})  ([^\r\n]+)\n?", payload)
    if match is None or match.group(2) != archive_path.name:
        raise VerificationError("checksum must be one sha256sum line for the exact archive")
    if match.group(1).lower() != archive_digest:
        raise VerificationError("archive SHA-256 does not match checksum file")
    return archive_digest, sha256_file(checksum_path)


def inspect_archive(
    archive_path: Path, checksum_path: Path, target: str, repository: str, revision: str, version: str
) -> tuple[dict[str, object], dict[str, bytes]]:
    if target not in TARGETS:
        raise VerificationError(f"unsupported target: {target}")
    if not VERSION_RE.fullmatch(version):
        raise VerificationError("version is not a valid release version")
    if not REVISION_RE.fullmatch(revision):
        raise VerificationError("revision must be exactly 40 hexadecimal characters")
    try:
        repository = package_docs.validate_repository(repository)
        revision = package_docs.validate_revision(revision)
    except package_docs.PackageDocsError as exc:
        raise VerificationError(str(exc)) from exc
    revision = revision.lower()
    root = f"spacedeck-{version}-{target}"
    if archive_path.name != f"{root}.tar.gz":
        raise VerificationError(f"archive name must be {root}.tar.gz")
    try:
        archive_stat = archive_path.lstat()
        archive_size = archive_stat.st_size
    except OSError as exc:
        raise VerificationError(f"cannot inspect archive: {archive_path}") from exc
    if not stat.S_ISREG(archive_stat.st_mode) or archive_size <= 0 or archive_size > MAX_ARCHIVE_BYTES:
        raise VerificationError("archive is empty, missing, or exceeds size limit")
    archive_digest, checksum_digest = _verify_checksum(archive_path, checksum_path)

    expected = expected_members(root)
    observed: dict[str, tarfile.TarInfo] = {}
    contents: dict[str, bytes] = {}
    total_size = 0
    try:
        with tarfile.open(archive_path, mode="r|gz") as archive:
            for member in archive:
                if len(observed) >= MAX_MEMBERS:
                    raise VerificationError("archive has too many members")
                name = _canonical_member_name(member.name)
                if name in observed:
                    raise VerificationError(f"duplicate archive member: {name}")
                if member.islnk() or member.issym() or not (member.isdir() or member.isreg()):
                    raise VerificationError(f"unsupported archive member type: {name}")
                if member.pax_headers or member.sparse is not None:
                    raise VerificationError(f"extended or sparse archive member refused: {name}")
                if name not in expected:
                    raise VerificationError(f"unexpected archive member: {name}")
                kind, mode = expected[name]
                if (kind == "dir") != member.isdir():
                    raise VerificationError(f"wrong archive member type: {name}")
                if stat.S_IMODE(member.mode) != mode:
                    raise VerificationError(
                        f"wrong mode for {name}: expected {mode:04o}, got {stat.S_IMODE(member.mode):04o}"
                    )
                if member.isdir() and member.size != 0:
                    raise VerificationError(f"directory has data: {name}")
                if member.isreg():
                    if member.size <= 0 or member.size > MAX_MEMBER_BYTES:
                        raise VerificationError(f"empty or oversized archive member: {name}")
                    total_size += member.size
                    if total_size > MAX_TOTAL_BYTES:
                        raise VerificationError("archive uncompressed contents exceed size limit")
                    contents[name] = _read_member(archive, member)
                    if len(contents[name]) != member.size:
                        raise VerificationError(f"truncated or oversized member: {name}")
                observed[name] = member
    except (OSError, tarfile.TarError, EOFError) as exc:
        raise VerificationError(f"cannot inspect gzip tar archive: {exc}") from exc
    missing = sorted(set(expected) - set(observed))
    if missing:
        raise VerificationError(f"archive is missing required members: {', '.join(missing)}")

    binary_path = f"{root}/spacedeck"
    elf = _check_elf(contents[binary_path], target)
    trusted_licenses = _trusted_licenses()
    license_hashes = {}
    for name in ("LICENSE-APACHE", "LICENSE-MIT", "LICENSE-CDLA-Permissive-2.0"):
        license_hashes[name] = _check_license(name, contents[f"{root}/{name}"], trusted_licenses)
    wasm = _check_wasm(contents[f"{root}/cockpit/cockpit_bg.wasm"])
    javascript = _check_javascript(contents[f"{root}/cockpit/cockpit.js"])
    _check_docs(
        contents[f"{root}/README.md"],
        contents[f"{root}/CHANGELOG.md"],
        repository,
        revision,
        version,
    )
    source_identity = f"{repository}\n{revision}".encode("utf-8")
    evidence: dict[str, object] = {
        "schema": "spacedeck.release-archive-verification.v1",
        "target": target,
        "version": version,
        "repository": repository,
        "revision": revision.lower(),
        "source_identity_label_sha256": hashlib.sha256(source_identity).hexdigest(),
        "source_binding": "external workflow invocation; identity label only",
        "archive": {"name": archive_path.name, "sha256": archive_digest, "bytes": archive_size},
        "checksum_file_sha256": checksum_digest,
        "binary": {"path": f"{root}/spacedeck", "sha256": hashlib.sha256(contents[binary_path]).hexdigest(), "elf": elf},
        "license_sha256": license_hashes,
        "trusted_license_reference_sha256": trusted_licenses,
        "trusted_license_reference_source": {
            "LICENSE-APACHE": "source tree LICENSE-APACHE",
            "LICENSE-MIT": "source tree LICENSE-MIT",
            "LICENSE-CDLA-Permissive-2.0": (
                f"webpki-root-certs {CDLA_LICENSE_VERSION} Cargo.lock checksum "
                f"{CDLA_CRATE_SHA256}; installed crate LICENSE digest"
            ),
        },
        "cockpit": {
            "wasm_sha256": hashlib.sha256(contents[f"{root}/cockpit/cockpit_bg.wasm"]).hexdigest(),
            "wasm": wasm,
            "javascript_sha256": hashlib.sha256(contents[f"{root}/cockpit/cockpit.js"]).hexdigest(),
            "javascript": javascript,
        },
        "members": sorted(observed),
        "smoke": None,
        "harness_sha256": sha256_file(Path(__file__).resolve()),
        "package_docs_helper_sha256": sha256_file(Path(__file__).with_name("package-docs.py")),
    }
    return evidence, contents


def _run_smoke(
    binary: Path, arguments: list[str], version: str, timeout: int, max_output: int
) -> dict[str, object]:
    import selectors

    with tempfile.TemporaryDirectory(prefix="spacedeck-release-smoke-") as state:
        state_root = Path(state)
        with tempfile.TemporaryDirectory(prefix="sdt.", dir="/tmp") as short_tmp:
            private = {
                "HOME": state_root / "home",
                "XDG_CONFIG_HOME": state_root / "config",
                "XDG_CACHE_HOME": state_root / "cache",
                "XDG_DATA_HOME": state_root / "data",
                "XDG_STATE_HOME": state_root / "state",
                "XDG_RUNTIME_DIR": state_root / "runtime",
                "XDG_CONFIG_DIRS": state_root / "config-dirs",
                "XDG_DATA_DIRS": state_root / "data-dirs",
            }
            for directory in private.values():
                directory.mkdir(parents=True, exist_ok=True)
            private["XDG_RUNTIME_DIR"].chmod(0o700)
            sentinel_dir = private["XDG_STATE_HOME"] / "spacedeck"
            sentinel_dir.mkdir(parents=True, exist_ok=True)
            sentinel_paths = {
                name: sentinel_dir / name
                for name in ("audit.jsonl", "usage.tsv", "ledger.jsonl")
            }
            sentinel_value = b"release-smoke-sentinel\n"
            for path in sentinel_paths.values():
                path.write_bytes(sentinel_value)
            before_sentinels = {name: path.read_bytes() for name, path in sentinel_paths.items()}
            env = {
                "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                **{name: str(path) for name, path in private.items()},
                "TMPDIR": short_tmp,
                "TMP": short_tmp,
                "TEMP": short_tmp,
                "LANG": "C",
                "LC_ALL": "C",
                "NO_COLOR": "1",
            }
            records = []
            try:
                for option in arguments:
                    try:
                        process = subprocess.Popen(
                            [str(binary), option],
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            env=env,
                            close_fds=True,
                            start_new_session=True,
                        )
                    except OSError as exc:
                        raise VerificationError(f"cannot start binary for {option}: {exc}") from exc
                    assert process.stdout is not None and process.stderr is not None
                    selector = selectors.DefaultSelector()
                    selector.register(process.stdout, selectors.EVENT_READ, "stdout")
                    selector.register(process.stderr, selectors.EVENT_READ, "stderr")
                    captured = {"stdout": bytearray(), "stderr": bytearray()}
                    deadline = time.monotonic() + timeout
                    leaked_children = False
                    try:
                        while selector.get_map() or process.poll() is None:
                            if time.monotonic() >= deadline:
                                raise VerificationError(f"binary {option} timed out after {timeout}s")
                            for key, _ in selector.select(min(0.1, max(0, deadline - time.monotonic()))):
                                chunk = os.read(key.fileobj.fileno(), min(8192, max_output + 1))
                                if not chunk:
                                    selector.unregister(key.fileobj)
                                    continue
                                dest = captured[key.data]
                                if len(dest) + len(chunk) > max_output:
                                    raise VerificationError(
                                        f"binary {option} output exceeded {max_output} bytes"
                                    )
                                dest.extend(chunk)
                        return_code = process.wait(timeout=1)
                    finally:
                        selector.close()
                        leaked_children = _cleanup_process_group(process)
                        process.stdout.close()
                        process.stderr.close()
                    if leaked_children:
                        raise VerificationError(
                            f"binary {option} spawned child processes; process group was cleaned"
                        )
                    stdout = captured["stdout"].decode("utf-8", errors="replace")
                    stderr = captured["stderr"].decode("utf-8", errors="replace")
                    if return_code != 0:
                        raise VerificationError(f"binary {option} exited {return_code}: {stderr[:1000]}")
                    if option == "--version" and not re.search(
                        rf"(?<![\w.+-]){re.escape(version)}(?![\w.+-])", stdout
                    ):
                        raise VerificationError(f"binary --version did not report {version}")
                    if option == "--help" and "Usage:" not in stdout and "Usage:" not in stderr:
                        raise VerificationError("binary --help output has no Usage: line")
                    records.append(
                        {
                            "argv": [binary.name, option],
                            "exit": return_code,
                            "stdout_sha256": hashlib.sha256(captured["stdout"]).hexdigest(),
                            "stderr_sha256": hashlib.sha256(captured["stderr"]).hexdigest(),
                            "stdout_bytes": len(captured["stdout"]),
                            "stderr_bytes": len(captured["stderr"]),
                        }
                    )
            finally:
                after_sentinels = {
                    name: path.read_bytes() for name, path in sentinel_paths.items()
                }
                if after_sentinels != before_sentinels:
                    raise VerificationError("private audit/usage/ledger sentinel changed")
            return {
                "private_state": True,
                "host_architecture": platform.machine().lower(),
                "xdg_roots_private": True,
                "short_tmp": True,
                "state_sentinels_unchanged": True,
                "process_groups_clean": True,
                "checks": records,
            }


def _process_group_exists(group_id: int) -> bool:
    try:
        os.killpg(group_id, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _cleanup_process_group(process: subprocess.Popen[bytes]) -> bool:
    """Kill and reap a smoke process group; return whether it leaked children."""

    was_running = process.poll() is None
    group_id = process.pid
    group_exists = _process_group_exists(group_id)
    leaked_children = group_exists and not was_running
    if group_exists:
        try:
            os.killpg(group_id, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        process.wait(timeout=MAX_SMOKE_CLEANUP_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
    deadline = time.monotonic() + MAX_SMOKE_CLEANUP_SECONDS
    while _process_group_exists(group_id) and time.monotonic() < deadline:
        time.sleep(0.02)
    if _process_group_exists(group_id):
        raise VerificationError(f"could not clean smoke process group {group_id}")
    return leaked_children


def run_native_smoke(
    target: str, contents: dict[str, bytes], version: str
) -> dict[str, object]:
    expected_arch, _ = TARGETS[target]
    if platform.machine().lower() != expected_arch:
        raise VerificationError(
            f"--run-native requires {expected_arch} host; current host is {platform.machine()}"
        )
    with tempfile.TemporaryDirectory(prefix="spacedeck-release-binary-") as unpacked:
        binary = Path(unpacked) / "spacedeck"
        binary.write_bytes(contents[f"spacedeck-{version}-{target}/spacedeck"])
        binary.chmod(0o755)
        return _run_smoke(
            binary, ["--version", "--help"], version, SMOKE_TIMEOUT_SECONDS, MAX_SMOKE_OUTPUT
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--checksum", required=True, type=Path)
    parser.add_argument("--target", required=True, choices=sorted(TARGETS))
    parser.add_argument("--repository", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--run-native", action="store_true", help="run private --version and --help smoke checks")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        evidence, contents = inspect_archive(
            args.archive, args.checksum, args.target, args.repository, args.revision, args.version
        )
        if args.run_native:
            evidence["smoke"] = run_native_smoke(
                args.target, contents, args.version
            )
        args.evidence.parent.mkdir(parents=True, exist_ok=True)
        with args.evidence.open("x", encoding="utf-8") as output:
            json.dump(evidence, output, indent=2, sort_keys=True)
            output.write("\n")
    except (VerificationError, OSError) as exc:
        print(f"verify-release: {exc}", file=sys.stderr)
        return 2
    print(f"verified {args.archive.name}: {evidence['archive']['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
