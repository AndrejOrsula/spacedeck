#!/usr/bin/env python3
"""Collect notices for the locked dependencies shipped in release artifacts.

An offline ``cargo metadata`` call supplies package details. For each release
target and root crate, ``cargo tree --edges normal`` selects shipped
dependencies. Workspace crates are skipped; other path dependencies fail
because they lack registry identity.

When a package has no notice file, ``notice-sources/manifest.json`` pins the
upstream text by package version and SHA-256. Output records package identity,
Cargo.lock checksum, notice path, and fallback source without machine-specific
paths or timestamps.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath
from typing import Any, NamedTuple


TARGET_ROOTS = {
    "x86_64-unknown-linux-musl": "spacedeck_cli",
    "aarch64-unknown-linux-musl": "spacedeck_cli",
    "x86_64-apple-darwin": "spacedeck_cli",
    "aarch64-apple-darwin": "spacedeck_cli",
    "wasm32-unknown-unknown": "spacedeck_cockpit",
}
NOTICE_PREFIXES = ("license", "licence", "unlicense", "copying", "notice", "copyright")
EXCLUDED_NOTICE_PARTS = {".git", "target", "tests", "test", "examples", "benches", "templates"}
CODE_FILE_SUFFIXES = {".c", ".cc", ".cpp", ".h", ".hpp", ".js", ".json", ".py", ".rs", ".sh", ".toml"}
LOCK_PACKAGE_RE = re.compile(r"(?ms)^\[\[package\]\]\s*\n(.*?)(?=^\[\[package\]\]|\Z)")
LOCK_FIELD_RE = re.compile(r'(?m)^([a-z_]+) = "((?:[^"\\]|\\.)*)"$')
FALLBACK_MANIFEST = Path(__file__).resolve().parent / "notice-sources" / "manifest.json"
HEADER = (
    "THIRD-PARTY NOTICES\n"
    "\n"
    "Generated from locked normal dependencies of spacedeck_cli on x86_64-unknown-linux-musl,\n"
    "aarch64-unknown-linux-musl, x86_64-apple-darwin and aarch64-apple-darwin, and\n"
    "spacedeck_cockpit on wasm32-unknown-unknown.\n"
)


class PackageNoticesError(ValueError):
    """Locked dependencies do not have a complete, deterministic notice set."""


class Catalog(NamedTuple):
    """Offline package metadata indexed for ``cargo tree`` rows."""

    by_identity: dict[tuple[str, str], list[dict[str, Any]]]
    workspace_ids: frozenset[str]


def _inside(root: Path, path: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _notice_basename(name: str) -> bool:
    lowered = name.casefold()
    return lowered.startswith(NOTICE_PREFIXES) and Path(lowered).suffix not in CODE_FILE_SUFFIXES


def _order(identity: tuple[str, str, str]) -> tuple[str, str, str, str]:
    name, version, source = identity
    return name.casefold(), name, version, source


def _safe_file(root: Path, relative: str, *, context: str) -> tuple[str, bytes]:
    """Read a regular UTF-8 file below an already-resolved ``root``."""
    candidate = PurePosixPath(relative)
    if candidate.is_absolute() or not candidate.parts or ".." in candidate.parts:
        raise PackageNoticesError(f"{context}: unsafe notice path {relative!r}")
    path = root.joinpath(*candidate.parts)
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise PackageNoticesError(f"{context}: cannot read notice {relative}: {error}") from error
    if not _inside(root, resolved) or path.is_symlink() or not resolved.is_file():
        raise PackageNoticesError(f"{context}: notice is not a regular in-package file: {relative}")
    try:
        contents = resolved.read_bytes()
        contents.decode("utf-8")
    except (OSError, UnicodeError) as error:
        raise PackageNoticesError(f"{context}: notice is not readable UTF-8: {relative}") from error
    return candidate.as_posix(), contents


def _lock_checksums(lock_path: Path) -> dict[tuple[str, str, str], str]:
    raw = lock_path.read_bytes()
    try:
        lock_text = raw.decode("utf-8")
    except UnicodeError as error:
        raise PackageNoticesError("Cargo.lock is not UTF-8") from error
    checksums: dict[tuple[str, str, str], str] = {}
    for block in LOCK_PACKAGE_RE.findall(lock_text):
        fields = dict(LOCK_FIELD_RE.findall(block))
        if "checksum" in fields:
            source = fields.get("source", "")
            checksums[(fields.get("name", ""), fields.get("version", ""), source)] = fields[
                "checksum"
            ]
    return checksums


def _fallbacks(manifest_path: Path) -> dict[tuple[str, str], list[dict[str, str]]]:
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PackageNoticesError(f"cannot read pinned notice manifest {manifest_path.name}: {error}") from error
    if manifest.get("schema_version") != 1 or not isinstance(manifest.get("packages"), list):
        raise PackageNoticesError("pinned notice manifest has an unsupported schema")
    entries: dict[tuple[str, str], list[dict[str, str]]] = {}
    for entry in manifest["packages"]:
        if not isinstance(entry, dict):
            raise PackageNoticesError("pinned notice manifest entry is not an object")
        try:
            key = (entry["name"], entry["version"])
            notices = entry["notices"]
        except KeyError as error:
            raise PackageNoticesError(f"pinned notice manifest entry misses {error.args[0]}") from error
        if not isinstance(notices, list) or not notices:
            raise PackageNoticesError(f"pinned notice entry has no files: {key[0]} {key[1]}")
        if key in entries:
            raise PackageNoticesError(f"duplicate pinned notice entry: {key[0]} {key[1]}")
        entries_for_package: list[dict[str, str]] = []
        for notice in notices:
            if not isinstance(notice, dict):
                raise PackageNoticesError(f"pinned notice is not an object: {key[0]} {key[1]}")
            for field in ("file", "sha256", "source_url", "source_revision", "source_path"):
                if not isinstance(notice.get(field), str) or not notice[field]:
                    raise PackageNoticesError(f"pinned notice {key[0]} {key[1]} misses {field}")
            if re.fullmatch(r"[0-9a-f]{64}", notice["sha256"]) is None:
                raise PackageNoticesError(f"invalid pinned notice digest: {key[0]} {key[1]}")
            entries_for_package.append(notice)
        entries[key] = entries_for_package
    return entries


def _cargo(root: Path, subcommand: str, args: list[str], description: str) -> str:
    """Run an offline, locked Cargo command and return its stdout."""
    command = ["cargo", subcommand, "--locked", "--offline", *args]
    try:
        result = subprocess.run(
            command, cwd=root, check=False, capture_output=True, encoding="utf-8"
        )
    except (OSError, UnicodeError) as error:
        raise PackageNoticesError(f"cannot run {description}: {error}") from error
    if result.returncode != 0:
        detail = result.stderr.strip() or f"exit status {result.returncode}"
        raise PackageNoticesError(f"{description} failed: {detail}")
    return result.stdout


def _metadata(root: Path) -> Catalog:
    """Read one offline package catalog; target selection is left to ``cargo tree``."""
    output = _cargo(root, "metadata", ["--format-version", "1"], "cargo metadata")
    try:
        return _catalog(json.loads(output))
    except json.JSONDecodeError as error:
        raise PackageNoticesError("cargo metadata returned invalid JSON") from error


def _catalog(metadata: dict[str, Any]) -> Catalog:
    by_identity: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for package in metadata["packages"]:
        by_identity.setdefault((package["name"], package["version"]), []).append(package)
    return Catalog(by_identity, frozenset(metadata["workspace_members"]))


def _tree(root: Path, root_name: str, target: str) -> str:
    return _cargo(
        root,
        "tree",
        [
            "-p",
            root_name,
            "--target",
            target,
            "--edges",
            "normal",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ],
        f"cargo tree for {root_name} on {target}",
    )


def _selected_packages(
    catalog: Catalog, tree_output: str, root_name: str, target: str
) -> dict[str, dict[str, Any]]:
    """Return non-workspace packages listed by ``cargo tree``, keyed by package id."""
    by_identity = catalog.by_identity
    selected: dict[str, dict[str, Any]] = {}
    workspace_roots = [
        package["id"]
        for (name, _version), packages in by_identity.items()
        if name == root_name
        for package in packages
        if package["id"] in catalog.workspace_ids
    ]
    if len(workspace_roots) != 1:
        raise PackageNoticesError(
            f"{target}: expected one workspace root {root_name}, found {len(workspace_roots)}"
        )
    root_id = workspace_roots[0]
    root_seen = False
    for line in tree_output.splitlines():
        # `{p}` starts with name and version; Cargo may append `(proc-macro)`,
        # `(*)`, or a path annotation. These display suffixes do not alter the
        # package identity and are deliberately ignored.
        fields = line.split()
        if len(fields) < 2 or not fields[1].startswith("v"):
            raise PackageNoticesError(f"{target}: unexpected cargo tree package row: {line!r}")
        name, version = fields[0], fields[1][1:]
        candidates = by_identity.get((name, version), [])
        if not candidates:
            raise PackageNoticesError(
                f"{target}: cargo tree package is absent from metadata: {name} {version}"
            )
        if len(candidates) != 1:
            sources = sorted(package["source"] or "workspace/path" for package in candidates)
            raise PackageNoticesError(
                f"{target}: ambiguous Cargo source identity for {name} {version}: {sources}"
            )
        package = candidates[0]
        if package["id"] in catalog.workspace_ids:
            root_seen = root_seen or package["id"] == root_id
        elif package.get("source"):
            selected[package["id"]] = package
        else:
            raise PackageNoticesError(
                f"{target}: non-workspace path dependency has no registry notice identity: "
                f"{name} {version}"
            )
    if not root_seen:
        raise PackageNoticesError(f"{target}: cargo tree output omitted root {root_name}")
    return selected


def _package_notices(
    package: dict[str, Any],
    fallbacks: dict[tuple[str, str], list[dict[str, str]]],
    fallback_root: Path,
) -> dict[str, Any]:
    name, version = package["name"], package["version"]
    identity = f"{name} {version}"
    manifest = Path(package["manifest_path"])
    package_root = manifest.parent.resolve()
    notices: dict[str, bytes] = {}

    license_file = package.get("license_file")
    if license_file:
        relative, contents = _safe_file(package_root, license_file, context=identity)
        notices[relative] = contents
    try:
        # Output order comes from sorting ``notices`` below, so walk order is irrelevant.
        for path in package_root.rglob("*"):
            relative_path = path.relative_to(package_root)
            # Name checks come first so only plausible notices are stat'ed.
            if _notice_basename(path.name) and not any(
                part.casefold() in EXCLUDED_NOTICE_PARTS for part in relative_path.parts[:-1]
            ):
                if path.is_symlink() or not path.is_file():
                    continue
                relative, contents = _safe_file(
                    package_root, relative_path.as_posix(), context=identity
                )
                notices[relative] = contents
    except OSError as error:
        raise PackageNoticesError(f"{identity}: cannot list package source: {error}") from error

    fallback_files = fallbacks.get((name, version))
    fallback_sources: dict[str, dict[str, str]] = {}
    if notices and fallback_files:
        raise PackageNoticesError(
            f"{identity}: pinned fallback is stale; package now supplies notice file(s)"
        )
    if not notices:
        if fallback_files is None:
            license_expression = package.get("license") or "missing SPDX license expression"
            raise PackageNoticesError(
                f"{identity}: no package notice file (Cargo license: {license_expression}); "
                "add an exact upstream notice entry"
            )
        for fallback in fallback_files:
            relative, contents = _safe_file(fallback_root, fallback["file"], context=identity)
            actual = hashlib.sha256(contents).hexdigest()
            if actual != fallback["sha256"]:
                raise PackageNoticesError(
                    f"{identity}: pinned upstream notice digest mismatch for {relative}: "
                    f"expected {fallback['sha256']}, got {actual}"
                )
            notices[relative] = contents
            fallback_sources[relative] = {
                key: fallback[key] for key in ("source_url", "source_revision", "source_path")
            }

    return {
        "name": name,
        "version": version,
        "license": package.get("license") or "unspecified",
        "source": package.get("source", ""),
        "files": [
            {"path": path, "contents": content, "fallback": fallback_sources.get(path)}
            for path, content in sorted(notices.items())
        ],
    }


def _render(packages: list[dict[str, Any]], checksums: dict[tuple[str, str, str], str]) -> bytes:
    """Render packages, which the caller has already put in output order."""
    rendered = bytearray(HEADER.encode("utf-8"))
    for package in packages:
        key = (package["name"], package["version"], package["source"])
        checksum = checksums.get(key)
        if checksum is None:
            raise PackageNoticesError(
                f"{package['name']} {package['version']}: no Cargo.lock checksum for {package['source']}"
            )
        lines = [
            "=" * 78,
            f"{package['name']} {package['version']}",
            f"SPDX-License-Expression: {package['license']}",
            f"Cargo.lock package checksum: {checksum}",
            f"Cargo source: {package['source']}",
            "",
        ]
        rendered.extend("\n".join(lines).encode("utf-8"))
        for notice in package["files"]:
            rendered.extend(f"--- {notice['path']} ---\n\n".encode("utf-8"))
            if notice["fallback"]:
                source = notice["fallback"]
                rendered.extend(
                    (
                        f"Canonical upstream source: {source['source_url']}\n"
                        f"Upstream revision: {source['source_revision']}\n"
                        f"Upstream path: {source['source_path']}\n"
                    ).encode("utf-8")
                )
            rendered.extend(notice["contents"])
            if not notice["contents"].endswith(b"\n"):
                rendered.extend(b"\n")
            rendered.extend(b"\n")
    return bytes(rendered)


def generate(root: Path, output: Path, *, fallback_manifest: Path = FALLBACK_MANIFEST) -> str:
    root = root.resolve()
    lock_checksums = _lock_checksums(root / "Cargo.lock")
    fallbacks = _fallbacks(fallback_manifest)
    catalog = _metadata(root)
    selected_packages: dict[tuple[str, str, str], dict[str, Any]] = {}
    for target, root_name in TARGET_ROOTS.items():
        tree_output = _tree(root, root_name, target)
        for package in _selected_packages(catalog, tree_output, root_name, target).values():
            selected_packages[(package["name"], package["version"], package["source"])] = package

    used = {(name, version) for name, version, _source in selected_packages}
    for name, version in fallbacks:
        if (name, version) not in used:
            raise PackageNoticesError(f"pinned upstream notice is unused: {name} {version}")

    fallback_root = fallback_manifest.parent.resolve()
    packages = [
        _package_notices(selected_packages[identity], fallbacks, fallback_root)
        for identity in sorted(selected_packages, key=_order)
    ]
    contents = _render(packages, lock_checksums)
    if not output.parent.is_dir():
        raise PackageNoticesError(f"output directory does not exist: {output.parent}")
    try:
        with output.open("xb") as destination:
            destination.write(contents)
    except FileExistsError as error:
        raise PackageNoticesError(f"output path already exists: {output}") from error
    except OSError as error:
        raise PackageNoticesError(f"cannot create output {output}: {error}") from error
    return hashlib.sha256(contents).hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="destination notice text file")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args(argv)
    try:
        digest = generate(args.root, args.output)
    except PackageNoticesError as error:
        print(f"package-notices: {error}", file=sys.stderr)
        return 2
    print(f"package-notices: wrote {args.output.name} (sha256 {digest})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
