#!/usr/bin/env python3
"""Require each release archive to have and match its own checksum file."""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import re
import sys


ARCHIVE_PATTERN = "spacedeck-*.tar.gz"
CHECKSUM_PATTERN = "spacedeck-*.tar.gz.sha256"
CHECKSUM_LINE = re.compile(r"([0-9a-f]{64})  (spacedeck-[A-Za-z0-9._-]+\.tar\.gz)\n?\Z")
RELEASE_TARGETS = (
    "x86_64-unknown-linux-musl",
    "aarch64-unknown-linux-musl",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
)


class ArtifactError(ValueError):
    """Release archives and their checksum files do not form valid pairs."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as archive:
        for chunk in iter(lambda: archive.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_artifacts(
    directory: Path, expected_count: int = len(RELEASE_TARGETS), expected_version: str | None = None
) -> int:
    """Validate the expected archive/checksum pairs and return the pair count."""
    if expected_count < 1:
        raise ArtifactError("expected archive count must be positive")
    if not directory.is_dir():
        raise ArtifactError(f"artifact directory does not exist: {directory}")

    archives = sorted(directory.glob(ARCHIVE_PATTERN))
    checksums = sorted(directory.glob(CHECKSUM_PATTERN))
    if len(archives) != expected_count:
        raise ArtifactError(
            f"expected exactly {expected_count} release archives, found {len(archives)}"
        )
    if len(checksums) != expected_count:
        raise ArtifactError(
            f"expected exactly {expected_count} release checksums, found {len(checksums)}"
        )

    archive_names = {path.name for path in archives}
    if expected_version is not None:
        expected_names = {
            f"spacedeck-{expected_version}-{target}.tar.gz" for target in RELEASE_TARGETS
        }
        if archive_names != expected_names:
            raise ArtifactError(
                f"unexpected release archive set for {expected_version}: "
                f"expected {', '.join(sorted(expected_names))}, "
                f"found {', '.join(sorted(archive_names))}"
            )

    for path in archives + checksums:
        if path.is_symlink() or not path.is_file():
            raise ArtifactError(f"release artifact is not a regular file: {path.name}")

    checksum_names = {path.name for path in checksums}
    expected_checksum_names = {f"{name}.sha256" for name in archive_names}
    missing = sorted(expected_checksum_names - checksum_names)
    orphaned = sorted(checksum_names - expected_checksum_names)
    if missing or orphaned:
        details = []
        if missing:
            details.append(f"missing checksum(s): {', '.join(missing)}")
        if orphaned:
            details.append(f"unpaired checksum(s): {', '.join(orphaned)}")
        raise ArtifactError("; ".join(details))

    for archive in archives:
        checksum = directory / f"{archive.name}.sha256"
        try:
            contents = checksum.read_text(encoding="ascii")
        except (OSError, UnicodeError) as error:
            raise ArtifactError(f"cannot read checksum {checksum.name}: {error}") from error
        match = CHECKSUM_LINE.fullmatch(contents)
        if match is None or match.group(2) != archive.name:
            raise ArtifactError(
                f"{checksum.name} must contain one SHA-256 line naming {archive.name}"
            )
        actual = _sha256(archive)
        if match.group(1) != actual:
            raise ArtifactError(f"checksum does not match {archive.name}")

    return len(archives)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="directory containing release artifacts")
    parser.add_argument("--expected-count", type=int, default=len(RELEASE_TARGETS))
    parser.add_argument("--version", help="require every release target for this version")
    args = parser.parse_args(argv)
    try:
        count = check_artifacts(args.directory, args.expected_count, args.version)
    except ArtifactError as error:
        print(f"release artifact check failed: {error}", file=sys.stderr)
        return 1
    print(f"release artifact check passed: {count} archive/checksum pairs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
