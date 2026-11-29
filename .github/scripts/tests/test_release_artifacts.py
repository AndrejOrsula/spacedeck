"""Pairing and digest tests for release archives and checksum files."""

from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "check-release-artifacts.py"
SPEC = importlib.util.spec_from_file_location("check_release_artifacts", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
check_release_artifacts = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check_release_artifacts
SPEC.loader.exec_module(check_release_artifacts)


class ReleaseArtifactsTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="spacedeck-release-artifacts-")
        self.directory = Path(self.temporary.name)
        self.archives = {}
        for name, contents in (
            ("spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz", b"x86 archive"),
            ("spacedeck-0.2.0-aarch64-unknown-linux-musl.tar.gz", b"arm archive"),
            ("spacedeck-0.2.0-x86_64-apple-darwin.tar.gz", b"intel mac archive"),
            ("spacedeck-0.2.0-aarch64-apple-darwin.tar.gz", b"apple silicon archive"),
        ):
            archive = self.directory / name
            archive.write_bytes(contents)
            self.archives[name] = archive
            checksum = self.directory / f"{name}.sha256"
            checksum.write_text(
                f"{hashlib.sha256(contents).hexdigest()}  {name}\n", encoding="ascii"
            )

    def tearDown(self):
        self.temporary.cleanup()

    def test_accepts_every_target_archive_checksum_pair(self):
        self.assertEqual(check_release_artifacts.check_artifacts(self.directory), 4)

    def test_empty_directory_cannot_be_verified_as_a_release(self):
        empty = self.directory / "empty"
        empty.mkdir()
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "positive"):
            check_release_artifacts.check_artifacts(empty, expected_count=0)

    def test_accepts_exact_tag_version_and_targets(self):
        self.assertEqual(
            check_release_artifacts.check_artifacts(self.directory, expected_version="0.2.0"),
            4,
        )

    def test_rejects_self_consistent_archives_for_wrong_version(self):
        self._rename_release_pair(
            "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz",
            "spacedeck-0.2.1-x86_64-unknown-linux-musl.tar.gz",
        )
        with self.assertRaisesRegex(
            check_release_artifacts.ArtifactError, "unexpected release archive"
        ):
            check_release_artifacts.check_artifacts(self.directory, expected_version="0.2.0")

    def test_rejects_self_consistent_archives_for_wrong_target(self):
        self._rename_release_pair(
            "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz",
            "spacedeck-0.2.0-x86_64-unknown-linux-gnu.tar.gz",
        )
        with self.assertRaisesRegex(
            check_release_artifacts.ArtifactError, "unexpected release archive"
        ):
            check_release_artifacts.check_artifacts(self.directory, expected_version="0.2.0")

    def _rename_release_pair(self, old_name, new_name):
        old_archive = self.directory / old_name
        contents = old_archive.read_bytes()
        old_archive.unlink()
        (self.directory / f"{old_name}.sha256").unlink()
        (self.directory / new_name).write_bytes(contents)
        (self.directory / f"{new_name}.sha256").write_text(
            f"{hashlib.sha256(contents).hexdigest()}  {new_name}\n", encoding="ascii"
        )

    def test_accepts_single_pair_for_matrix_build_job(self):
        for other in list(self.archives)[1:]:
            self.archives[other].unlink()
            (self.directory / f"{other}.sha256").unlink()
        self.assertEqual(check_release_artifacts.check_artifacts(self.directory, 1), 1)

    def test_rejects_missing_checksum_for_archive(self):
        (self.directory / "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz.sha256").unlink()
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "exactly 4 release checksums"):
            check_release_artifacts.check_artifacts(self.directory)

    def test_rejects_unpaired_checksum_even_when_counts_match(self):
        (self.directory / "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz.sha256").unlink()
        (self.directory / "spacedeck-0.2.0-extra.tar.gz.sha256").write_text(
            f"{'0' * 64}  spacedeck-0.2.0-extra.tar.gz\n", encoding="ascii"
        )
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "unpaired checksum"):
            check_release_artifacts.check_artifacts(self.directory)

    def test_rejects_checksum_that_names_the_other_archive(self):
        checksum = self.directory / "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz.sha256"
        other = self.archives["spacedeck-0.2.0-aarch64-unknown-linux-musl.tar.gz"]
        checksum.write_text(
            f"{hashlib.sha256(other.read_bytes()).hexdigest()}  {other.name}\n", encoding="ascii"
        )
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "must contain one SHA-256 line naming"):
            check_release_artifacts.check_artifacts(self.directory)

    def test_rejects_digest_mismatch(self):
        checksum = self.directory / "spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz.sha256"
        checksum.write_text(f"{'0' * 64}  {checksum.name[:-7]}\n", encoding="ascii")
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "checksum does not match"):
            check_release_artifacts.check_artifacts(self.directory)

    def test_rejects_symlinked_archive(self):
        archive = self.archives["spacedeck-0.2.0-x86_64-unknown-linux-musl.tar.gz"]
        payload = self.directory / "payload"
        archive.rename(payload)
        archive.symlink_to(payload)
        with self.assertRaisesRegex(check_release_artifacts.ArtifactError, "not a regular file"):
            check_release_artifacts.check_artifacts(self.directory)


if __name__ == "__main__":
    unittest.main()
