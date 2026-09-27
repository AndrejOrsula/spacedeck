"""Fixture tests for the release archive version guard."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "check-release-version.py"
VERSION = "0.1.0"


def package(name: str, package_id: str, *, version: str = VERSION, targets=None):
    return {
        "name": name,
        "id": package_id,
        "version": version,
        "targets": list(targets or []),
    }


def valid_metadata():
    members = [
        "path+file:///workspace#spacedeck_core@0.1.0",
        "path+file:///workspace#spacedeck@0.1.0",
        "path+file:///workspace#spacedeck_cli@0.1.0",
        "path+file:///workspace#spacedeck_dev@0.1.0",
    ]
    return {
        "packages": [
            package(
                "spacedeck_core",
                members[0],
                targets=[{"kind": ["lib"], "name": "spacedeck_core"}],
            ),
            package(
                "spacedeck",
                members[1],
                targets=[{"kind": ["lib"], "name": "spacedeck"}],
            ),
            package(
                "spacedeck_cli",
                members[2],
                targets=[{"kind": ["bin"], "name": "spacedeck"}],
            ),
            package(
                "spacedeck_dev",
                members[3],
                targets=[{"kind": ["bin"], "name": "cargo-dev"}],
            ),
            package(
                "external-helper",
                "registry+https://example.invalid/index#external-helper@9.9.9",
                version="9.9.9",
            ),
        ],
        "workspace_members": members,
    }


class ReleaseVersionGuardTests(unittest.TestCase):
    def run_check(self, metadata, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            input=json.dumps(metadata),
            text=True,
            capture_output=True,
            check=False,
        )

    def assert_failure(self, metadata, *args):
        result = self.run_check(metadata, *args)
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(result.stderr.strip(), result)
        return result

    def test_valid_workspace_metadata(self):
        result = self.run_check(valid_metadata(), "--version", VERSION)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(VERSION, result.stdout)

    def test_workspace_version_mismatch_is_rejected(self):
        metadata = valid_metadata()
        metadata["packages"][1]["version"] = "0.2.0"
        result = self.assert_failure(metadata, "--version", VERSION)
        self.assertIn("0.2.0", result.stderr)

    def test_requested_version_mismatch_is_rejected(self):
        result = self.assert_failure(valid_metadata(), "--version", "0.2.0")
        self.assertIn("0.1.0", result.stderr)
        self.assertIn("0.2.0", result.stderr)

        self.assert_failure(valid_metadata(), "--version", "v0.1.0")

    def test_wrong_or_missing_cli_is_rejected(self):
        cases = ("wrong binary", "missing package", "not workspace member")
        for case in cases:
            with self.subTest(case=case):
                metadata = valid_metadata()
                cli = metadata["packages"][2]
                if case == "wrong binary":
                    cli["targets"] = [{"kind": ["bin"], "name": "other"}]
                elif case == "missing package":
                    metadata["packages"].pop(2)
                else:
                    metadata["workspace_members"].remove(cli["id"])
                result = self.assert_failure(metadata, "--version", VERSION)
                self.assertIn("spacedeck_cli", result.stderr)

    def test_unrelated_external_packages_are_ignored(self):
        metadata = valid_metadata()
        metadata["packages"].append(
            package(
                "external-mismatch",
                "registry+https://example.invalid/index#external-mismatch@1.2.3",
                version="1.2.3",
            )
        )
        result = self.run_check(metadata, "--version", VERSION)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_missing_workspace_package_is_rejected(self):
        metadata = valid_metadata()
        metadata["workspace_members"].append("path+file:///workspace#missing@0.1.0")
        result = self.assert_failure(metadata, "--version", VERSION)
        self.assertIn("workspace", result.stderr.lower())

    def test_malformed_metadata_is_rejected(self):
        for payload in ("{not-json", "[]"):
            with self.subTest(payload=payload):
                result = subprocess.run(
                    [sys.executable, str(SCRIPT), "--version", VERSION],
                    input=payload,
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("metadata", result.stderr.lower())

        for metadata in ({}, {"packages": []}, {"packages": [], "workspace_members": []}):
            with self.subTest(metadata=metadata):
                result = self.assert_failure(metadata, "--version", VERSION)
                self.assertIn("metadata", result.stderr.lower())


if __name__ == "__main__":
    unittest.main()
