#!/usr/bin/env python3
"""Synthetic Cargo metadata and cargo tree tests for the release notice collector."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SCRIPT = Path(__file__).resolve().parents[1] / "package-notices.py"
SPEC = importlib.util.spec_from_file_location("package_notices", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
package_notices = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(package_notices)

REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
CLI = "x86_64-unknown-linux-musl"
CLI_ARM = "aarch64-unknown-linux-musl"
CLI_MACOS = ("x86_64-apple-darwin", "aarch64-apple-darwin")
WASM = "wasm32-unknown-unknown"
Error = package_notices.PackageNoticesError


def tree(root_name: str, *packages: dict[str, object]) -> str:
    rows = [f"{root_name} v0.1.0 (/fixture)"]
    rows.extend(f"{package['name']} v{package['version']}" for package in packages)
    return "\n".join(rows) + "\n"


class PackageNoticesTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="spacedeck-package-notices-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.output = self.root / "THIRD-PARTY-NOTICES.txt"
        self.fallback_root = self.root / "notice-sources"
        self.fallback_root.mkdir()
        self.lock = self.root / "Cargo.lock"
        self.write_fallback_manifest([])

    def write_package(
        self,
        name: str,
        version: str,
        source: str | None,
        notices: dict[str, str],
        *,
        license_file: str | None = None,
    ) -> dict[str, object]:
        source_tag = hashlib.sha256(str(source).encode()).hexdigest()[:8]
        directory = self.root / "registry" / f"{name}-{version}-{source_tag}"
        directory.mkdir(parents=True)
        for relative, content in notices.items():
            path = directory / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        return {
            "name": name,
            "version": version,
            "id": f"{source or 'path+file:///elsewhere'}#{name}@{version}",
            "source": source,
            "manifest_path": str(directory / "Cargo.toml"),
            "license": "MIT",
            "license_file": license_file,
        }

    def write_lock(self, packages: list[dict[str, object]]) -> None:
        blocks = [
            "[[package]]\n"
            f'name = "{package["name"]}"\n'
            f'version = "{package["version"]}"\n'
            f'source = "{package["source"]}"\n'
            f'checksum = "{hashlib.sha256(str(package["name"]).encode()).hexdigest()}"\n'
            for package in packages
            if package["source"]
        ]
        self.lock.write_text("\n".join(blocks), encoding="utf-8")

    def catalog(
        self, packages: list[dict[str, object]], workspace: list[dict[str, object]] | None = None
    ) -> package_notices.Catalog:
        """Metadata only needs packages and workspace members; trees select dependencies."""
        roots = [
            {
                "name": name,
                "version": "0.1.0",
                "id": f"path+file:///fixture#{name}@0.1.0",
                "source": None,
                "manifest_path": str(self.root / name / "Cargo.toml"),
                "license": "MIT",
                "license_file": None,
            }
            for name in ("spacedeck_cli", "spacedeck_cockpit")
        ]
        members = [*roots, *(workspace or [])]
        return package_notices._catalog(
            {
                "packages": [*members, *packages],
                "workspace_members": [member["id"] for member in members],
            }
        )

    def run_generate(
        self,
        packages: list[dict[str, object]],
        trees: dict[str, str] | None = None,
        *,
        output: Path | None = None,
        catalog: package_notices.Catalog | None = None,
    ) -> str:
        """Generate notices; by default every target's tree lists every package."""
        self.write_lock(packages)
        catalog = catalog or self.catalog(packages)
        if trees is None:
            trees = {
                CLI: tree("spacedeck_cli", *packages),
                CLI_ARM: tree("spacedeck_cli", *packages),
                **{target: tree("spacedeck_cli", *packages) for target in CLI_MACOS},
                WASM: tree("spacedeck_cockpit", *packages),
            }
        else:
            # Explicit trees describe the Linux builds; macOS shares the x86_64 tree.
            trees = {**{target: trees[CLI] for target in CLI_MACOS if CLI in trees}, **trees}
        with mock.patch.object(
            package_notices, "_metadata", return_value=catalog
        ) as metadata, mock.patch.object(
            package_notices,
            "_tree",
            side_effect=lambda _root, _root_name, target: trees[target],
        ):
            digest = package_notices.generate(
                self.root,
                output or self.output,
                fallback_manifest=self.fallback_root / "manifest.json",
            )
        metadata.assert_called_once()  # one catalog is reused for every target
        return digest

    def write_fallback_manifest(self, entries: list[dict[str, str]]) -> None:
        (self.fallback_root / "manifest.json").write_text(
            json.dumps({"schema_version": 1, "packages": entries}, indent=2) + "\n",
            encoding="utf-8",
        )

    def fallback_record(self, name: str, version: str, file: str, sha256: str) -> dict[str, object]:
        return {
            "name": name,
            "version": version,
            "notices": [
                {
                    "file": file,
                    "sha256": sha256,
                    "source_url": "https://example.test/repo",
                    "source_revision": "abc123",
                    "source_path": "LICENSE",
                }
            ],
        }

    def test_collects_sorted_per_root_tree_union_and_all_root_notice_files(self) -> None:
        serde = self.write_package("serde", "1.0.0", REGISTRY, {"LICENSE-MIT": "serde mit\n"})
        ring = self.write_package(
            "ring",
            "0.17.0",
            REGISTRY,
            {
                "LICENSE": "ring license\n",
                "LICENSE-BoringSSL": "boringssl license\n",
                "LICENSE-other-bits": "other license\n",
                "src/polyfill/once_cell/LICENSE-MIT": "once cell mit\n",
                "third_party/fiat/LICENSE": "fiat license\n",
                "src/LICENSE.rs": "source must not be copied\n",
                "tests/LICENSE": "test fixture must not be copied\n",
            },
        )
        wasm_only = self.write_package("wasm-only", "4.0.0", REGISTRY, {"LICENSE": "wasm\n"})
        # Present in metadata but absent from every tree (build/dev/other-platform only).
        unreachable = self.write_package("unreachable", "2.0.0", REGISTRY, {"LICENSE": "no\n"})
        packages = [serde, ring, wasm_only, unreachable]
        trees = {
            CLI: tree("spacedeck_cli", serde, ring, serde) + "serde v1.0.0 (*)\n",
            CLI_ARM: "spacedeck_cli v0.1.0 (/fixture)\nserde v1.0.0\nring v0.17.0 (proc-macro)\n",
            WASM: tree("spacedeck_cockpit", serde, wasm_only),
        }
        self.run_generate(packages, trees)
        rendered = self.output.read_text(encoding="utf-8")
        self.assertLess(rendered.index("ring 0.17.0"), rendered.index("serde 1.0.0"))
        self.assertIn("--- LICENSE-BoringSSL ---\n\nboringssl license", rendered)
        self.assertIn("--- LICENSE-other-bits ---\n\nother license", rendered)
        self.assertIn("--- src/polyfill/once_cell/LICENSE-MIT ---\n\nonce cell mit", rendered)
        self.assertIn("--- third_party/fiat/LICENSE ---\n\nfiat license", rendered)
        self.assertIn("wasm-only 4.0.0", rendered)
        self.assertEqual(rendered.count("serde 1.0.0\n"), 1)
        self.assertNotIn("unreachable", rendered)
        self.assertNotIn("source must not be copied", rendered)
        self.assertNotIn("test fixture must not be copied", rendered)
        self.assertNotIn(str(self.root), rendered)
        second_output = self.root / "second-notices.txt"
        self.run_generate(packages, trees, output=second_output)
        self.assertEqual(second_output.read_bytes(), self.output.read_bytes())

    def test_each_root_uses_its_own_tree(self) -> None:
        cli_only = self.write_package("cli-only", "1.0.0", REGISTRY, {"LICENSE": "cli\n"})
        wasm_only = self.write_package("wasm-only", "1.0.0", REGISTRY, {"LICENSE": "wasm\n"})
        self.run_generate(
            [cli_only, wasm_only],
            {
                CLI: tree("spacedeck_cli", cli_only),
                CLI_ARM: tree("spacedeck_cli", cli_only),
                WASM: tree("spacedeck_cockpit", wasm_only),
            },
        )
        rendered = self.output.read_text(encoding="utf-8")
        self.assertIn("cli-only 1.0.0", rendered)
        self.assertIn("wasm-only 1.0.0", rendered)

        catalog = self.catalog([cli_only, wasm_only])
        selected = package_notices._selected_packages(
            catalog, tree("spacedeck_cockpit", wasm_only), "spacedeck_cockpit", WASM
        )
        self.assertEqual([package["name"] for package in selected.values()], ["wasm-only"])
        with self.assertRaisesRegex(Error, "omitted root spacedeck_cli"):
            package_notices._selected_packages(
                catalog, tree("spacedeck_cockpit", cli_only), "spacedeck_cli", CLI
            )

    def test_recognizes_licence_and_unlicense_notice_files(self) -> None:
        crate = self.write_package(
            "british",
            "1.0.0",
            REGISTRY,
            {"LICENCE": "licence text\n", "UNLICENSE": "unlicense text\n", "licence.md": "md\n"},
        )
        self.run_generate([crate])
        rendered = self.output.read_text(encoding="utf-8")
        self.assertIn("--- LICENCE ---\n\nlicence text", rendered)
        self.assertIn("--- UNLICENSE ---\n\nunlicense text", rendered)
        self.assertIn("--- licence.md ---", rendered)

    def test_uses_declared_nested_license_file_without_scanning_source(self) -> None:
        crate = self.write_package(
            "fixture-crate",
            "1.0.0",
            REGISTRY,
            {"licenses/Upstream-LICENSE.txt": "nested text\n", "src/LICENSE.rs": "not a notice\n"},
            license_file="licenses/Upstream-LICENSE.txt",
        )
        self.run_generate([crate])
        rendered = self.output.read_text(encoding="utf-8")
        self.assertIn("--- licenses/Upstream-LICENSE.txt ---", rendered)
        self.assertNotIn("not a notice", rendered)

    def test_declared_license_file_cannot_escape_package(self) -> None:
        (self.root / "outside.txt").write_text("outside\n", encoding="utf-8")
        outside = self.root / "outside.txt"
        for license_file in ("../outside.txt", str(outside), "linked/LICENSE", "link.txt"):
            with self.subTest(license_file=license_file):
                crate = self.write_package(
                    "escape", "1.0.0", f"{REGISTRY}?{license_file}", {}, license_file=license_file
                )
                directory = Path(str(crate["manifest_path"])).parent
                (directory / "link.txt").symlink_to(outside)
                (directory / "linked").symlink_to(self.root)
                (self.root / "LICENSE").write_text("outside dir\n", encoding="utf-8")
                with self.assertRaisesRegex(Error, "unsafe notice path|not a regular in-package"):
                    self.run_generate([crate])
                self.assertFalse(self.output.exists())

    def test_symlinked_notice_in_package_tree_is_ignored(self) -> None:
        crate = self.write_package("linky", "1.0.0", REGISTRY, {"LICENSE": "real\n"})
        directory = Path(str(crate["manifest_path"])).parent
        (self.root / "outside.txt").write_text("outside\n", encoding="utf-8")
        (directory / "LICENSE-LINK").symlink_to(self.root / "outside.txt")
        self.run_generate([crate])
        rendered = self.output.read_text(encoding="utf-8")
        self.assertIn("--- LICENSE ---", rendered)
        self.assertNotIn("LICENSE-LINK", rendered)
        self.assertNotIn("outside", rendered)

    def test_exact_upstream_fallback_is_digest_checked_and_version_scoped(self) -> None:
        crate = self.write_package("missing-license", "1.2.3", REGISTRY, {})
        upstream = self.fallback_root / "upstream.txt"
        upstream.write_text("canonical upstream text\n", encoding="utf-8")
        record = self.fallback_record(
            "missing-license", "1.2.3", "upstream.txt", hashlib.sha256(upstream.read_bytes()).hexdigest()
        )
        self.write_fallback_manifest([record])
        self.run_generate([crate])
        rendered = self.output.read_text(encoding="utf-8")
        self.assertIn("canonical upstream text", rendered)
        self.assertIn("Upstream revision: abc123", rendered)

        upstream.write_text("changed text\n", encoding="utf-8")
        with self.assertRaisesRegex(Error, "digest mismatch"):
            self.run_generate([crate], output=self.root / "changed.txt")

        record["version"] = "1.2.4"
        self.write_fallback_manifest([record])
        with self.assertRaisesRegex(Error, "unused"):
            self.run_generate([crate], output=self.root / "unused.txt")

    def test_fallback_is_required_and_cannot_shadow_package_notice(self) -> None:
        bare = self.write_package("bare", "1.0.0", REGISTRY, {})
        with self.assertRaisesRegex(Error, "no package notice file"):
            self.run_generate([bare])

        upstream = self.fallback_root / "upstream.txt"
        upstream.write_text("upstream\n", encoding="utf-8")
        digest = hashlib.sha256(upstream.read_bytes()).hexdigest()
        licensed = self.write_package("licensed", "1.0.0", REGISTRY, {"LICENSE": "own\n"})
        self.write_fallback_manifest([self.fallback_record("licensed", "1.0.0", "upstream.txt", digest)])
        with self.assertRaisesRegex(Error, "fallback is stale"):
            self.run_generate([licensed])

    def test_fallback_file_cannot_escape_notice_sources(self) -> None:
        (self.root / "outside.txt").write_text("outside\n", encoding="utf-8")
        crate = self.write_package("missing-license", "1.2.3", REGISTRY, {})
        digest = hashlib.sha256(b"outside\n").hexdigest()
        self.write_fallback_manifest(
            [self.fallback_record("missing-license", "1.2.3", "../outside.txt", digest)]
        )
        with self.assertRaisesRegex(Error, "unsafe notice path"):
            self.run_generate([crate])

    def test_unused_fallback_is_rejected(self) -> None:
        self.write_fallback_manifest(
            [self.fallback_record("unreachable", "1.0.0", "none.txt", "0" * 64)]
        )
        with self.assertRaisesRegex(Error, "unused"):
            self.run_generate([])

    def test_duplicate_package_name_version_from_distinct_sources_is_refused(self) -> None:
        first = self.write_package("same-name", "1.0.0", "registry+https://registry.one/index", {"LICENSE": "one\n"})
        second = self.write_package("same-name", "1.0.0", "registry+https://registry.two/index", {"LICENSE": "two\n"})
        with self.assertRaisesRegex(Error, "ambiguous Cargo source identity"):
            package_notices._selected_packages(
                self.catalog([first, second]),
                tree("spacedeck_cli", first),
                "spacedeck_cli",
                CLI,
            )

    def test_tree_package_absent_from_metadata_is_refused(self) -> None:
        ghost = {"name": "ghost", "version": "1.0.0"}
        with self.assertRaisesRegex(Error, "absent from metadata: ghost 1.0.0"):
            package_notices._selected_packages(
                self.catalog([]), tree("spacedeck_cli", ghost), "spacedeck_cli", CLI
            )

    def test_workspace_crate_is_skipped_but_non_workspace_path_dependency_is_refused(self) -> None:
        member = self.write_package("spacedeck_core", "0.1.0", None, {})
        outsider = self.write_package("vendored", "1.0.0", None, {"LICENSE": "path\n"})
        serde = self.write_package("serde", "1.0.0", REGISTRY, {"LICENSE": "serde\n"})
        catalog = self.catalog([outsider, serde], workspace=[member])

        selected = package_notices._selected_packages(
            catalog, tree("spacedeck_cli", member, serde), "spacedeck_cli", CLI
        )
        self.assertEqual([package["name"] for package in selected.values()], ["serde"])

        with self.assertRaisesRegex(Error, "non-workspace path dependency.*vendored 1.0.0"):
            self.run_generate([serde], {
                CLI: tree("spacedeck_cli", serde, outsider),
                CLI_ARM: tree("spacedeck_cli", serde),
                WASM: tree("spacedeck_cockpit", serde),
            }, catalog=catalog)
        self.assertFalse(self.output.exists())

    def test_cargo_failures_are_reported_without_a_traceback(self) -> None:
        failed = subprocess.CompletedProcess([], 101, stdout="", stderr="lock needs update\n")
        with mock.patch.object(package_notices.subprocess, "run", return_value=failed):
            with self.assertRaisesRegex(Error, "cargo metadata failed: lock needs update"):
                package_notices._metadata(self.root)
            with self.assertRaisesRegex(Error, "cargo tree for spacedeck_cli on .* failed"):
                package_notices._tree(self.root, "spacedeck_cli", CLI)
        with mock.patch.object(package_notices.subprocess, "run", side_effect=FileNotFoundError("cargo")):
            with self.assertRaisesRegex(Error, "cannot run cargo metadata"):
                package_notices._metadata(self.root)
        bad_json = subprocess.CompletedProcess([], 0, stdout="not json", stderr="")
        with mock.patch.object(package_notices.subprocess, "run", return_value=bad_json):
            with self.assertRaisesRegex(Error, "invalid JSON"):
                package_notices._metadata(self.root)

    def test_cargo_commands_are_offline_and_locked(self) -> None:
        done = subprocess.CompletedProcess([], 0, stdout='{"packages": [], "workspace_members": []}', stderr="")
        with mock.patch.object(package_notices.subprocess, "run", return_value=done) as run:
            package_notices._metadata(self.root)
            package_notices._tree(self.root, "spacedeck_cli", CLI)
        for call in run.call_args_list:
            self.assertEqual(call.args[0][2:4], ["--locked", "--offline"])
        self.assertNotIn("--filter-platform", run.call_args_list[0].args[0])
        self.assertEqual(run.call_args_list[1].args[0][-2:], ["--format", "{p}"])

    def test_output_must_be_new_and_existing_file_is_unchanged(self) -> None:
        self.output.write_text("operator file\n", encoding="utf-8")
        with self.assertRaisesRegex(Error, "already exists"):
            self.run_generate([])
        self.assertEqual(self.output.read_text(encoding="utf-8"), "operator file\n")

        self.output.unlink()
        protected = self.root / "protected.txt"
        protected.write_text("protected target\n", encoding="utf-8")
        self.output.symlink_to(protected)
        with self.assertRaisesRegex(Error, "already exists"):
            self.run_generate([])
        self.assertEqual(protected.read_text(encoding="utf-8"), "protected target\n")


if __name__ == "__main__":
    unittest.main()
