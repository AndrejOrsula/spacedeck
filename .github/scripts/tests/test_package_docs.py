#!/usr/bin/env python3
"""Fixture tests for the release documentation packager."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "package-docs.py"
REVISION = "0123456789abcdef0123456789abcdef01234567"
REPOSITORY = "https://github.com/example/spacedeck"


class PackageDocsTests(unittest.TestCase):
    def run_tool(
        self,
        source: Path,
        destination: Path,
        repository: str = REPOSITORY,
        revision: str = REVISION,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                "-B",
                str(SCRIPT),
                "--source-root",
                str(source),
                "--destination",
                str(destination),
                "--repository",
                repository,
                "--revision",
                revision,
            ],
            check=False,
            capture_output=True,
            text=True,
        )

    def fixture(self) -> tuple[tempfile.TemporaryDirectory[str], Path, Path]:
        temporary = tempfile.TemporaryDirectory(prefix="spacedeck-package-docs-")
        root = Path(temporary.name)
        source = root / "source"
        destination = root / "staging"
        (source / "docs").mkdir(parents=True)
        destination.mkdir()
        (source / "ROADMAP.md").write_text("roadmap\n", encoding="utf-8")
        (source / "docs" / "guide.md").write_text("guide\n", encoding="utf-8")
        (source / "LICENSE-MIT").write_text("license\n", encoding="utf-8")
        (source / "README.md").write_bytes(
            b"# Fixture\n"
            b"[roadmap](ROADMAP.md) [guide](./docs/guide.md#install)\n"
            b"[license](LICENSE-MIT) [local](#top) [web](https://example.test/a)\n"
            b"[space](docs/guide%20notes.md)\n"
            b"[raw space](docs/guide notes.md)\n"
        )
        (source / "docs" / "guide notes.md").write_text("space\n", encoding="utf-8")
        (source / "CHANGELOG.md").write_text(
            "# Changelog\nSee [roadmap](ROADMAP.md#release).\n", encoding="utf-8"
        )
        return temporary, source, destination

    def assert_only_roadmap_links_render(self, *readmes: str) -> None:
        """Package each README and require only ``](ROADMAP.md)`` to change.

        Link-looking code text points at ``docs/guide.md`` (would be rewritten)
        or ``docs/nope.md`` (would be refused); it must stay byte-for-byte.
        """

        rendered = f"]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)"
        for readme in readmes:
            with self.subTest(readme=readme):
                temporary, source, destination = self.fixture()
                try:
                    (source / "README.md").write_bytes(readme.encode("utf-8"))
                    result = self.run_tool(source, destination)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(
                        (destination / "README.md").read_bytes().decode("utf-8"),
                        readme.replace("](ROADMAP.md)", rendered),
                    )
                finally:
                    temporary.cleanup()

    def test_renders_only_packaged_copies_and_preserves_source(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            source_bytes = {
                name: (source / name).read_bytes() for name in ("README.md", "CHANGELOG.md")
            }
            result = self.run_tool(source, destination)
            self.assertEqual(result.returncode, 0, result.stderr)

            readme = (destination / "README.md").read_text(encoding="utf-8")
            changelog = (destination / "CHANGELOG.md").read_text(encoding="utf-8")
            base = f"{REPOSITORY}/blob/{REVISION}/"
            self.assertIn(f"[roadmap]({base}ROADMAP.md)", readme)
            self.assertIn(f"[guide]({base}docs/guide.md#install)", readme)
            self.assertIn(f"[license]({base}LICENSE-MIT)", readme)
            self.assertIn("[local](#top)", readme)
            self.assertIn("[web](https://example.test/a)", readme)
            self.assertIn(f"[space]({base}docs/guide%20notes.md)", readme)
            self.assertIn(f"[raw space]({base}docs/guide%20notes.md)", readme)
            self.assertIn(f"[roadmap]({base}ROADMAP.md#release)", changelog)
            self.assertEqual(
                {name: (source / name).read_bytes() for name in source_bytes}, source_bytes
            )
            self.assertEqual(
                {path.relative_to(destination).as_posix() for path in destination.rglob("*")},
                {"README.md", "CHANGELOG.md"},
            )
        finally:
            temporary.cleanup()

    def test_invalid_revision_and_repository_refuse_without_outputs(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            for repository, revision, expected in (
                (REPOSITORY, "0" * 39, "revision"),
                ("https://example.test/example/spacedeck", REVISION, "repository"),
            ):
                result = self.run_tool(source, destination, repository, revision)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(expected, result.stderr)
                self.assertFalse((destination / "README.md").exists())
                self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_dot_repository_components_refuse_without_outputs(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            for repository in (
                "https://github.com/./spacedeck",
                "https://github.com/example/..",
            ):
                result = self.run_tool(source, destination, repository)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("repository", result.stderr)
                self.assertFalse((destination / "README.md").exists())
                self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_missing_and_escaping_targets_refuse_without_outputs(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            for content in (
                "[missing](docs/nope.md)\n",
                "[escape](../outside.md)\n",
            ):
                (source / "README.md").write_text(content, encoding="utf-8")
                result = self.run_tool(source, destination)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("README.md", result.stderr)
                self.assertFalse((destination / "README.md").exists())
                self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_destination_equal_to_source_is_refused(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            before = {name: (source / name).read_bytes() for name in ("README.md", "CHANGELOG.md")}
            result = self.run_tool(source, source)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("destination must differ", result.stderr)
            self.assertEqual(
                {name: (source / name).read_bytes() for name in before}, before
            )
            self.assertFalse((destination / "README.md").exists())
        finally:
            temporary.cleanup()

    def test_destination_cross_name_hardlink_cannot_mutate_source(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            source_before = {
                name: (source / name).read_bytes() for name in ("README.md", "CHANGELOG.md")
            }
            os.link(source / "CHANGELOG.md", destination / "README.md")
            result = self.run_tool(source, destination)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("aliases source", result.stderr)
            self.assertEqual(
                {name: (source / name).read_bytes() for name in source_before}, source_before
            )
            self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_existing_nonregular_destination_refuses(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            (destination / "README.md").mkdir()
            result = self.run_tool(source, destination)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("regular file", result.stderr)
            self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_existing_output_cannot_overwrite_another_source_file(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            original = (source / "ROADMAP.md").read_bytes()
            os.link(source / "ROADMAP.md", destination / "README.md")
            result = self.run_tool(source, destination)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((source / "ROADMAP.md").read_bytes(), original)
            self.assertFalse((destination / "CHANGELOG.md").exists())
        finally:
            temporary.cleanup()

    def test_unsupported_reference_and_title_links_refuse(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            for content in (
                "[guide][docs]\n\n[docs]: docs/guide.md\n",
                "[guide]\n\n[guide]: docs/guide.md\n",
                "![guide][docs]\n\n[docs]: docs/guide.md\n",
                "![guide][docs]\n",
                '[guide](docs/guide.md "Guide")\n',
                "![guide](docs/guide.md)\n",
                "See ![guide](docs/guide.md).\n",
                # The second label crosses a line, so only the scan sees it.
                "[guide][docs\nmore]\n",
            ):
                (source / "README.md").write_text(content, encoding="utf-8")
                result = self.run_tool(source, destination)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("unsupported", result.stderr)
                self.assertFalse((destination / "README.md").exists())
        finally:
            temporary.cleanup()

    def test_inline_code_spans_are_copied_without_link_rendering(self) -> None:
        self.assert_only_roadmap_links_render(
            "Run `[guide](docs/guide.md)` before [roadmap](ROADMAP.md).\n",
            "Run ``tick ` [guide](docs/guide.md)`` before [roadmap](ROADMAP.md).\n",
            "Run `ticks `` [guide](docs/guide.md)` before [roadmap](ROADMAP.md).\n",
            "Run `[gone](docs/nope.md)` before [roadmap](ROADMAP.md).\n",
            "Run `![image](docs/guide.md)` before [roadmap](ROADMAP.md).\n",
            "Run `[guide][docs]` before [roadmap](ROADMAP.md).\n",
            "See [the `]` roadmap](ROADMAP.md).\n",
            "An escaped \\` stays literal: [roadmap](ROADMAP.md) and `code`.\n",
            # An unmatched backtick is literal and ends with its paragraph or
            # list item; it must not swallow the next real link.
            "A stray ` tick, [roadmap](ROADMAP.md).\n\n"
            "- `[guide](docs/guide.md)`\n"
            "- stray ` [roadmap](ROADMAP.md)\n"
            "- `code`\n",
        )

    def test_prose_brackets_and_bangs_stay_literal(self) -> None:
        self.assert_only_roadmap_links_render(
            "## [Unreleased]\nSee [roadmap](ROADMAP.md).\n",
            "See [roadmap](ROADMAP.md).\nAn open [label][with no closer\n",
            "Wow![not an image] and [roadmap](ROADMAP.md).\n",
            "[roadmap](ROADMAP.md) at the start, a bang at the end!",
            "`[gone](docs/nope.md)` opens the document; [roadmap](ROADMAP.md).\n",
        )

    def test_destination_is_scanned_once(self) -> None:
        # A fragment that looks like a link belongs to the destination it is
        # in; scanning resumes after that destination's `)`.
        temporary, source, destination = self.fixture()
        try:
            (source / "README.md").write_text(
                "[roadmap](ROADMAP.md#[x](docs/nope.md)) end\n", encoding="utf-8"
            )
            result = self.run_tool(source, destination)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                (destination / "README.md").read_text(encoding="utf-8"),
                f"[roadmap]({REPOSITORY}/blob/{REVISION}/ROADMAP.md#[x](docs/nope.md)) end\n",
            )
        finally:
            temporary.cleanup()

    def test_fenced_code_blocks_are_copied_without_link_rendering(self) -> None:
        self.assert_only_roadmap_links_render(
            "```console\n[guide](docs/guide.md) [gone](docs/nope.md)\n~~~\n```\n"
            "See [roadmap](ROADMAP.md).\n",
            "~~~~ text\n~~~\n[guide](docs/guide.md)\n  ~~~~~~  \n"
            "See [roadmap](ROADMAP.md).\n",
            "   ```\n[docs]: docs/guide.md\n![image](docs/guide.md)\n   ```\n"
            "[roadmap](ROADMAP.md)\n",
            "```\r\n[guide](docs/guide.md)\r\n```\r\n[roadmap](ROADMAP.md)\r\n",
            # A backtick fence's info string cannot contain a backtick.
            "``` not ` a fence [roadmap](ROADMAP.md)\n",
            "   ``` not ` a fence\n[roadmap](ROADMAP.md)\n",
            # An unclosed fence runs to the end of the document.
            "See [roadmap](ROADMAP.md).\n~~~\n[guide](docs/guide.md)\n[open](\n",
        )


if __name__ == "__main__":
    unittest.main()
