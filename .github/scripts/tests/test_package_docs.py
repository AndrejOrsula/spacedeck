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

    def staged(self) -> tuple[Path, Path]:
        """Return a fixture's source and destination, removed after the test."""

        temporary, source, destination = self.fixture()
        self.addCleanup(temporary.cleanup)
        return source, destination

    def package_readme(self, readme: str) -> tuple[subprocess.CompletedProcess[str], Path]:
        """Package a fixture whose README is *readme*; return the run and staging."""

        source, destination = self.staged()
        (source / "a(b).md").write_text("parenthesised\n", encoding="utf-8")
        outside = source.parent / "outside.md"
        outside.write_text("outside\n", encoding="utf-8")
        (source / "docs" / "out.md").symlink_to(outside)
        (source / "README.md").write_bytes(readme.encode("utf-8"))
        return self.run_tool(source, destination), destination

    def assert_refused(
        self,
        result: subprocess.CompletedProcess[str],
        message: str,
        destination: Path,
        existing: tuple[str, ...] = (),
    ) -> None:
        """Require exit 2 with exactly *message* and nothing new in *destination*."""

        self.assertEqual((result.returncode, result.stderr), (2, f"package-docs: {message}\n"))
        self.assertEqual(sorted(path.name for path in destination.iterdir()), sorted(existing))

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

    def test_fences_in_block_quotes_and_list_items_are_copied_without_link_rendering(
        self,
    ) -> None:
        self.assert_only_roadmap_links_render(
            "> ```console\n> [guide](docs/guide.md) [gone](docs/nope.md)\n> ```\n"
            "> See [roadmap](ROADMAP.md).\n",
            ">> ~~~\n>> [guide](docs/guide.md)\n> > ~~~\n[roadmap](ROADMAP.md)\n",
            "> - ```\n>   [gone](docs/nope.md)\n>   ```\n> - [roadmap](ROADMAP.md)\n",
            "- ```\n  [guide](docs/guide.md)\n  ```\n  [roadmap](ROADMAP.md)\n",
            "- step\n\n    ```\n    [guide](docs/guide.md)\n\n    [gone](docs/nope.md)\n    ```\n"
            "- [roadmap](ROADMAP.md)\n",
            "1. step\n   - nested\n\n     ```console\n     [gone](docs/nope.md)\n\n"
            "     [guide](docs/guide.md)\n     ```\n     [roadmap](ROADMAP.md)\n",
            # A closing run may sit up to three columns past its container's
            # content; four or more columns in, it is code.
            "- ```\n      ```\n  [gone](docs/nope.md)\n     ```\n  [roadmap](ROADMAP.md)\n",
        )

    def test_fence_ends_with_its_block_quote_or_list_item(self) -> None:
        # A fenced code block cannot continue lazily: a line outside its
        # container ends the container, the fence with it, and is Markdown.
        self.assert_only_roadmap_links_render(
            "> ```\n> [guide](docs/guide.md)\n[roadmap](ROADMAP.md)\n",
            "> ```\n> [guide](docs/guide.md)\n\n[roadmap](ROADMAP.md)\n",
            ">> ```\n>> [guide](docs/guide.md)\n> [roadmap](ROADMAP.md)\n",
            "- ```\n  [guide](docs/guide.md)\n [roadmap](ROADMAP.md)\n",
            "- step\n\n    ```\n    [guide](docs/guide.md)\n[roadmap](ROADMAP.md)\n",
            # The line that ends the block quote opens a fence of its own.
            "> ```\n> [guide](docs/guide.md)\n```\n[gone](docs/nope.md)\n```\n"
            "[roadmap](ROADMAP.md)\n",
        )

    def test_indented_run_after_paragraph_text_is_not_a_fence(self) -> None:
        # Four or more columns in, a line continues the paragraph above it:
        # the backticks are text, and a link on the next line is a link.
        self.assert_only_roadmap_links_render(
            "text\n    ```\n    [roadmap](ROADMAP.md)\n",
            "text\n\t~~~\n\t[roadmap](ROADMAP.md)\n",
            # After a blank line the same lines are indented code.
            "text\n\n    ```\n    [guide](docs/guide.md)\n\n[roadmap](ROADMAP.md)\n",
            # In a list item they are a fence, with or without a blank line.
            "- step\n    ```\n    [gone](docs/nope.md)\n    ```\n- [roadmap](ROADMAP.md)\n",
        )

    def test_block_quote_inside_a_list_item_holds_a_fence(self) -> None:
        self.assert_only_roadmap_links_render(
            "- > ```\n  > [guide](docs/guide.md) [gone](docs/nope.md)\n  > ```\n"
            "  [roadmap](ROADMAP.md)\n",
            "1. > ~~~\n   > [gone](docs/nope.md)\n   > ~~~\n   > [roadmap](ROADMAP.md)\n",
            # The fence ends with the block quote, and with the list item.
            "- > ```\n  > [guide](docs/guide.md)\n  [roadmap](ROADMAP.md)\n",
            "- > ```\n  > [guide](docs/guide.md)\n[roadmap](ROADMAP.md)\n",
        )

    def test_tabs_indent_a_fence_like_four_columns(self) -> None:
        self.assert_only_roadmap_links_render(
            "- step\n\n\t```\n\t[guide](docs/guide.md)\n\n\t[gone](docs/nope.md)\n\t```\n"
            "- [roadmap](ROADMAP.md)\n",
            # A run left of the item's content is no closer: it ends the item
            # and opens a fence of its own, which runs to the end.
            "See [roadmap](ROADMAP.md).\n\n-   ```\n    [guide](docs/guide.md)\n  ```\n"
            "  [gone](docs/nope.md)\n",
            # At the top level a closer may sit left of its opener.
            "   ```\n[guide](docs/guide.md)\n```\n[roadmap](ROADMAP.md)\n",
        )

    def test_only_a_list_starting_at_one_interrupts_a_paragraph(self) -> None:
        self.assert_only_roadmap_links_render(
            # `2.` continues the paragraph, so the code span crosses the line.
            "text `a\n2. [gone](docs/nope.md)` [roadmap](ROADMAP.md)\n",
            "text `a\n10) [guide](docs/guide.md)` [roadmap](ROADMAP.md)\n",
            # `1.` starts a list: the backticks on each side stay literal.
            "text `a\n1. [roadmap](ROADMAP.md)` b\n",
            # After a blank line, or inside a list, any number starts an item.
            "text `a\n\n2. [roadmap](ROADMAP.md)` b\n",
            "1. one `a\n2. [roadmap](ROADMAP.md)` b\n",
        )

    def test_document_that_is_not_utf8_refuses_without_outputs(self) -> None:
        temporary, source, destination = self.fixture()
        try:
            (source / "README.md").write_bytes(b"# Fixture \xff\n")
            result = self.run_tool(source, destination)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("README.md: document is not valid UTF-8", result.stderr)
            self.assertEqual(list(destination.iterdir()), [])
        finally:
            temporary.cleanup()

    def test_repository_must_be_a_plain_github_https_url(self) -> None:
        form = "repository must be an HTTPS GitHub URL of the form https://github.com/owner/repo"
        part = "repository owner and name may contain only letters, digits, '.', '_' or '-'"
        for repository, message in (
            ("http://github.com/example/spacedeck", form),
            ("https://github.com:443/example/spacedeck", form),
            ("https://github.com:port/example/spacedeck", form),
            ("https://[github.com/example/spacedeck", form),
            ("https://user@github.com/example/spacedeck", form),
            ("https://user:secret@github.com/example/spacedeck", form),
            ("https://github.com/example/spacedeck?tab=readme", form),
            ("https://github.com/example/spacedeck#readme", form),
            ("https://github.com/example", form),
            ("https://github.com/example/spacedeck/tree", form),
            ("https://github.com//spacedeck", form),
            ("https://github.com/example/", form),
            ("https://github.com/exa~mple/spacedeck", part),
            ("https://github.com/example/space~deck", part),
            ("https://github.com/../spacedeck", part),
            ("https://github.com/example/.", part),
        ):
            with self.subTest(repository=repository):
                source, destination = self.staged()
                result = self.run_tool(source, destination, repository)
                self.assert_refused(result, message, destination)

    def test_repository_host_case_and_empty_suffixes_normalize(self) -> None:
        for repository in (
            "https://GitHub.COM/example/spacedeck",
            "https://github.com/example/spacedeck?#",
        ):
            with self.subTest(repository=repository):
                source, destination = self.staged()
                (source / "README.md").write_text("[roadmap](ROADMAP.md)\n", encoding="utf-8")
                result = self.run_tool(source, destination, repository)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    (destination / "README.md").read_text(encoding="utf-8"),
                    f"[roadmap]({REPOSITORY}/blob/{REVISION}/ROADMAP.md)\n",
                )

    def test_directory_arguments_must_resolve_to_directories(self) -> None:
        source, destination = self.staged()
        missing = destination / "missing"
        regular = source / "ROADMAP.md"
        for root, staging, message in (
            (missing, destination, f"--source-root does not resolve: {missing}"),
            (source, missing, f"--destination does not resolve: {missing}"),
            (regular, destination, f"--source-root is not a directory: {regular}"),
            (source, regular, f"--destination is not a directory: {regular}"),
        ):
            with self.subTest(message=message):
                self.assert_refused(self.run_tool(root, staging), message, destination)

    def test_source_documents_must_be_regular_files_below_the_root(self) -> None:
        below = "source document is not a regular file below source root"
        source, destination = self.staged()
        (source / "CHANGELOG.md").unlink()
        self.assert_refused(
            self.run_tool(source, destination), "missing source document: CHANGELOG.md", destination
        )

        source, destination = self.staged()
        outside = source.parent / "outside.md"
        outside.write_text("[roadmap](ROADMAP.md)\n", encoding="utf-8")
        (source / "README.md").unlink()
        (source / "README.md").symlink_to(outside)
        self.assert_refused(self.run_tool(source, destination), f"{below}: README.md", destination)

        source, destination = self.staged()
        (source / "README.md").unlink()
        (source / "README.md").mkdir()
        self.assert_refused(self.run_tool(source, destination), f"{below}: README.md", destination)

    def test_refused_links_name_their_reason(self) -> None:
        empty = "empty link destination is unsupported"
        for readme, message in (
            # Targets must be regular files inside the source root.
            ("[x](docs/nope.md)\n", "relative link target does not exist: 'docs/nope.md'"),
            ("[x](/ROADMAP.md)\n", "relative link has no safe file path: '/ROADMAP.md'"),
            ("[x](%2FROADMAP.md)\n", "relative link has no safe file path: '%2FROADMAP.md'"),
            ("[x](.)\n", "relative link escapes the source root: '.'"),
            ("[x](..)\n", "relative link escapes the source root: '..'"),
            (
                "[x](docs/../../outside.md)\n",
                "relative link escapes the source root: 'docs/../../outside.md'",
            ),
            ("[x](docs)\n", "relative link target is not a regular file: 'docs'"),
            ("[x](docs/out.md)\n", "relative link target escapes the source root: 'docs/out.md'"),
            # Destinations and labels must be well formed.
            ("[x]()\n", empty),
            ("[x](  )\n", empty),
            ("[x](<>)\n", empty),
            ("[x](<ROADMAP.md)\n", "malformed angle link destination"),
            ("[x](ROADMAP.md>)\n", "malformed angle link destination"),
            ("[x](ROADMAP.md\n", "inline link destination crosses a line"),
            ("[x](ROADMAP.md", "unterminated inline link destination"),
            ("[a [b] c](ROADMAP.md)\n", "nested inline link labels are unsupported"),
        ):
            with self.subTest(readme=readme):
                result, destination = self.package_readme(readme)
                self.assert_refused(result, f"README.md: {message}", destination)

    def test_destination_spellings_render_as_source_links(self) -> None:
        base = f"{REPOSITORY}/blob/{REVISION}/"
        for readme, rendered in (
            ("[x](<ROADMAP.md>)\n", f"[x]({base}ROADMAP.md)\n"),
            ("[x](<docs/guide notes.md>)\n", f"[x]({base}docs/guide%20notes.md)\n"),
            ("[x](<https://example.test/a>)\n", "[x](https://example.test/a)\n"),
            ("[x]( ROADMAP.md )\n", f"[x]({base}ROADMAP.md)\n"),
            ("[x](//example.test/a)\n", "[x](//example.test/a)\n"),
            ("[x](?plain=1)\n", "[x](?plain=1)\n"),
            ("[x](ROADMAP.md?plain=1#top)\n", f"[x]({base}ROADMAP.md?plain=1#top)\n"),
            ("[x](docs\\guide.md)\n", f"[x]({base}docs/guide.md)\n"),
            ("[x](ROADMAP.md#a\\(b)\n", f"[x]({base}ROADMAP.md#a\\(b)\n"),
            ("[x](a(b).md)\n", f"[x]({base}a%28b%29.md)\n"),
        ):
            with self.subTest(readme=readme):
                result, destination = self.package_readme(readme)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    (destination / "README.md").read_text(encoding="utf-8"), rendered
                )

    def test_label_brackets_honour_escapes(self) -> None:
        self.assert_only_roadmap_links_render(
            "Empty [] brackets, then [roadmap](ROADMAP.md).\n",
            "See [the \\] roadmap](ROADMAP.md).\n",
            "[roadmap](ROADMAP.md) and an open [label at the end",
        )

    def test_existing_destination_entries_refuse_before_any_write(self) -> None:
        source, destination = self.staged()
        (destination / "README.md").symlink_to(source / "README.md")
        self.assert_refused(
            self.run_tool(source, destination),
            "destination file must not be a symlink: README.md",
            destination,
            ("README.md",),
        )

        source, destination = self.staged()
        (destination / "CHANGELOG.md").symlink_to(destination / "absent.md")
        self.assert_refused(
            self.run_tool(source, destination),
            "destination file must not be a symlink: CHANGELOG.md",
            destination,
            ("CHANGELOG.md",),
        )

        source, destination = self.staged()
        (destination / "CHANGELOG.md").write_text("unrelated\n", encoding="utf-8")
        self.assert_refused(
            self.run_tool(source, destination),
            "destination file already exists: CHANGELOG.md",
            destination,
            ("CHANGELOG.md",),
        )
        self.assertEqual((destination / "CHANGELOG.md").read_text(encoding="utf-8"), "unrelated\n")

        source, destination = self.staged()
        os.link(source / "README.md", destination / "README.md")
        self.assert_refused(
            self.run_tool(source, destination),
            "destination file aliases source document: README.md",
            destination,
            ("README.md",),
        )

    def test_source_documents_render_before_destination_checks(self) -> None:
        source, destination = self.staged()
        (source / "CHANGELOG.md").write_text("[gone](docs/nope.md)\n", encoding="utf-8")
        (destination / "README.md").symlink_to(source / "README.md")
        self.assert_refused(
            self.run_tool(source, destination),
            "CHANGELOG.md: relative link target does not exist: 'docs/nope.md'",
            destination,
            ("README.md",),
        )

    @unittest.skipIf(os.geteuid() == 0, "root reads and writes regardless of file modes")
    def test_unreadable_source_and_unwritable_destination_refuse(self) -> None:
        source, destination = self.staged()
        (source / "CHANGELOG.md").chmod(0)
        self.addCleanup((source / "CHANGELOG.md").chmod, 0o600)
        self.assert_refused(
            self.run_tool(source, destination),
            "cannot read source document: CHANGELOG.md",
            destination,
        )

        source, destination = self.staged()
        destination.chmod(0o500)
        self.addCleanup(destination.chmod, 0o700)
        self.assert_refused(
            self.run_tool(source, destination),
            "cannot write destination document: [Errno 13] Permission denied: "
            f"'{destination.resolve() / 'README.md'}'",
            destination,
        )

    def test_every_option_is_required(self) -> None:
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPT)], check=False, capture_output=True, text=True
        )
        self.assertEqual(result.returncode, 2)
        self.assertTrue(
            result.stderr.endswith(
                ": error: the following arguments are required: "
                "--source-root, --destination, --repository, --revision\n"
            ),
            result.stderr,
        )


if __name__ == "__main__":
    unittest.main()
