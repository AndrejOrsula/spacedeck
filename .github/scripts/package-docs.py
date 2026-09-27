#!/usr/bin/env python3
"""Render the two documentation files included in a release archive.

The release archive contains only ``README.md`` and ``CHANGELOG.md`` from the
source tree.  Simple inline Markdown links in those files are therefore made
absolute links to the immutable source revision on GitHub.  Fragment-only
links and links with an explicit URI scheme stay untouched.

The parser deliberately supports only the inline form ``[label](destination)``
with one balanced destination.  Reference links, images, link titles and
malformed inline links are rejected instead of being silently left pointing at
files that are absent from the archive.
"""

from __future__ import annotations

import argparse
import posixpath
import re
import sys
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit


DOCUMENT_NAMES = ("README.md", "CHANGELOG.md")
REVISION_RE = re.compile(r"[0-9A-Fa-f]{40}\Z")
URI_SCHEME_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")
REPOSITORY_PART_RE = re.compile(r"[A-Za-z0-9_.-]+\Z")
REFERENCE_USE_RE = re.compile(r"(?<!\\)!?\[[^\]\n]+\]\s*\[[^\]\n]*\]")
REFERENCE_DEFINITION_RE = re.compile(r"(?m)^[ \t]{0,3}\[[^\]\n]+\]:")


class PackageDocsError(ValueError):
    """A user-correctable package documentation input error."""


def _display_path(path: Path) -> str:
    """Return a stable path for diagnostics without requiring a cwd."""

    return str(path)


def _inside(root: Path, candidate: Path) -> bool:
    """Return whether *candidate* is rooted below *root*."""

    try:
        candidate.relative_to(root)
    except ValueError:
        return False
    return True


def validate_repository(value: str) -> str:
    """Validate and normalize a GitHub HTTPS repository URL."""

    try:
        parsed = urlsplit(value)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError as exc:
        raise PackageDocsError(
            "repository must be an HTTPS GitHub URL of the form "
            "https://github.com/owner/repo"
        ) from exc
    if (
        parsed.scheme != "https"
        or hostname != "github.com"
        or port is not None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise PackageDocsError(
            "repository must be an HTTPS GitHub URL of the form "
            "https://github.com/owner/repo"
        )

    parts = parsed.path.split("/")
    if len(parts) != 3 or not parts[1] or not parts[2]:
        raise PackageDocsError(
            "repository must be an HTTPS GitHub URL of the form "
            "https://github.com/owner/repo"
        )
    owner, repository = parts[1:]
    if (
        owner in {".", ".."}
        or repository in {".", ".."}
        or not REPOSITORY_PART_RE.fullmatch(owner)
        or not REPOSITORY_PART_RE.fullmatch(repository)
    ):
        raise PackageDocsError(
            "repository owner and name may contain only letters, digits, "
            "'.', '_' or '-'"
        )
    return f"https://github.com/{owner}/{repository}"


def validate_revision(value: str) -> str:
    """Require a complete SHA-1 object name for immutable links."""

    if not REVISION_RE.fullmatch(value):
        raise PackageDocsError("revision must be exactly 40 hexadecimal characters")
    return value


def existing_directory(value: str, option: str) -> Path:
    """Resolve an existing directory argument."""

    try:
        path = Path(value)
    except (TypeError, ValueError) as exc:
        raise PackageDocsError(f"{option} does not resolve: {value}") from exc
    try:
        resolved = path.resolve(strict=True)
    except (OSError, ValueError) as exc:
        raise PackageDocsError(f"{option} does not resolve: {_display_path(path)}") from exc
    if not resolved.is_dir():
        raise PackageDocsError(f"{option} is not a directory: {_display_path(path)}")
    return resolved


def _source_file(source_root: Path, name: str) -> Path:
    """Resolve a source document while rejecting an escaping symlink."""

    path = source_root / name
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise PackageDocsError(f"missing source document: {name}") from exc
    if not resolved.is_file() or not _inside(source_root, resolved):
        raise PackageDocsError(f"source document is not a regular file below source root: {name}")
    return resolved


def _split_destination(destination: str) -> tuple[str, str, str]:
    """Return path, query and fragment while preserving their source spelling."""

    before_fragment, separator, fragment = destination.partition("#")
    fragment_suffix = f"#{fragment}" if separator else ""
    before_query, query_separator, query = before_fragment.partition("?")
    query_suffix = f"?{query}" if query_separator else ""
    return before_query, query_suffix, fragment_suffix


def _normalized_relative_path(raw_path: str) -> str:
    """Normalize a URL path for filesystem validation and GitHub rendering."""

    decoded = unquote(raw_path).replace("\\", "/")
    if not decoded or decoded.startswith("/"):
        raise PackageDocsError(f"relative link has no safe file path: {raw_path!r}")
    normalized = posixpath.normpath(decoded)
    if normalized in ("", ".") or normalized == ".." or normalized.startswith("../"):
        raise PackageDocsError(f"relative link escapes the source root: {raw_path!r}")
    return normalized


def _validate_target(source_root: Path, raw_path: str, source_name: str) -> str:
    """Validate a relative target and return its normalized repository path."""

    try:
        normalized = _normalized_relative_path(raw_path)
    except PackageDocsError as exc:
        raise PackageDocsError(f"{source_name}: {exc}") from exc
    target = source_root.joinpath(*normalized.split("/"))
    try:
        resolved = target.resolve(strict=True)
    except (OSError, ValueError) as exc:
        raise PackageDocsError(
            f"{source_name}: relative link target does not exist: {raw_path!r}"
        ) from exc
    if not _inside(source_root, resolved):
        raise PackageDocsError(
            f"{source_name}: relative link target escapes the source root: {raw_path!r}"
        )
    if not resolved.is_file():
        raise PackageDocsError(
            f"{source_name}: relative link target is not a regular file: {raw_path!r}"
        )
    return normalized


def _render_destination(
    destination: str, source_root: Path, source_name: str, repository: str, revision: str
) -> str:
    """Render one supported Markdown destination."""

    stripped = destination.strip()
    if not stripped:
        raise PackageDocsError(f"{source_name}: empty link destination is unsupported")
    if stripped.startswith("<") or stripped.endswith(">"):
        if not (stripped.startswith("<") and stripped.endswith(">")):
            raise PackageDocsError(f"{source_name}: malformed angle link destination")
        stripped = stripped[1:-1]
        if not stripped:
            raise PackageDocsError(f"{source_name}: empty link destination is unsupported")

    # URI schemes and protocol-relative URLs are already independent of the
    # source tree.  Keep their spelling, including any fragment.
    if stripped.startswith("//") or URI_SCHEME_RE.match(stripped):
        return stripped

    path, query, fragment = _split_destination(stripped)
    # A fragment-only (or query-only) destination refers to the current
    # document.  It must remain local because the packaged copy has its own
    # anchors.
    if not path:
        return stripped

    normalized = _validate_target(source_root, path, source_name)
    encoded_path = quote(normalized, safe="/-._~")
    return f"{repository}/blob/{revision}/{encoded_path}{query}{fragment}"


def _find_closing_bracket(text: str, start: int) -> int | None:
    """Find a simple, unescaped closing label bracket."""

    escaped = False
    for index in range(start + 1, len(text)):
        char = text[index]
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == "\n":
            return None
        elif char == "]":
            return index
    return None


def _find_closing_parenthesis(text: str, start: int, source_name: str) -> int:
    """Find a balanced inline destination terminator."""

    depth = 0
    escaped = False
    for index in range(start, len(text)):
        char = text[index]
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == "\n":
            raise PackageDocsError(f"{source_name}: inline link destination crosses a line")
        elif char == "(":
            depth += 1
        elif char == ")":
            if depth == 0:
                return index
            depth -= 1
    raise PackageDocsError(f"{source_name}: unterminated inline link destination")


def _render_document(
    data: bytes, source_root: Path, source_name: str, repository: str, revision: str
) -> bytes:
    """Render supported links, retaining every non-destination byte."""

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PackageDocsError(f"{source_name}: document is not valid UTF-8") from exc
    if REFERENCE_DEFINITION_RE.search(text) or REFERENCE_USE_RE.search(text):
        raise PackageDocsError(f"{source_name}: reference links are unsupported")

    output: list[str] = []
    cursor = 0
    index = 0
    while index < len(text):
        if text[index] != "[":
            index += 1
            continue

        if index > 0 and text[index - 1] == "!":
            close = _find_closing_bracket(text, index)
            if close is not None and close + 1 < len(text) and text[close + 1] == "(":
                raise PackageDocsError(f"{source_name}: image links are unsupported")
            index += 1
            continue

        close = _find_closing_bracket(text, index)
        if close is None:
            index += 1
            continue
        if "[" in text[index + 1 : close]:
            raise PackageDocsError(f"{source_name}: nested inline link labels are unsupported")
        if close + 1 >= len(text) or text[close + 1] != "(":
            # Reference-style links are intentionally outside this helper's
            # small production scope.  Refuse only an actual second bracket;
            # ordinary prose such as a heading ``[Unreleased]`` is fine.
            if close + 2 < len(text) and text[close + 1] == "[":
                reference_close = text.find("]", close + 2)
                if reference_close != -1:
                    raise PackageDocsError(f"{source_name}: reference links are unsupported")
            index += 1
            continue

        end = _find_closing_parenthesis(text, close + 2, source_name)
        destination = text[close + 2 : end]
        # A quoted title is a separate Markdown feature.  Reject it explicitly
        # so it cannot be mistaken for a filename that happens to be missing.
        stripped = destination.strip()
        if re.search(r"\s+(?:\"[^\"]*\"|'[^']*'|\([^)]*\))\s*\Z", stripped):
            raise PackageDocsError(f"{source_name}: link titles are unsupported")
        rendered = _render_destination(
            destination, source_root, source_name, repository, revision
        )
        output.append(text[cursor : close + 2])
        output.append(rendered)
        output.append(")")
        cursor = end + 1
        index = end

    output.append(text[cursor:])
    try:
        return "".join(output).encode("utf-8")
    except UnicodeEncodeError as exc:  # defensive; decode above was strict
        raise PackageDocsError(f"{source_name}: cannot encode rendered document") from exc


def package_documents(
    source_root: Path, destination: Path, repository: str, revision: str
) -> None:
    """Read, render and write exactly the two package documentation files."""

    if source_root == destination:
        raise PackageDocsError("destination must differ from source root")

    rendered: dict[str, bytes] = {}
    source_paths: dict[str, Path] = {}
    for name in DOCUMENT_NAMES:
        source_path = _source_file(source_root, name)
        source_paths[name] = source_path
        try:
            source_bytes = source_path.read_bytes()
        except OSError as exc:
            raise PackageDocsError(f"cannot read source document: {name}") from exc
        rendered[name] = _render_document(
            source_bytes, source_root, name, repository, revision
        )

    # Validate existing destination entries before writing.  A symlink there
    # must not redirect a package copy back into the source tree.  Compare
    # against every source document: a cross-name hardlink is still an alias
    # that would mutate the source bytes.
    for name in DOCUMENT_NAMES:
        output_path = destination / name
        if output_path.is_symlink():
            raise PackageDocsError(f"destination file must not be a symlink: {name}")
        if output_path.exists():
            if not output_path.is_file():
                raise PackageDocsError(f"destination file must be a regular file: {name}")
            try:
                same_source = any(
                    output_path.samefile(source_path) for source_path in source_paths.values()
                )
            except OSError as exc:
                raise PackageDocsError(f"cannot inspect destination file: {name}") from exc
            if same_source:
                raise PackageDocsError(f"destination file aliases source document: {name}")
            # Even an unrelated regular file can be hardlinked to another
            # source file. A package render only creates new files.
            raise PackageDocsError(f"destination file already exists: {name}")

    try:
        for name, data in rendered.items():
            # Exclusive creation also prevents a file/symlink installed after
            # validation from redirecting the write into source data.
            with (destination / name).open("xb") as output:
                output.write(data)
    except OSError as exc:
        raise PackageDocsError(f"cannot write destination document: {exc}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Render README.md and CHANGELOG.md for a release staging directory."
    )
    parser.add_argument("--source-root", required=True, help="repository source root")
    parser.add_argument("--destination", required=True, help="existing staging directory")
    parser.add_argument("--repository", required=True, help="HTTPS GitHub repository URL")
    parser.add_argument("--revision", required=True, help="full 40-character source revision")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        source_root = existing_directory(args.source_root, "--source-root")
        destination = existing_directory(args.destination, "--destination")
        repository = validate_repository(args.repository)
        revision = validate_revision(args.revision)
        package_documents(source_root, destination, repository, revision)
    except PackageDocsError as exc:
        print(f"package-docs: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
