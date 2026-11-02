#!/usr/bin/env python3
"""Render the two documentation files included in a release archive.

The release archive contains only ``README.md`` and ``CHANGELOG.md`` from the
source tree.  Simple inline Markdown links in those files are therefore made
absolute links to the immutable source revision on GitHub.  Fragment-only
links and links with an explicit URI scheme stay untouched.

The parser deliberately supports only the inline form ``[label](destination)``
with one balanced destination.  Reference links, images, link titles and
malformed inline links are rejected instead of being silently left pointing at
files that are absent from the archive.  Inline code spans and fenced code
blocks are copied verbatim and never scanned for links.
"""

from __future__ import annotations

import argparse
import posixpath
import re
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple
from urllib.parse import quote, unquote, urlsplit


DOCUMENT_NAMES = ("README.md", "CHANGELOG.md")
REVISION_RE = re.compile(r"[0-9A-Fa-f]{40}\Z")
URI_SCHEME_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:")
REPOSITORY_PART_RE = re.compile(r"[A-Za-z0-9_.-]+\Z")
REPOSITORY_FORM = (
    "repository must be an HTTPS GitHub URL of the form https://github.com/owner/repo"
)
REFERENCE_USE_RE = re.compile(r"(?<!\\)!?\[[^\]\n]+\]\s*\[[^\]\n]*\]")
REFERENCE_DEFINITION_RE = re.compile(r"(?m)^[ \t]{0,3}\[[^\]\n]+\]:")
LINE_RE = re.compile(r"[^\n]*\n|[^\n]+")
# A fence may open inside block quotes and list items, after their markers.
FENCE_OPEN_RE = re.compile(
    r"(?P<quotes>(?: {0,3}> ?)*)(?P<items>(?: {0,3}(?:[-+*]|\d{1,9}[.)]) {1,4})*)"
    r"(?P<indent> *)(?P<run>`{3,}|~{3,})(?P<info>[^\n]*)"
)
QUOTE_MARKER_RE = re.compile(r" {0,3}> ?")
FENCE_CLOSE_RE = re.compile(r"(?:`{3,}|~{3,})[ \t]*\r?\n?")
# A blank line, list item, heading or block quote starts a new block, and no
# code span continues across a block boundary.
BLOCK_BREAK_RE = re.compile(r"[ \t]*(?:(?:[-+*]|\d{1,9}[.)]|#{1,6})(?=\s|\Z)|>|\s*\Z)")
CODE_TOKEN_RE = re.compile(r"\\[\s\S]|`+")
BACKTICK_RUN_RE = re.compile(r"`+")
CODE_CHARACTER_RE = re.compile(r"[^\n]")
LINK_TITLE_RE = re.compile(r"\s+(?:\"[^\"]*\"|'[^']*'|\([^)]*\))\s*\Z")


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


def _repository_path(value: str) -> str:
    """Return the path of an HTTPS github.com URL that carries nothing else."""

    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as exc:
        raise PackageDocsError(REPOSITORY_FORM) from exc
    # urlsplit reports a password only together with a username.
    shape = (parsed.scheme, parsed.hostname, port, parsed.username, parsed.query, parsed.fragment)
    if shape != ("https", "github.com", None, None, "", ""):
        raise PackageDocsError(REPOSITORY_FORM)
    return parsed.path


def _repository_part(part: str) -> bool:
    """Return whether *part* is a usable GitHub owner or repository name."""

    return part not in {".", ".."} and REPOSITORY_PART_RE.fullmatch(part) is not None


def validate_repository(value: str) -> str:
    """Validate and normalize a GitHub HTTPS repository URL."""

    parts = _repository_path(value).split("/")
    if len(parts) != 3 or not parts[1] or not parts[2]:
        raise PackageDocsError(REPOSITORY_FORM)
    owner, repository = parts[1:]
    if not (_repository_part(owner) and _repository_part(repository)):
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


def _unwrap_destination(destination: str, source_name: str) -> str:
    """Return a destination without surrounding space or angle brackets."""

    stripped = destination.strip()
    if stripped.startswith("<") or stripped.endswith(">"):
        if not (stripped.startswith("<") and stripped.endswith(">")):
            raise PackageDocsError(f"{source_name}: malformed angle link destination")
        stripped = stripped[1:-1]
    if not stripped:
        raise PackageDocsError(f"{source_name}: empty link destination is unsupported")
    return stripped


def _render_destination(
    destination: str, source_root: Path, source_name: str, repository: str, revision: str
) -> str:
    """Render one supported Markdown destination."""

    stripped = _unwrap_destination(destination, source_name)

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


class _Fence(NamedTuple):
    """An open fenced code block and the containers it sits in."""

    marker: str  # the opening backtick or tilde run
    depth: int  # block-quote markers before it
    column: int  # indentation each non-blank line of its list item needs


def _fence_at(line: str) -> _Fence | None:
    """Return the fenced code block that *line* opens, if any."""

    match = FENCE_OPEN_RE.match(line)
    if match is None or (match["run"].startswith("`") and "`" in match["info"]):
        return None
    indent = len(match["items"]) + len(match["indent"])
    # Up to three spaces without a list marker keep the top-level rule: the
    # fence ends only at its closing run or with its block quotes.  A deeper
    # fence sits in a list item whose content column is not tracked here; the
    # fence's own indentation stands in for it.
    column = indent if match["items"] or indent > 3 else 0
    return _Fence(match["run"], match["quotes"].count(">"), column)


def _strip_quotes(line: str, depth: int) -> str | None:
    """Return *line* after *depth* block-quote markers, or None with fewer."""

    position = 0
    for _ in range(depth):
        marker = QUOTE_MARKER_RE.match(line, position)
        if marker is None:
            return None
        position = marker.end()
    return line[position:]


def _fence_end(line: re.Match[str], fence: _Fence) -> int | None:
    """Return where *fence* ends at *line*, or None when *line* is its code.

    A closing run ends the fence after *line*.  A fence cannot continue
    lazily, so a line outside its block quotes or list item ends it, and its
    container, before *line*.
    """

    rest = _strip_quotes(line.group(), fence.depth)
    if rest is None:
        return line.start()
    content = rest.lstrip(" ")
    indent = len(rest) - len(content)
    if not content.strip():
        return None
    if indent < fence.column:
        return line.start()
    if (
        indent - fence.column <= 3
        and content.startswith(fence.marker)
        and FENCE_CLOSE_RE.fullmatch(content)
    ):
        return line.end()
    return None


def _blocks(text: str) -> Iterator[tuple[int, int, bool]]:
    """Partition *text* into ``(start, end, is_fence)`` blocks.

    A fence opens with three or more backticks or tildes, after any block
    quote and list item markers, and closes at a run of the same character at
    least as long, at the end of its containers, or at the end of the
    document.  Other text is split at block breaks.
    """

    start = 0
    fence: _Fence | None = None
    for line in LINE_RE.finditer(text):
        if fence is not None:
            end = _fence_end(line, fence)
            if end is None:
                continue
            yield start, end, True
            start, fence = end, None
            if end == line.end():
                continue
        fence = _fence_at(line.group())
        if fence is not None or BLOCK_BREAK_RE.match(line.group()):
            yield start, line.start(), False
            start = line.start()
    yield start, len(text), fence is not None


def _backtick_closer(text: str, start: int, end: int, length: int) -> int | None:
    """Return the end of the first backtick run of exactly *length*."""

    for run in BACKTICK_RUN_RE.finditer(text, start, end):
        if len(run.group()) == length:
            return run.end()
    return None


def _code_spans(text: str, start: int, end: int) -> Iterator[tuple[int, int]]:
    """Yield the code spans of one block of inline text.

    An unescaped backtick run opens a span closed by the next run of equal
    length; without one, the run is literal text.
    """

    position = start
    while (token := CODE_TOKEN_RE.search(text, position, end)) is not None:
        position = token.end()
        if token.group()[0] == "`":
            closer = _backtick_closer(text, position, end, len(token.group()))
            if closer is not None:
                yield token.start(), closer
                position = closer


def _code_ranges(text: str) -> Iterator[tuple[int, int]]:
    """Yield the ascending ranges of fenced code blocks and code spans."""

    for start, end, is_fence in _blocks(text):
        if is_fence:
            yield start, end
        else:
            yield from _code_spans(text, start, end)


def _mask_code(text: str) -> str:
    """Return *text* with code replaced by ``x``, keeping offsets and newlines."""

    pieces: list[str] = []
    cursor = 0
    for start, end in _code_ranges(text):
        pieces.append(text[cursor:start])
        pieces.append(CODE_CHARACTER_RE.sub("x", text[start:end]))
        cursor = end
    pieces.append(text[cursor:])
    return "".join(pieces)


def _reject_reference_suffix(text: str, close: int, source_name: str) -> None:
    """Refuse a label at *close* that a second bracketed label follows."""

    # Reference-style links are intentionally outside this helper's small
    # production scope.  Refuse only an actual second bracket; ordinary prose
    # such as a heading ``[Unreleased]`` is fine.
    if text.startswith("[", close + 1) and text.find("]", close + 2) != -1:
        raise PackageDocsError(f"{source_name}: reference links are unsupported")


def _inline_link_at(text: str, index: int, source_name: str) -> tuple[int, int] | None:
    """Return ``(close, end)`` for the inline link whose ``[`` is at *index*.

    ``close`` is the label's ``]`` and ``end`` the destination's ``)``.  Text
    that is not an inline link answers ``None``; unsupported forms raise.
    """

    close = _find_closing_bracket(text, index)
    if index > 0 and text[index - 1] == "!":
        if close is not None and text.startswith("(", close + 1):
            raise PackageDocsError(f"{source_name}: image links are unsupported")
        return None
    if close is None:
        return None
    if "[" in text[index + 1 : close]:
        raise PackageDocsError(f"{source_name}: nested inline link labels are unsupported")
    if not text.startswith("(", close + 1):
        _reject_reference_suffix(text, close, source_name)
        return None
    return close, _find_closing_parenthesis(text, close + 2, source_name)


def _inline_links(text: str, source_name: str) -> Iterator[tuple[int, int]]:
    """Yield ``(close, end)`` for each inline link, in document order."""

    index = text.find("[")
    while index != -1:
        link = _inline_link_at(text, index, source_name)
        if link is not None:
            yield link
            index = link[1]
        index = text.find("[", index + 1)


def _reject_link_title(destination: str, source_name: str) -> None:
    """Refuse a destination that carries a link title."""

    # A quoted title is a separate Markdown feature.  Reject it explicitly so
    # it cannot be mistaken for a filename that happens to be missing.
    if LINK_TITLE_RE.search(destination.strip()):
        raise PackageDocsError(f"{source_name}: link titles are unsupported")


def _decode_document(data: bytes, source_name: str) -> str:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PackageDocsError(f"{source_name}: document is not valid UTF-8") from exc


def _encode_document(text: str, source_name: str) -> bytes:
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError as exc:  # defensive; decode above was strict
        raise PackageDocsError(f"{source_name}: cannot encode rendered document") from exc


def _render_document(
    data: bytes, source_root: Path, source_name: str, repository: str, revision: str
) -> bytes:
    """Render supported links, retaining every non-destination byte."""

    original = _decode_document(data, source_name)
    # Scan a same-length copy with code masked; copy output from the original.
    text = _mask_code(original)
    if REFERENCE_DEFINITION_RE.search(text) or REFERENCE_USE_RE.search(text):
        raise PackageDocsError(f"{source_name}: reference links are unsupported")

    output: list[str] = []
    cursor = 0
    for close, end in _inline_links(text, source_name):
        destination = original[close + 2 : end]
        _reject_link_title(destination, source_name)
        output.append(original[cursor : close + 2])
        output.append(
            _render_destination(destination, source_root, source_name, repository, revision)
        )
        output.append(")")
        cursor = end + 1
    output.append(original[cursor:])
    return _encode_document("".join(output), source_name)


def _render_sources(
    source_root: Path, repository: str, revision: str
) -> tuple[dict[str, bytes], list[Path]]:
    """Return each rendered document and the source paths read for them."""

    rendered: dict[str, bytes] = {}
    source_paths: list[Path] = []
    for name in DOCUMENT_NAMES:
        source_path = _source_file(source_root, name)
        source_paths.append(source_path)
        try:
            source_bytes = source_path.read_bytes()
        except OSError as exc:
            raise PackageDocsError(f"cannot read source document: {name}") from exc
        rendered[name] = _render_document(
            source_bytes, source_root, name, repository, revision
        )
    return rendered, source_paths


def _check_destination(output_path: Path, name: str, source_paths: list[Path]) -> None:
    """Refuse any existing entry at *output_path* before anything is written.

    A symlink there must not redirect a package copy back into the source
    tree.  Compare against every source document: a cross-name hardlink is
    still an alias that would mutate the source bytes.
    """

    if output_path.is_symlink():
        raise PackageDocsError(f"destination file must not be a symlink: {name}")
    if not output_path.exists():
        return
    if not output_path.is_file():
        raise PackageDocsError(f"destination file must be a regular file: {name}")
    try:
        same_source = any(output_path.samefile(source_path) for source_path in source_paths)
    except OSError as exc:
        raise PackageDocsError(f"cannot inspect destination file: {name}") from exc
    if same_source:
        raise PackageDocsError(f"destination file aliases source document: {name}")
    # Even an unrelated regular file can be hardlinked to another source
    # file. A package render only creates new files.
    raise PackageDocsError(f"destination file already exists: {name}")


def _write_documents(destination: Path, rendered: dict[str, bytes]) -> None:
    """Create each rendered document below *destination*."""

    try:
        for name, data in rendered.items():
            # Exclusive creation also prevents a file/symlink installed after
            # validation from redirecting the write into source data.
            with (destination / name).open("xb") as output:
                output.write(data)
    except OSError as exc:
        raise PackageDocsError(f"cannot write destination document: {exc}") from exc


def package_documents(
    source_root: Path, destination: Path, repository: str, revision: str
) -> None:
    """Read, render and write exactly the two package documentation files."""

    if source_root == destination:
        raise PackageDocsError("destination must differ from source root")
    rendered, source_paths = _render_sources(source_root, repository, revision)
    for name in DOCUMENT_NAMES:
        _check_destination(destination / name, name, source_paths)
    _write_documents(destination, rendered)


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
