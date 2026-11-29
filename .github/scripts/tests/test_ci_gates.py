#!/usr/bin/env python3
"""Check private CI directories and pinned browser downloads."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "ci-gates.sh"


FAKE_CARGO = r'''#!/usr/bin/env bash
set -u

printf 'call=%s\n' "$*" >> "$FAKE_CARGO_LOG"
if [[ "${FAKE_CARGO_FAIL_HTTP_FEATURE:-0}" == 1 && \
      "$*" == "check -p spacedeck_server --lib --locked --no-default-features --features http" ]]; then
    exit 42
fi

workspace_test=0
if [[ "${1-}" == "test" ]]; then
    for argument in "$@"; do
        if [[ "$argument" == "--workspace" ]]; then
            workspace_test=1
            break
        fi
    done
fi

if (( workspace_test )); then
    tmp_mode=missing
    if [[ -d "${TMPDIR:-}" ]]; then
        tmp_mode="$(stat -c '%a' -- "$TMPDIR")"
    fi
    printf 'args=%s|TMPDIR=%s|TMPDIR_MODE=%s|HOME=%s|CARGO_HOME=%s|RUSTUP_HOME=%s|CARGO_TARGET_DIR=%s|RUSTUP_TOOLCHAIN=%s|XDG_CONFIG_HOME=%s|XDG_CACHE_HOME=%s|XDG_STATE_HOME=%s|XDG_DATA_HOME=%s|XDG_RUNTIME_DIR=%s|XDG_CONFIG_DIRS=%s|XDG_DATA_DIRS=%s|SPACEDECK_CI_ROOT=%s|NPM_CONFIG_CACHE=%s|SCCACHE_DIR=%s|RUSTC_WRAPPER=%s|RUSTC_WORKSPACE_WRAPPER=%s|RUSTFLAGS=%s\n' \
        "$*" "${TMPDIR-<absent>}" "$tmp_mode" "${HOME-<absent>}" \
        "${CARGO_HOME-<absent>}" "${RUSTUP_HOME-<absent>}" \
        "${CARGO_TARGET_DIR-<absent>}" "${RUSTUP_TOOLCHAIN-<absent>}" \
        "${XDG_CONFIG_HOME-<absent>}" "${XDG_CACHE_HOME-<absent>}" \
        "${XDG_STATE_HOME-<absent>}" "${XDG_DATA_HOME-<absent>}" \
        "${XDG_RUNTIME_DIR-<absent>}" "${XDG_CONFIG_DIRS-<absent>}" \
        "${XDG_DATA_DIRS-<absent>}" "${SPACEDECK_CI_ROOT-<absent>}" \
        "${NPM_CONFIG_CACHE-<absent>}" "${SCCACHE_DIR-<absent>}" \
        "${RUSTC_WRAPPER-<absent>}" "${RUSTC_WORKSPACE_WRAPPER-<absent>}" \
        "${RUSTFLAGS-<absent>}" >> "$FAKE_CARGO_LOG"
    if [[ -z "${TMPDIR:-}" || ! -d "$TMPDIR" ]]; then
        printf 'workspace test did not receive an existing TMPDIR\n' >&2
        exit 91
    fi
    printf 'owned-marker\n' > "$TMPDIR/fake-cargo-marker"
    if [[ "${FAKE_CARGO_DIRTY_WORKTREE:-0}" == 1 ]]; then
        printf 'test output\n' > "$PWD/test-output-from-cargo"
    fi
    if [[ "${FAKE_CARGO_FAIL:-0}" == 1 ]]; then
        exit 37
    fi
fi
# Leave a helper running in its own session inside the test browser directory.
if [[ "$*" == "test -p spacedeck_cockpit "* && -n "${FAKE_CARGO_LEFTOVER:-}" ]]; then
    leftover="$(dirname -- "$GECKODRIVER")/firefox/gfxtest"
    cp /bin/sleep "$leftover"
    setsid "$leftover" 300 < /dev/null > /dev/null 2>&1 &
    pid=$!
    # Wait for setsid to exec the copy, so the cleanup scan can recognize it.
    for _ in $(seq 200); do
        [[ "$(readlink "/proc/$pid/exe" 2>/dev/null)" == "$leftover" ]] && break
        sleep 0.01
    done
    printf '%s\n' "$pid" > "$FAKE_CARGO_LEFTOVER"
fi

exit 0
'''


def version_stub(report: str) -> str:
    """A tool that prints `report` for `--version` and otherwise does nothing."""
    return (
        "#!/usr/bin/env bash\n"
        'if [[ "${1-}" == "--version" ]]; then\n'
        f"    printf '%s\\n' {shlex.quote(report)}\n"
        "fi\n"
    )


def write_stubs(directory: Path, stubs: dict[str, str]) -> None:
    for name, body in stubs.items():
        stub = directory / name
        stub.write_text(body, encoding="utf-8")
        stub.chmod(0o755)


FAKE_GIT = r'''#!/usr/bin/env bash
printf 'git-call=%s\n' "$*" >> "$FAKE_CARGO_LOG"
case "$*" in
    "hash-object -t tree /dev/null") printf '4b825dc642cb6eb9a060e54bf8d69288fbee4904\n' ;;
    "diff --check 4b825dc642cb6eb9a060e54bf8d69288fbee4904") ;;
    # The worktree check needs the fixture repository's real status.
    "status --porcelain --untracked-files=all") exec "$FAKE_REAL_GIT" "$@" ;;
    *)
        printf 'unexpected git invocation: %s\n' "$*" >&2
        exit 93
        ;;
esac
'''


FAKE_RUSTUP = r'''#!/usr/bin/env bash
set -euo pipefail
if [[ "$*" == "which cargo" ]]; then
    printf '%s\n' "$FAKE_TOOLCHAIN_CARGO"
else
    printf 'unexpected rustup invocation: %s\n' "$*" >&2
    exit 92
fi
'''


FAKE_RM = r'''#!/usr/bin/env bash
if [[ "${FAKE_RM_FAIL:-0}" == 1 ]]; then
    printf '%s\n' "$*" >> "$FAKE_RM_LOG"
    exit 73
fi
exec /bin/rm "$@"
'''


FAKE_MKTEMP = r'''#!/usr/bin/env bash
if [[ "${FAKE_MKTEMP_FAIL_SHORT:-0}" == 1 && "$*" == "-d /tmp/sdci.XXXXXX" ]]; then
    exit 74
fi
created="$(/usr/bin/mktemp "$@")" || exit "$?"
printf '%s\n' "$created" >> "$FAKE_MKTEMP_LOG"
printf '%s\n' "$created"
'''


FAKE_UNAME = r'''#!/usr/bin/env bash
if [[ "$*" == "-m" ]]; then
    printf '%s\n' "$FAKE_UNAME_MACHINE"
else
    exec /bin/uname "$@"
fi
'''


# Record the final argument (the URL) and serve bytes with the wrong checksum.
FAKE_CURL = r'''#!/usr/bin/env bash
set -euo pipefail
output=
while (( $# > 1 )); do
    [[ "$1" == --output ]] && output="$2"
    shift
done
printf '%s\t%s\n' "$1" "$output" >> "$FAKE_CURL_LOG"
printf 'not a pinned browser archive\n' > "$output"
'''


# Record the checksum request. Some tests accept all archives to reach later downloads.
FAKE_SHA256SUM = r'''#!/usr/bin/env bash
check="$(cat)"
printf '%s\n' "$check" >> "$FAKE_SHA256SUM_LOG"
if [[ "${FAKE_SHA256SUM_ACCEPT:-0}" == 1 ]]; then
    exit 0
fi
exec /usr/bin/sha256sum "$@" <<< "$check"
'''


# Stand in for `tar -x?f <archive> -C <directory>` with executables that report the pinned versions.
FAKE_TAR = r'''#!/usr/bin/env bash
set -euo pipefail
archive="$2"
directory="$4"
case "${archive##*/}" in
    firefox-*)
        mkdir -p "$directory/firefox"
        printf '#!/usr/bin/env bash\necho "Mozilla Firefox 161.0"\n' > "$directory/firefox/firefox"
        chmod +x "$directory/firefox/firefox"
        ;;
    *)
        printf '#!/usr/bin/env bash\necho "geckodriver 0.37.1 (fixture)"\n' > "$directory/geckodriver"
        chmod +x "$directory/geckodriver"
        ;;
esac
'''


def running(pid: int) -> bool:
    """Whether `pid` is a live process, a zombie not counting."""
    try:
        fields = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return False
    return fields.rsplit(")", 1)[1].split()[0] != "Z"


# Expected downloads by architecture, Firefox first, then geckodriver.
BROWSER_PINS = {
    "x86_64": (
        (
            "https://ftp.mozilla.org/pub/firefox/releases/161.0/linux-x86_64/en-US/firefox-161.0.tar.xz",
            "3e9b1e5132d7b53b1ad968c7300281e90e6a0ef57d0656b1516202d686d25733",
        ),
        (
            "https://github.com/mozilla/geckodriver/releases/download/v0.37.1/geckodriver-v0.37.1-linux64.tar.gz",
            "e815130ea95983e162ae91843b48d3a3ce991735635fce83a647afde21e09f7e",
        ),
    ),
    "aarch64": (
        (
            "https://ftp.mozilla.org/pub/firefox/releases/161.0/linux-aarch64/en-US/firefox-161.0.tar.xz",
            "b3c2992292efc4a2f7ab6abe2de0ba6e15a482d41813e469c255a2528cacf10a",
        ),
        (
            "https://github.com/mozilla/geckodriver/releases/download/v0.37.1/geckodriver-v0.37.1-linux-aarch64.tar.gz",
            "8fd90b951422fbad5b56539fb344dff66eb3f986d615d8d6fde9f1f62dad610c",
        ),
    ),
}


class CiGatesTests(unittest.TestCase):
    def test_server_features_compile_in_isolation_and_failure_stops_gate(self) -> None:
        for fail_http in (False, True):
            with self.subTest(fail_http=fail_http):
                temporary, root, environment = self.fixture()
                try:
                    environment["FAKE_CARGO_FAIL_HTTP_FEATURE"] = "1" if fail_http else "0"
                    result = self.run_gate(root, environment)
                    self.assertEqual(result.returncode, 42 if fail_http else 0, result.stderr)
                    calls = Path(environment["FAKE_CARGO_LOG"]).read_text().splitlines()
                    prefix = "call=check -p spacedeck_server --lib --locked"
                    self.assertIn(prefix + " --no-default-features", calls)
                    self.assertIn(prefix + " --no-default-features --features http", calls)
                    if fail_http:
                        self.assertFalse(any(line.startswith("call=clippy") for line in calls))
                        self.assertFalse(any(line.startswith("call=test --workspace") for line in calls))
                    else:
                        self.assertEqual(
                            [line for line in calls if line.startswith(prefix)],
                            [prefix + " --no-default-features"]
                            + [prefix + " --no-default-features --features " + features
                               for features in ("mcp", "http", "mcp,http", "mcp-http")]
                            + [prefix],
                        )
                        self.assertIn("call=audit --deny warnings", calls)
                        self.assertIn("call=machete", calls)
                        self.assertIn("call=deny --locked --all-features check", calls)
                        self.assertNotIn("call=deny --all-features check", calls)
                        self.assertIn("git-call=diff --check 4b825dc642cb6eb9a060e54bf8d69288fbee4904", calls)
                        self.assertNotIn("git-call=diff --check", calls)
                        self.assertIn("cargo-audit: 0.23.0", result.stdout)
                        self.assertIn("cargo-machete: 0.9.2", result.stdout)
                finally:
                    self.cleanup_fixture(temporary, root)

    def fixture(
        self, below: str = ""
    ) -> tuple[tempfile.TemporaryDirectory[str], Path, dict[str, str]]:
        """A fake checkout; `below` nests it under that path of the temporary root."""
        temporary = tempfile.TemporaryDirectory(prefix="spacedeck-ci-case-", dir="/tmp")
        root = Path(temporary.name) / below
        script = root / ".github" / "scripts" / "ci-gates.sh"
        (root / ".github" / "scripts" / "tests").mkdir(parents=True)
        # Python 3.12 on the ARM64 runners exits 5 if discovery finds no tests.
        (root / ".github" / "scripts" / "tests" / "test_fixture.py").write_text(
            "import unittest\n\n\n"
            "class Fixture(unittest.TestCase):\n"
            "    def test_runs(self) -> None:\n"
            "        pass\n",
            encoding="utf-8",
        )
        shutil.copy2(SCRIPT, script)
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        real_git = shutil.which("git")
        if real_git is None:
            self.fail("the worktree check needs git")
        subprocess.run([real_git, "init", "--quiet"], cwd=root, check=True)
        subprocess.run([real_git, "add", "--all"], cwd=root, check=True)

        fake_bin = root / "fake-bin"
        fake_bin.mkdir()
        write_stubs(
            fake_bin,
            {
                "cargo": FAKE_CARGO,
                "cargo-deny": version_stub("cargo-deny 0.21.0"),
                "cargo-audit": version_stub("cargo-audit 0.23.0"),
                "cargo-machete": version_stub("0.9.2"),
                # The service-worker test runs the real sw.js; the fixture
                # tree has none, so node is stubbed like every other tool.
                "node": version_stub("v24.0.0"),
                "git": FAKE_GIT,
                "rustup": FAKE_RUSTUP,
                "rm": FAKE_RM,
                "mktemp": FAKE_MKTEMP,
            },
        )

        log = root / "cargo.log"
        rm_log = root / "rm.log"
        selected = {
            "HOME": root / "home",
            "CARGO_HOME": root / "cargo-home",
            "RUSTUP_HOME": root / "rustup-home",
            "CARGO_TARGET_DIR": root / "cargo-target",
            "XDG_CONFIG_HOME": root / "config",
            "XDG_CACHE_HOME": root / "cache",
            "XDG_STATE_HOME": root / "caller-state",
            "XDG_DATA_HOME": root / "data",
            "XDG_RUNTIME_DIR": root / "runtime",
        }
        xdg_search = {
            "XDG_CONFIG_DIRS": root / "config-dirs",
            "XDG_DATA_DIRS": root / "data-dirs",
        }
        for directory in selected.values():
            directory.mkdir()
        selected["XDG_RUNTIME_DIR"].chmod(0o700)
        for directory in xdg_search.values():
            directory.mkdir()
        (selected["HOME"] / "sentinel").write_text("home\n", encoding="utf-8")
        (selected["CARGO_HOME"] / "sentinel").write_text("cargo\n", encoding="utf-8")
        (selected["RUSTUP_HOME"] / "sentinel").write_text("rustup\n", encoding="utf-8")
        (selected["CARGO_TARGET_DIR"] / "sentinel").write_text("target\n", encoding="utf-8")
        (selected["XDG_CONFIG_HOME"] / "sentinel").write_text("config\n", encoding="utf-8")
        (selected["XDG_CACHE_HOME"] / "sentinel").write_text("cache\n", encoding="utf-8")
        (selected["XDG_STATE_HOME"] / "sentinel").write_text("state\n", encoding="utf-8")
        (selected["XDG_DATA_HOME"] / "sentinel").write_text("data\n", encoding="utf-8")
        (selected["XDG_RUNTIME_DIR"] / "sentinel").write_text("runtime\n", encoding="utf-8")
        github_path = root / "github-path"
        github_path.write_text("caller-entry\n", encoding="utf-8")

        environment = os.environ.copy()
        # Clear workflow settings to exercise a standalone run.
        for name in tuple(environment):
            if name.startswith("SPACEDECK_CI_"):
                environment.pop(name)
        environment.update(
            {
                "PATH": f"{fake_bin}:{environment['PATH']}",
                "FAKE_CARGO_LOG": str(log),
                "FAKE_REAL_GIT": real_git,
                "FAKE_TOOLCHAIN_CARGO": str(fake_bin / "cargo"),
                "FAKE_CARGO_FAIL": "0",
                "FAKE_RM_LOG": str(rm_log),
                "FAKE_RM_FAIL": "0",
                "RUSTC_WRAPPER": "inherited-sccache",
                "RUSTC_WORKSPACE_WRAPPER": "inherited-workspace-wrapper",
                "FAKE_MKTEMP_LOG": str(root / "created-roots.log"),
                "RUNNER_TEMP": str(root / "runner-temp"),
                "RUSTUP_TOOLCHAIN": "1.92",
                "GITHUB_PATH": str(github_path),
                **{name: str(path) for name, path in selected.items()},
                **{name: str(path) for name, path in xdg_search.items()},
            }
        )
        return temporary, root, environment

    def cleanup_fixture(self, temporary: tempfile.TemporaryDirectory[str], root: Path) -> None:
        # Capture setup independently of Cargo output so a timeout or failed
        # assertion cannot strand a short /tmp root outside the fixture tree.
        try:
            journal = root / "created-roots.log"
            if journal.is_file():
                for line in journal.read_text(encoding="utf-8").splitlines():
                    path = Path(line)
                    self.assertTrue(
                        path.is_relative_to(root)
                        or (path.parent == Path("/tmp") and path.name.startswith("sdci.")),
                        f"unexpected fixture root: {path}",
                    )
                    self.assertFalse(path.is_symlink(), f"fixture root became a symlink: {path}")
                    if path.exists():
                        shutil.rmtree(path)
        finally:
            temporary.cleanup()

    def browser_fixture(
        self, machine: str
    ) -> tuple[tempfile.TemporaryDirectory[str], Path, dict[str, str]]:
        """Simulate a browser test host whose `uname -m` is `machine`."""
        temporary, root, environment = self.fixture()
        write_stubs(
            root / "fake-bin",
            {
                "uname": FAKE_UNAME,
                "curl": FAKE_CURL,
                "sha256sum": FAKE_SHA256SUM,
                "wasm-bindgen": version_stub("wasm-bindgen 0.2.100"),
                "wasm-bindgen-test-runner": version_stub("wasm-bindgen-test-runner 0.2.100"),
            },
        )
        (root / "Cargo.lock").write_text(
            '[[package]]\nname = "wasm-bindgen"\nversion = "0.2.100"\n', encoding="utf-8"
        )
        environment.update(
            {
                "FAKE_UNAME_MACHINE": machine,
                "FAKE_CURL_LOG": str(root / "curl.log"),
                "FAKE_SHA256SUM_LOG": str(root / "sha256sum.log"),
            }
        )
        return temporary, root, environment

    def log_lines(self, environment: dict[str, str], name: str) -> list[str]:
        log = Path(environment[name])
        return log.read_text(encoding="utf-8").splitlines() if log.exists() else []

    def downloads(self, environment: dict[str, str]) -> list[tuple[str, str]]:
        """Each requested (URL, output file), in request order."""
        return [
            tuple(line.split("\t", 1)) for line in self.log_lines(environment, "FAKE_CURL_LOG")
        ]

    def run_gate(
        self, root: Path, environment: dict[str, str], mode: str = "native"
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(root / ".github" / "scripts" / "ci-gates.sh"), mode],
            cwd=root,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )

    def workspace_record(self, environment: dict[str, str]) -> dict[str, str]:
        lines = Path(environment["FAKE_CARGO_LOG"]).read_text(encoding="utf-8").splitlines()
        records = [line for line in lines if line.startswith("args=test --workspace")]
        self.assertEqual(len(records), 1, lines)
        return dict(part.split("=", 1) for part in records[0].split("|")[1:])

    def assert_selected_roots_unchanged(
        self, environment: dict[str, str], *, tools_path_appended: bool = True
    ) -> None:
        for name, contents in {
            "HOME": "home\n",
            "CARGO_HOME": "cargo\n",
            "RUSTUP_HOME": "rustup\n",
            "CARGO_TARGET_DIR": "target\n",
            "XDG_CONFIG_HOME": "config\n",
            "XDG_CACHE_HOME": "cache\n",
            "XDG_STATE_HOME": "state\n",
            "XDG_DATA_HOME": "data\n",
            "XDG_RUNTIME_DIR": "runtime\n",
        }.items():
            sentinel = Path(environment[name]) / "sentinel"
            self.assertEqual(sentinel.read_text(encoding="utf-8"), contents)
        self.assertEqual(
            stat.S_IMODE(Path(environment["XDG_RUNTIME_DIR"]).stat().st_mode),
            0o700,
        )
        expected_github_path = "caller-entry\n"
        if tools_path_appended:
            roots = Path(environment["FAKE_MKTEMP_LOG"]).read_text().splitlines()
            ci_root = next(path for path in roots if "/spacedeck-ci." in path)
            expected_github_path += str(Path(ci_root) / "tools" / "bin") + "\n"
        self.assertEqual(
            Path(environment["GITHUB_PATH"]).read_text(encoding="utf-8"), expected_github_path
        )
        for name in ("XDG_CONFIG_DIRS", "XDG_DATA_DIRS"):
            self.assertTrue(Path(environment[name]).is_dir())

    def test_parent_cargo_rustflags_are_outranked_and_the_file_is_named(self) -> None:
        """A checkout below an account's HOME inherits Cargo configuration from that HOME."""
        temporary, root, environment = self.fixture(below="account/work/checkout")
        try:
            parent = root.parent.parent / ".cargo" / "config.toml"
            parent.parent.mkdir()
            parent.write_text(
                '[target.x86_64-unknown-linux-gnu]\nrustflags = ["-Ctarget-cpu=native"]\n',
                encoding="utf-8",
            )
            environment.pop("RUSTFLAGS", None)
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            # Set, and empty: Cargo ranks the variable above every config file.
            self.assertEqual(self.workspace_record(environment)["RUSTFLAGS"], "")
            self.assertIn(f"parent Cargo configuration in effect: {parent}\n", result.stdout)
            self.assertNotIn(str(root / ".cargo"), result.stdout)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_a_callers_rustflags_are_kept(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            environment["RUSTFLAGS"] = "--cfg caller"
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.workspace_record(environment)["RUSTFLAGS"], "--cfg caller")
            self.assertNotIn("parent Cargo configuration in effect", result.stdout)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_absent_tmpdir_gets_private_short_mode_700_cleanup_and_context(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            environment.pop("TMPDIR", None)
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            record = self.workspace_record(environment)
            self.assertEqual(record["RUSTC_WRAPPER"], "")
            self.assertEqual(record["RUSTC_WORKSPACE_WRAPPER"], "")
            private_tmp = Path(record["TMPDIR"])
            state_root = Path(record["XDG_STATE_HOME"])
            self.assertEqual(private_tmp.parent, Path("/tmp"))
            self.assertLessEqual(len(private_tmp.name), 32)
            self.assertEqual(record["TMPDIR_MODE"], "700")
            self.assertFalse(private_tmp.exists())
            self.assertFalse(Path(record["SPACEDECK_CI_ROOT"]).exists())
            self.assertFalse(state_root.exists())
            self.assertNotEqual(record["TMPDIR"], environment.get("TMPDIR"))
            self.assertEqual(record["RUSTUP_TOOLCHAIN"], environment["RUSTUP_TOOLCHAIN"])
            for name in (
                "HOME", "CARGO_HOME", "RUSTUP_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
                "XDG_DATA_HOME", "XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS",
                "NPM_CONFIG_CACHE", "SCCACHE_DIR",
            ):
                self.assertTrue(record[name].startswith(record["SPACEDECK_CI_ROOT"]), record)
            self.assertTrue(record["CARGO_TARGET_DIR"].startswith(record["SPACEDECK_CI_ROOT"] + "/"))
            self.assertEqual(
                record["CARGO_TARGET_DIR"],
                str(Path(record["SPACEDECK_CI_ROOT"]) / "target"),
            )
            self.assertTrue(private_tmp.name.startswith("sdci."))
            self.assert_selected_roots_unchanged(environment)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_caller_target_override_is_preserved(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            override = root / "explicit-target"
            environment["SPACEDECK_CI_TARGET_DIR"] = str(override)
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.workspace_record(environment)["CARGO_TARGET_DIR"], str(override))
        finally:
            self.cleanup_fixture(temporary, root)

    def test_workflow_bootstrap_keeps_workflow_target_directory(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            ci_root = root / "workflow-ci-root"
            ci_root.mkdir()
            ci_tmp_temp = tempfile.TemporaryDirectory(prefix="spacedeck-workflow-tmp-", dir="/tmp")
            ci_tmp = Path(ci_tmp_temp.name)
            environment["SPACEDECK_CI_ROOT"] = str(ci_root)
            environment["SPACEDECK_CI_TMPDIR"] = str(ci_tmp)
            environment["TMPDIR"] = str(ci_tmp)
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                self.workspace_record(environment)["CARGO_TARGET_DIR"],
                environment["CARGO_TARGET_DIR"],
            )
        finally:
            ci_tmp_temp.cleanup()
            self.cleanup_fixture(temporary, root)

    def test_workspace_test_worktree_change_fails_with_both_statuses(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            environment["FAKE_CARGO_DIRTY_WORKTREE"] = "1"
            result = self.run_gate(root, environment)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("worktree changed during native tests", result.stderr)
            self.assertIn("--- before tests ---", result.stderr)
            self.assertIn("--- after tests ---", result.stderr)
            self.assertIn("?? test-output-from-cargo", result.stderr)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_long_caller_tmpdir_and_sentinel_stay_untouched(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            caller_tmp = root / ("caller-" + ("x" * 180)) / "tmp"
            caller_tmp.mkdir(parents=True)
            sentinel = caller_tmp / "caller-sentinel"
            sentinel.write_text("keep\n", encoding="utf-8")
            before = sorted(path.name for path in caller_tmp.iterdir())
            environment["TMPDIR"] = str(caller_tmp)
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 0, result.stderr)
            record = self.workspace_record(environment)
            private_tmp = Path(record["TMPDIR"])
            self.assertNotEqual(private_tmp, caller_tmp)
            self.assertFalse(private_tmp.exists())
            self.assertTrue(caller_tmp.exists())
            self.assertEqual(sorted(path.name for path in caller_tmp.iterdir()), before)
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "keep\n")
            self.assert_selected_roots_unchanged(environment)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_failing_workspace_test_keeps_exit_status_and_cleans_owned_roots(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            caller_tmp = root / "caller-tmp"
            caller_tmp.mkdir()
            sentinel = caller_tmp / "caller-sentinel"
            sentinel.write_text("keep\n", encoding="utf-8")
            environment["TMPDIR"] = str(caller_tmp)
            environment["FAKE_CARGO_FAIL"] = "1"
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 37, result.stderr)
            record = self.workspace_record(environment)
            self.assertFalse(Path(record["TMPDIR"]).exists())
            self.assertFalse(Path(record["XDG_STATE_HOME"]).exists())
            self.assertTrue(caller_tmp.exists())
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "keep\n")
            self.assertEqual(sorted(path.name for path in caller_tmp.iterdir()), ["caller-sentinel"])
            self.assert_selected_roots_unchanged(environment, tools_path_appended=False)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_cleanup_failure_attempts_both_owned_roots_and_fails_success(self) -> None:
        temporary, root, environment = self.fixture()
        owned_roots: list[Path] = []
        try:
            caller_tmp = root / "caller-tmp"
            caller_tmp.mkdir()
            (caller_tmp / "caller-sentinel").write_text("keep\n", encoding="utf-8")
            environment["TMPDIR"] = str(caller_tmp)
            environment["FAKE_RM_FAIL"] = "1"
            result = self.run_gate(root, environment)
            record = self.workspace_record(environment)
            owned_roots = [Path(record["TMPDIR"]), Path(record["SPACEDECK_CI_ROOT"])]
            self.assertEqual(result.returncode, 73, result.stderr)
            self.assertTrue(all(path.exists() for path in owned_roots))
            rm_calls = Path(environment["FAKE_RM_LOG"]).read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(rm_calls), 2, rm_calls)
            for path in owned_roots:
                self.assertTrue(any(str(path) in call for call in rm_calls), rm_calls)
            self.assertEqual(
                sorted(path.name for path in caller_tmp.iterdir()), ["caller-sentinel"]
            )
            self.assert_selected_roots_unchanged(environment)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_short_tmp_setup_failure_cleans_already_owned_cache_root(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            environment["FAKE_MKTEMP_FAIL_SHORT"] = "1"
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 74, result.stderr)
            created = Path(environment["FAKE_MKTEMP_LOG"]).read_text().splitlines()
            self.assertEqual(len(created), 1, created)
            cache_root = Path(created[0])
            self.assertTrue(cache_root.is_relative_to(Path(environment["RUNNER_TEMP"])))
            self.assertFalse(cache_root.exists())
            self.assertFalse(Path(environment["FAKE_CARGO_LOG"]).exists())
            self.assert_selected_roots_unchanged(environment, tools_path_appended=False)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_browser_downloads_and_checksums_follow_host_architecture(self) -> None:
        for machine, pins in BROWSER_PINS.items():
            with self.subTest(machine=machine):
                temporary, root, environment = self.browser_fixture(machine)
                try:
                    # Accept all checksums to reach the geckodriver download.
                    environment["FAKE_SHA256SUM_ACCEPT"] = "1"
                    result = self.run_gate(root, environment, "wasm")
                    downloads = self.downloads(environment)
                    self.assertEqual(
                        [url for url, _ in downloads], [url for url, _ in pins], result.stderr
                    )
                    self.assertEqual(
                        self.log_lines(environment, "FAKE_SHA256SUM_LOG"),
                        [f"{sha256}  {archive}" for (_, sha256), (_, archive) in zip(pins, downloads)],
                    )
                finally:
                    self.cleanup_fixture(temporary, root)

    def test_wasm_browser_path_with_spaces_quotes_and_backslashes(self) -> None:
        temporary, root, environment = self.browser_fixture("x86_64")
        try:
            write_stubs(root / "fake-bin", {"tar": FAKE_TAR})
            ci_root = root / 'caller CI "root" \\ with spaces'
            ci_tmp = ci_root / "tmp"
            ci_tmp.mkdir(parents=True)
            environment.update(
                {
                    "SPACEDECK_CI_ROOT": str(ci_root),
                    "SPACEDECK_CI_TMPDIR": str(ci_tmp),
                    "TMPDIR": str(ci_tmp),
                    "FAKE_SHA256SUM_ACCEPT": "1",
                }
            )

            result = self.run_gate(root, environment, "wasm")
            self.assertEqual(result.returncode, 0, result.stderr)
            webdriver_json, = (ci_root / "browser").glob("*/webdriver.json")
            webdriver = json.loads(webdriver_json.read_text(encoding="utf-8"))
            self.assertEqual(
                webdriver["moz:firefoxOptions"]["binary"],
                str(webdriver_json.parent / "firefox" / "firefox"),
            )
            self.assertIn(
                "call=test -p spacedeck_cockpit --target wasm32-unknown-unknown --locked",
                self.log_lines(environment, "FAKE_CARGO_LOG"),
            )
        finally:
            self.cleanup_fixture(temporary, root)

    def test_browser_checksum_mismatch_stops_gate_before_next_download(self) -> None:
        temporary, root, environment = self.browser_fixture("x86_64")
        try:
            result = self.run_gate(root, environment, "wasm")
            self.assertEqual(result.returncode, 1, result.stderr)
            firefox_url, firefox_sha256 = BROWSER_PINS["x86_64"][0]
            downloads = self.downloads(environment)
            self.assertEqual([url for url, _ in downloads], [firefox_url], result.stderr)
            archive = downloads[0][1]
            self.assertEqual(
                self.log_lines(environment, "FAKE_SHA256SUM_LOG"), [f"{firefox_sha256}  {archive}"]
            )
            self.assertIn(f"checksum mismatch for {archive}\n", result.stderr)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_wasm_gate_ends_processes_left_in_its_browser_directory(self) -> None:
        temporary, root, environment = self.browser_fixture("x86_64")
        # This unrelated process must survive cleanup.
        bystander = subprocess.Popen(["sleep", "300"])
        pid_file = root / "leftover.pid"
        try:
            write_stubs(root / "fake-bin", {"tar": FAKE_TAR})
            environment["FAKE_SHA256SUM_ACCEPT"] = "1"
            environment["FAKE_CARGO_LEFTOVER"] = str(pid_file)
            result = self.run_gate(root, environment, "wasm")
            self.assertEqual(result.returncode, 0, result.stderr)
            leftover = int(pid_file.read_text(encoding="utf-8"))
            self.assertFalse(running(leftover), result.stderr)
            self.assertIn("browser: sending TERM to 1 leftover process(es)\n", result.stderr)
            self.assertIsNone(bystander.poll(), "browser cleanup signalled an unrelated process")
        finally:
            bystander.kill()
            bystander.wait()
            if pid_file.exists():
                subprocess.run(
                    ["kill", "-KILL", pid_file.read_text(encoding="utf-8").strip()],
                    capture_output=True,
                    check=False,
                )
            self.cleanup_fixture(temporary, root)

    def test_native_gate_refuses_root_before_running_anything(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            write_stubs(root / "fake-bin", {"id": "#!/usr/bin/env bash\nprintf '0\\n'\n"})
            result = self.run_gate(root, environment)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("native build and test checks must not run as root", result.stderr)
            log = Path(environment["FAKE_CARGO_LOG"])
            calls = log.read_text(encoding="utf-8") if log.exists() else ""
            self.assertNotIn("call=", calls)
        finally:
            self.cleanup_fixture(temporary, root)

    def test_unknown_architecture_refuses_before_any_download(self) -> None:
        temporary, root, environment = self.browser_fixture("riscv64")
        try:
            result = self.run_gate(root, environment, "wasm")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn(
                "no pinned Firefox and geckodriver for host architecture riscv64\n", result.stderr
            )
            self.assertEqual(self.downloads(environment), [])
            self.assertEqual(self.log_lines(environment, "FAKE_SHA256SUM_LOG"), [])
        finally:
            self.cleanup_fixture(temporary, root)


if __name__ == "__main__":
    unittest.main()
