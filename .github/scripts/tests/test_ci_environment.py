"""Behavior tests for the reusable CI path bootstrap action."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import unittest
from unittest import mock


ACTION = Path(__file__).resolve().parents[2] / "actions" / "ci-environment" / "index.js"
VERIFY_RELEASE = Path(__file__).resolve().parents[1] / "verify-release.py"
_VERIFY_SPEC = importlib.util.spec_from_file_location("verify_release_ci_environment", VERIFY_RELEASE)
assert _VERIFY_SPEC is not None and _VERIFY_SPEC.loader is not None
verify_release = importlib.util.module_from_spec(_VERIFY_SPEC)
_VERIFY_SPEC.loader.exec_module(verify_release)


COLLECTOR_FIXTURE_SCRIPT = r"""
const { collectPreflight } = require(process.argv[1]);
const input = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
function makeError(code) {
  const error = new Error("fixture-secret-error-text");
  error.code = code;
  return error;
}
function run(scenario) {
  const reads = [];
  const opens = [];
  const links = [];
  const closes = [];
  let statusOffset = 0;
  const status = scenario.status === undefined
    ? "NoNewPrivs:\t1\nCapEff:\t0000000000000000\nSeccomp:\t2\n"
    : scenario.status;
  const closeSync = (fd) => {
    closes.push(fd);
    if (scenario.closeError) throw makeError(scenario.closeError);
  };
  const fs = {
    constants: { O_RDONLY: 0, O_NOFOLLOW: 131072 },
    lstatSync(candidate) {
      reads.push(candidate);
      if (candidate === "/var/run/docker.sock" && scenario.socketError)
        throw makeError(scenario.socketError);
      const type = candidate === "/var/run/docker.sock" ? scenario.socketType || "socket" : "directory";
      return {
        uid: 1001, gid: 1002, mode: type === "symlink" ? 0o120777 : 0o40700,
        isDirectory: () => type === "directory", isFile: () => type === "file",
        isSymbolicLink: () => type === "symlink", isSocket: () => type === "socket",
        isFIFO: () => type === "fifo", isCharacterDevice: () => false,
        isBlockDevice: () => false,
      };
    },
    readlinkSync(candidate) {
      links.push(candidate);
      if (scenario.namespaceError && candidate.endsWith("/net")) throw makeError(scenario.namespaceError);
      return "net:[4026531840]";
    },
    openSync(candidate) {
      opens.push(candidate);
      if (scenario.statusError) throw makeError(scenario.statusError);
      return 17;
    },
    readSync(fd, buffer, offset, length) {
      const count = Math.min(length, Buffer.byteLength(status) - statusOffset);
      reads.push({ requested: length, count });
      if (count <= 0) return 0;
      buffer.write(status, offset, count, "utf8");
      statusOffset += count;
      return count;
    },
    closeSync,
  };
  const processInfo = {
    getuid: () => 1001, geteuid: () => 1001, getgid: () => 1002, getegid: () => 1002,
    getgroups: () => [1002, 1003],
  };
  if (scenario.identityError) processInfo.getuid = () => { throw makeError(scenario.identityError); };
  if (scenario.noUid) delete processInfo.getuid;
  if (scenario.groupCount) processInfo.getgroups = () => Array.from({ length: scenario.groupCount }, (_, i) => i);
  if (scenario.groupError) processInfo.getgroups = () => { throw makeError(scenario.groupError); };
  const env = {
    GITHUB_RUN_ID: "123", GITHUB_RUN_ATTEMPT: "1", GITHUB_JOB: "fixture",
    GITHUB_SHA: "a".repeat(40), RUNNER_NAME: "runner", RUNNER_OS: "Linux", RUNNER_ARCH: "X64",
    ACTIONS_ID_TOKEN_REQUEST_TOKEN: "fixture-secret-env-value",
  };
  Object.assign(env, scenario.runner || {});
  const report = collectPreflight({ env, processInfo, fs, platform: scenario.platform || "linux",
    path: { root: "/owned/root", home: "/owned/home", tmp: "/owned/tmp", tools: "/owned/tools" } });
  return { report, opens, links, reads, closes, serialized: JSON.stringify(report) };
}
process.stdout.write(JSON.stringify(input.map(run)));
"""


class CiEnvironmentActionTests(unittest.TestCase):
    def fixture(self) -> tuple[tempfile.TemporaryDirectory[str], Path, dict[str, str]]:
        temporary = tempfile.TemporaryDirectory(prefix="spacedeck-ci-action-", dir="/tmp")
        root = Path(temporary.name)
        runner_temp = root / "runner-temp"
        runner_temp.mkdir()
        files = {name: root / name for name in ("env", "path", "state")}
        for path in files.values():
            path.write_text("caller-entry\n", encoding="utf-8")
        caller_home = root / "caller-home"
        caller_home.mkdir()
        (caller_home / "sentinel").write_text("keep\n", encoding="utf-8")
        environment = os.environ.copy()
        environment.update(
            {
                "RUNNER_TEMP": str(runner_temp),
                "GITHUB_RUN_ID": "123456",
                "GITHUB_RUN_ATTEMPT": "2",
                "GITHUB_JOB": "build",
                "GITHUB_SHA": "f" * 40,
                "RUNNER_NAME": "fixture-runner",
                "RUNNER_OS": "Linux",
                "RUNNER_ARCH": "X64",
                "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "secret-value-must-never-appear",
                "INPUT_SUFFIX": "x86_64-unknown-linux-musl",
                "GITHUB_ENV": str(files["env"]),
                "GITHUB_PATH": str(files["path"]),
                "GITHUB_STATE": str(files["state"]),
                "HOME": str(caller_home),
            }
        )
        return temporary, root, environment

    def invoke(self, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["node", str(ACTION)],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )

    def collect_fixtures(self, scenarios: list[dict[str, object]]) -> list[dict[str, object]]:
        result = subprocess.run(
            ["node", "-e", COLLECTOR_FIXTURE_SCRIPT, str(ACTION)],
            input=json.dumps(scenarios), capture_output=True, text=True, check=False, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    @staticmethod
    def records(path: Path) -> dict[str, str]:
        return dict(line.split("=", 1) for line in path.read_text(encoding="utf-8").splitlines()
                    if "=" in line)

    @staticmethod
    def job_lines(source: str, job_name: str) -> list[str]:
        jobs = source.split("jobs:", 1)[1].splitlines()
        start = next(index for index, line in enumerate(jobs)
                     if re.fullmatch(rf"  {re.escape(job_name)}:\s*", line))
        end = next((index for index in range(start + 1, len(jobs))
                    if re.fullmatch(r"  [a-zA-Z0-9_-]+:\s*", jobs[index])), len(jobs))
        return jobs[start:end]

    def test_bootstrap_is_private_and_post_removes_only_owned_roots(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            setup = self.invoke(environment)
            self.assertEqual(setup.returncode, 0, setup.stderr)
            report_lines = [line for line in setup.stdout.splitlines()
                            if line.startswith("runner preflight: ")]
            self.assertEqual(len(report_lines), 1, setup.stdout)
            report = json.loads(report_lines[0].removeprefix("runner preflight: "))
            self.assertEqual(set(report), {"schema", "scope", "qualification", "observations"})
            self.assertEqual(report["schema"], "spacedeck-ci-runner-preflight/v1")
            self.assertEqual(report["scope"], "current-bootstrap-process")
            self.assertEqual(report["qualification"], "not-established")
            self.assertEqual(set(report["observations"]), {
                "identity", "runner", "owned_paths", "namespaces", "security", "docker_socket",
            })
            runner = report["observations"]["runner"]
            self.assertEqual(set(runner), {
                "run_id", "attempt", "job", "sha", "runner_name", "platform", "architecture",
            })
            for field, key in (
                ("run_id", "GITHUB_RUN_ID"), ("attempt", "GITHUB_RUN_ATTEMPT"),
                ("job", "GITHUB_JOB"), ("sha", "GITHUB_SHA"), ("runner_name", "RUNNER_NAME"),
                ("platform", "RUNNER_OS"), ("architecture", "RUNNER_ARCH"),
            ):
                self.assertEqual(runner[field]["state"], "ok")
                self.assertEqual(runner[field], {"state": "ok", "value": environment[key]})
            identity = report["observations"]["identity"]
            self.assertEqual(set(identity), {"uid", "euid", "gid", "egid", "groups"})
            for field, expected in (
                ("uid", os.getuid()), ("euid", os.geteuid()),
                ("gid", os.getgid()), ("egid", os.getegid()),
            ):
                self.assertEqual(identity[field], {"state": "ok", "value": expected})
            self.assertEqual(identity["groups"]["state"], "ok")
            self.assertEqual(set(identity["groups"]["value"]), {"ids", "truncated"})
            observed_groups = set(identity["groups"]["value"]["ids"])
            self.assertLessEqual(len(observed_groups), 64)
            if identity["groups"]["value"]["truncated"]:
                self.assertEqual(len(observed_groups), 64)
            else:
                supplemental = set(os.getgroups())
                self.assertTrue(supplemental.issubset(observed_groups))
                self.assertLessEqual(observed_groups, supplemental | {os.getegid()})
            values = self.records(Path(environment["GITHUB_ENV"]))
            owned = report["observations"]["owned_paths"]
            self.assertEqual(set(owned), {"root", "home", "tmp", "tools"})
            for name, env_key in (
                ("root", "SPACEDECK_CI_ROOT"), ("home", "HOME"),
                ("tmp", "TMPDIR"), ("tools", "SPACEDECK_CI_TOOLS"),
            ):
                metadata = owned[name]
                actual = Path(values[env_key]).lstat()
                self.assertEqual(metadata["state"], "ok")
                self.assertEqual(set(metadata), {"state", "value"})
                self.assertEqual(set(metadata["value"]), {"type", "uid", "gid", "mode"})
                self.assertEqual(metadata["value"]["type"], "directory")
                self.assertEqual(metadata["value"]["uid"], actual.st_uid)
                self.assertEqual(metadata["value"]["gid"], actual.st_gid)
                self.assertEqual(metadata["value"]["mode"], actual.st_mode & 0o7777)
            namespaces = report["observations"]["namespaces"]
            self.assertEqual(set(namespaces), {
                "cgroup", "ipc", "mnt", "net", "pid", "pid_for_children",
                "time", "time_for_children", "user", "uts",
            })
            observation_states = {"ok", "missing", "denied", "unsupported", "invalid", "unavailable"}
            for value in namespaces.values():
                self.assertIn(value["state"], observation_states)
                self.assertEqual(set(value), {"state", "value"} if value["state"] == "ok" else {"state"})
            security = report["observations"]["security"]
            self.assertEqual(set(security), {"NoNewPrivs", "CapEff", "Seccomp"})
            for value in security.values():
                self.assertIn(value["state"], observation_states)
                self.assertEqual(set(value), {"state", "value"} if value["state"] == "ok" else {"state"})
            self.assertEqual(set(report["observations"]["docker_socket"]), {"state"} |
                             ({"value"} if report["observations"]["docker_socket"]["state"] == "ok"
                              else set()))
            self.assertIn(report["observations"]["docker_socket"]["state"], {
                "ok", "missing", "denied", "unsupported", "invalid", "unavailable",
            })
            if report["observations"]["docker_socket"]["state"] == "ok":
                docker_metadata = report["observations"]["docker_socket"]["value"]
                self.assertEqual(set(docker_metadata), {"type", "uid", "gid", "mode"})
                self.assertIn(docker_metadata["type"], {
                    "directory", "file", "symlink", "socket", "fifo", "character_device",
                    "block_device", "other",
                })
            self.assertNotIn("secret-value-must-never-appear", setup.stdout)
            state = self.records(Path(environment["GITHUB_STATE"]))
            ci_root = Path(values["SPACEDECK_CI_ROOT"])
            short_tmp = Path(values["TMPDIR"])
            self.assertEqual(ci_root.parent, Path(environment["RUNNER_TEMP"]))
            self.assertEqual(short_tmp.parent, Path("/tmp"))
            self.assertTrue(short_tmp.name.startswith("sdci."))
            self.assertEqual(short_tmp.stat().st_mode & 0o777, 0o700)
            self.assertEqual((Path(values["XDG_RUNTIME_DIR"]).stat().st_mode & 0o777), 0o700)
            self.assertEqual(values["TMP"], values["TEMP"])
            for name in (
                "HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
                "XDG_DATA_HOME", "XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS",
                "CARGO_HOME", "RUSTUP_HOME", "NPM_CONFIG_CACHE", "COREPACK_HOME",
                "SCCACHE_DIR", "CROSS_HOME", "SPACEDECK_CI_TOOLS",
            ):
                self.assertTrue(Path(values[name]).is_relative_to(ci_root), (name, values[name]))
                self.assertTrue(Path(values[name]).is_dir(), name)
            self.assertEqual(values["RUSTC_WRAPPER"], "")
            self.assertEqual(values["RUSTC_WORKSPACE_WRAPPER"], "")
            self.assertEqual(Path(environment["GITHUB_PATH"]).read_text(),
                             "caller-entry\n" + values["SPACEDECK_CI_TOOLS"] + "/bin\n")
            self.assertEqual(Path(environment["HOME"]) / "sentinel", root / "caller-home" / "sentinel")
            self.assertEqual(state["CI_ROOT"], str(ci_root))
            self.assertEqual(state["CI_TMPDIR"], str(short_tmp))

            post_environment = environment | {
                "STATE_CI_ROOT": state["CI_ROOT"],
                "STATE_CI_TMPDIR": state["CI_TMPDIR"],
                "STATE_CI_OWNER": state["CI_OWNER"],
            }
            post = self.invoke(post_environment)
            self.assertEqual(post.returncode, 0, post.stderr)
            self.assertFalse(ci_root.exists())
            self.assertFalse(short_tmp.exists())
            self.assertEqual((root / "caller-home" / "sentinel").read_text(), "keep\n")
        finally:
            temporary.cleanup()

    def test_post_fails_closed_on_marker_mismatch_and_still_cleans_other_root(self) -> None:
        temporary, root, environment = self.fixture()
        try:
            setup = self.invoke(environment)
            self.assertEqual(setup.returncode, 0, setup.stderr)
            state = self.records(Path(environment["GITHUB_STATE"]))
            ci_root = Path(state["CI_ROOT"])
            short_tmp = Path(state["CI_TMPDIR"])
            (ci_root / ".spacedeck-ci-owned").write_text("not-owner\n", encoding="utf-8")
            post_environment = environment | {
                "STATE_CI_ROOT": state["CI_ROOT"],
                "STATE_CI_TMPDIR": state["CI_TMPDIR"],
                "STATE_CI_OWNER": state["CI_OWNER"],
            }
            post = self.invoke(post_environment)
            self.assertNotEqual(post.returncode, 0)
            self.assertTrue(ci_root.exists())
            self.assertFalse(short_tmp.exists())
            self.assertEqual((root / "caller-home" / "sentinel").read_text(), "keep\n")
        finally:
            temporary.cleanup()

    def test_preflight_collector_bounds_probes_and_sanitizes_failures(self) -> None:
        cases = self.collect_fixtures([
            {"statusError": "EACCES", "socketError": "ENOENT", "namespaceError": "EPERM"},
            {"socketType": "symlink", "status": "NoNewPrivs: 9\nCapEff: nope\nSeccomp: 7\n"},
            {"socketType": "socket", "status": "x" * (16 * 1024 + 100)},
            {"platform": "darwin", "identityError": "EACCES"},
            {"runner": {
                "GITHUB_RUN_ID": "7" * 129, "GITHUB_RUN_ATTEMPT": "0",
                "GITHUB_SHA": "a" * 41, "GITHUB_JOB": "job\nfixture",
                "RUNNER_NAME": "runner" * 22,
            }},
            {"closeError": "EIO"},
            {"groupCount": 70, "status": "NoNewPrivs: 1\nCapEff: 00Ab\nSeccomp: 2\n"},
            {"statusError": "ENOTSUP", "namespaceError": "EIO", "noUid": True,
             "groupError": "EACCES"},
        ])

        denied = cases[0]
        self.assertEqual(denied["report"]["observations"]["docker_socket"], {"state": "missing"})
        self.assertEqual(denied["report"]["observations"]["namespaces"]["net"],
                         {"state": "denied"})
        self.assertEqual(denied["report"]["observations"]["security"], {
            key: {"state": "denied"} for key in ("NoNewPrivs", "CapEff", "Seccomp")
        })
        self.assertEqual(denied["opens"], ["/proc/self/status"])
        expected_links = {f"/proc/self/ns/{name}" for name in (
            "cgroup", "ipc", "mnt", "net", "pid", "pid_for_children", "time",
            "time_for_children", "user", "uts",
        )}
        self.assertEqual(set(denied["links"]), expected_links)
        self.assertEqual({entry for entry in denied["reads"] if isinstance(entry, str)}, {
            "/owned/root", "/owned/home", "/owned/tmp", "/owned/tools",
            "/var/run/docker.sock",
        })
        self.assertNotIn("fixture-secret-error-text", denied["serialized"])
        self.assertNotIn("fixture-secret-env-value", denied["serialized"])

        malformed = cases[1]["report"]["observations"]
        self.assertEqual(malformed["docker_socket"]["value"]["type"], "symlink")
        self.assertEqual(malformed["security"], {
            "NoNewPrivs": {"state": "invalid"},
            "CapEff": {"state": "invalid"},
            "Seccomp": {"state": "invalid"},
        })

        oversized = cases[2]
        self.assertEqual(oversized["report"]["observations"]["docker_socket"]["value"]["type"],
                         "socket")
        self.assertEqual(oversized["report"]["observations"]["security"], {
            key: {"state": "invalid"} for key in ("NoNewPrivs", "CapEff", "Seccomp")
        })
        self.assertEqual(oversized["opens"], ["/proc/self/status"])
        self.assertEqual(oversized["closes"], [17])
        self.assertLessEqual(sum(read["requested"] for read in oversized["reads"]
                                 if isinstance(read, dict)), 16 * 1024 + 1)

        non_linux = cases[3]
        self.assertTrue(all(value == {"state": "unsupported"}
                            for value in non_linux["report"]["observations"]["namespaces"].values()))
        self.assertTrue(all(value == {"state": "unsupported"}
                            for value in non_linux["report"]["observations"]["security"].values()))
        self.assertEqual(non_linux["links"], [])
        self.assertEqual(non_linux["opens"], [])
        self.assertEqual(non_linux["report"]["observations"]["identity"]["uid"],
                         {"state": "denied"})
        self.assertNotIn("fixture-secret-error-text", non_linux["serialized"])

        malformed_runner = cases[4]["report"]["observations"]["runner"]
        for field in ("run_id", "attempt", "sha", "job", "runner_name"):
            self.assertEqual(malformed_runner[field], {"state": "invalid"})
        self.assertNotIn("job\nfixture", cases[4]["serialized"])
        self.assertNotIn("fixture-secret-error-text", cases[4]["serialized"])

        close_failure = cases[5]
        self.assertEqual(close_failure["closes"], [17])
        self.assertEqual(close_failure["report"]["observations"]["security"], {
            key: {"state": "unavailable"} for key in ("NoNewPrivs", "CapEff", "Seccomp")
        })
        self.assertNotIn("fixture-secret-error-text", close_failure["serialized"])

        capped = cases[6]["report"]["observations"]
        self.assertEqual(capped["identity"]["groups"]["value"], {
            "ids": list(range(64)), "truncated": True,
        })
        self.assertEqual(capped["security"], {
            "NoNewPrivs": {"state": "ok", "value": 1},
            "CapEff": {"state": "ok", "value": "00ab"},
            "Seccomp": {"state": "ok", "value": 2},
        })

        unavailable = cases[7]
        observations = unavailable["report"]["observations"]
        self.assertEqual(observations["security"], {
            key: {"state": "unsupported"} for key in ("NoNewPrivs", "CapEff", "Seccomp")
        })
        self.assertEqual(observations["namespaces"]["net"], {"state": "unavailable"})
        self.assertEqual(observations["identity"]["uid"], {"state": "unsupported"})
        self.assertEqual(observations["identity"]["groups"], {"state": "denied"})
        self.assertNotIn("fixture-secret-error-text", unavailable["serialized"])

    def test_private_node_copy_survives_runner_rebinding_and_drives_release_verifier(self) -> None:
        temporary, root, environment = self.fixture()
        shared_cache = root / "shared-tool-cache"
        shared_cache.mkdir()
        cache_sentinel = shared_cache / "operator-cache-sentinel"
        cache_sentinel.write_text("keep shared cache\n", encoding="utf-8")
        rebound_runner_temp = root / "rebound-runner-temp"
        rebound_runner_temp.mkdir()
        environment["RUNNER_TOOL_CACHE"] = str(shared_cache)
        shared_cache_before = cache_sentinel.read_bytes()
        caller_sentinel = root / "caller-home" / "sentinel"
        caller_before = caller_sentinel.read_bytes()

        try:
            setup = self.invoke(environment)
            self.assertEqual(setup.returncode, 0, setup.stderr)
            values = self.records(Path(environment["GITHUB_ENV"]))
            state = self.records(Path(environment["GITHUB_STATE"]))
            ci_root = Path(values["SPACEDECK_CI_ROOT"])
            owned_node = ci_root / "tools" / "bin" / "node"
            selected_node = Path(values["SPACEDECK_VERIFY_NODE"])
            action_node = Path(shutil.which("node", path=environment["PATH"]) or "").resolve()

            self.assertEqual(selected_node, owned_node)
            node_stat = owned_node.lstat()
            self.assertTrue(stat.S_ISREG(node_stat.st_mode), "private Node must be a regular file")
            self.assertTrue(node_stat.st_mode & 0o111, "private Node must be executable")
            action_stat = action_node.stat()
            self.assertNotEqual((node_stat.st_dev, node_stat.st_ino),
                                (action_stat.st_dev, action_stat.st_ino))
            self.assertEqual(owned_node.read_bytes(), action_node.read_bytes())
            resolved = shutil.which(
                "node", path=os.pathsep.join((str(owned_node.parent), environment["PATH"]))
            )
            self.assertEqual(Path(resolved or ""), owned_node)
            version = subprocess.run(
                [str(owned_node), "--version"], capture_output=True, text=True,
                check=False, timeout=10,
            )
            self.assertEqual(version.returncode, 0, version.stderr)
            self.assertRegex(version.stdout.strip(), r"^v24\.")

            # Runner actions may rebind these defaults after bootstrap. The
            # verifier must continue using the explicit private executable.
            consumer_environment = environment | {
                "RUNNER_TEMP": str(rebound_runner_temp),
                "RUNNER_TOOL_CACHE": str(shared_cache),
                "SPACEDECK_VERIFY_NODE": values["SPACEDECK_VERIFY_NODE"],
            }
            with mock.patch.dict(os.environ, consumer_environment):
                evidence = verify_release._check_javascript(
                    b'const wasm = new URL("cockpit_bg.wasm", import.meta.url);\n'
                    b"async function __wbg_init() { return wasm; }\n"
                    b'throw new Error("syntax check must not execute this module");\n'
                )
            self.assertEqual(evidence["syntax_check"], "node --check (module; not executed)")
            self.assertEqual(evidence["exit"], 0)
            self.assertEqual(cache_sentinel.read_bytes(), shared_cache_before)
            self.assertEqual(caller_sentinel.read_bytes(), caller_before)
        finally:
            state = self.records(Path(environment["GITHUB_STATE"]))
            post_environment = environment | {
                "STATE_CI_ROOT": state["CI_ROOT"],
                "STATE_CI_TMPDIR": state["CI_TMPDIR"],
                "STATE_CI_OWNER": state["CI_OWNER"],
            }
            post = self.invoke(post_environment)
            self.assertEqual(post.returncode, 0, post.stderr)
            self.assertFalse(Path(state["CI_ROOT"]).exists())
            self.assertFalse(Path(state["CI_TMPDIR"]).exists())
            self.assertEqual(cache_sentinel.read_bytes(), shared_cache_before)
            self.assertEqual(caller_sentinel.read_bytes(), caller_before)
            temporary.cleanup()

    def test_workflows_bootstrap_before_toolchain_and_cache_actions(self) -> None:
        repo = ACTION.parents[3]
        for name in ("rust.yml", "release.yml"):
            source = (repo / ".github" / "workflows" / name).read_text(encoding="utf-8")
            lines = source.splitlines()
            runners = [line.strip() for line in lines if "runs-on:" in line]
            approved = {"runs-on: ubuntu-24.04", "runs-on: ubuntu-latest", "runs-on: macos-latest"}
            self.assertIn("runs-on: ubuntu-24.04", runners, name)
            self.assertTrue(all(line in approved for line in runners), runners)
            if name == "rust.yml":
                self.assertTrue(any(line.strip() == "runs-on: macos-latest" for line in lines))
                # No macOS runner can start a job: the lane is dispatch-only.
                macos = lines.index("  macos:")
                macos_if = next(line.strip() for line in lines[macos:] if line.strip().startswith("if:"))
                self.assertEqual(macos_if, "if: github.event_name == 'workflow_dispatch'")
            action_lines = [i for i, line in enumerate(lines) if "uses: ./.github/actions/ci-environment" in line]
            tool_lines = [i for i, line in enumerate(lines)
                          if "uses: dtolnay/rust-toolchain@" in line
                          or "uses: Swatinem/rust-cache@" in line]
            self.assertTrue(action_lines, name)
            self.assertTrue(tool_lines, name)
            for tool_line in tool_lines:
                preceding = [line for line in action_lines if line < tool_line]
                self.assertTrue(preceding, f"{name}:{tool_line + 1} tool/cache precedes private path setup")
            for index, line in enumerate(lines):
                if "- uses: " not in line or "actions/checkout@" in line or "./.github/actions/ci-environment" in line:
                    continue
                preceding = [line for line in action_lines if line < index]
                self.assertTrue(preceding, f"{name}:{index + 1} action precedes private path setup")

    def test_workflow_verifiers_use_only_the_bootstrap_owned_node(self) -> None:
        repo = ACTION.parents[3]
        bootstrap = ACTION.read_text(encoding="utf-8")
        self.assertIn("fs.copyFileSync(process.execPath, verifyNode, fs.constants.COPYFILE_EXCL)", bootstrap)
        self.assertIn("SPACEDECK_VERIFY_NODE: verifyNode", bootstrap)
        self.assertIn("append(process.env.GITHUB_PATH, `${root}/tools/bin`)", bootstrap)
        cases = (
            ("rust.yml", "gate", "name: run the common gate"),
            ("release.yml", "gate", "name: run the common gate"),
            ("release.yml", "build", "name: package and verify the rehearsal artifact"),
        )
        for workflow, job, consumer in cases:
            with self.subTest(workflow=workflow, job=job):
                source = (repo / ".github" / "workflows" / workflow).read_text(encoding="utf-8")
                lines = self.job_lines(source, job)
                self.assertFalse(any("actions/setup-node@" in line for line in lines))
                bootstrap_index = next(index for index, line in enumerate(lines)
                                       if "uses: ./.github/actions/ci-environment" in line)
                check = next(index for index, line in enumerate(lines)
                             if "name: verify private Node for release verification" in line)
                check_end = next((index for index in range(check + 1, len(lines))
                                  if lines[index].lstrip().startswith("- ")), len(lines))
                check_step = "\n".join(lines[check:check_end])
                consumer_index = next(index for index, line in enumerate(lines) if consumer in line)
                self.assertLess(bootstrap_index, check,
                                "private Node checks must follow this job's bootstrap")
                self.assertLess(check, consumer_index,
                                "private Node checks must precede the verifier consumer")
                for assertion in (
                    'test "$SPACEDECK_CI_TOOLS" = "$SPACEDECK_CI_ROOT/tools"',
                    'node_path="$SPACEDECK_CI_TOOLS/bin/node"',
                    'test "$SPACEDECK_VERIFY_NODE" = "$node_path"',
                    'test -f "$node_path"',
                    'test -x "$node_path"',
                    'test ! -L "$node_path"',
                    'test "$(command -v node)" = "$node_path"',
                    "v24.*)",
                ):
                    self.assertIn(assertion, check_step)


if __name__ == "__main__":
    unittest.main()
