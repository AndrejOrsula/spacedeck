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
VERIFY_PRIVATE_NODE = Path(__file__).resolve().parents[1] / "verify-private-node.sh"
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
        return CiEnvironmentActionTests.workflow_jobs(source)[job_name]

    @staticmethod
    def workflow_jobs(source: str) -> dict[str, list[str]]:
        lines = source.split("jobs:", 1)[1].splitlines()
        starts = [(index, match.group(1)) for index, line in enumerate(lines)
                  if (match := re.fullmatch(r"  ([A-Za-z0-9_-]+):", line))]
        return {
            name: lines[start:starts[offset + 1][0] if offset + 1 < len(starts) else len(lines)]
            for offset, (start, name) in enumerate(starts)
        }

    @staticmethod
    def composite_run_script(source: str, step_id: str) -> str:
        lines = source.splitlines()
        step = next(index for index, line in enumerate(lines)
                    if re.fullmatch(rf"\s+id:\s*{re.escape(step_id)}\s*", line))
        end = next((index for index in range(step + 1, len(lines))
                    if re.match(r"\s+- (?:name|uses):", lines[index])), len(lines))
        run = next(index for index in range(step + 1, end)
                   if re.fullmatch(r"\s+run:\s*\|\s*", lines[index]))
        body = []
        for line in lines[run + 1:]:
            if line and not line.startswith("        "):
                break
            body.append(line[8:] if line else "")
        return "\n".join(body)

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

    def test_github_hosted_cargo_and_rustup_paths_are_stable_across_runs(self) -> None:
        temporary, _, environment = self.fixture()
        try:
            def run_and_cleanup(
                run_id: str,
                attempt: str,
                runner_environment: str,
                collide_with: tuple[str, str] | None = None,
            ) -> dict[str, str]:
                run_environment = environment | {
                    "GITHUB_RUN_ID": run_id,
                    "GITHUB_RUN_ATTEMPT": attempt,
                    "RUNNER_ENVIRONMENT": runner_environment,
                }
                setup = self.invoke(run_environment)
                self.assertEqual(setup.returncode, 0, setup.stderr)
                values = self.records(Path(run_environment["GITHUB_ENV"]))
                state = self.records(Path(run_environment["GITHUB_STATE"]))
                root = Path(state["CI_ROOT"])
                short_tmp = Path(state["CI_TMPDIR"])
                owner = state["CI_OWNER"]
                self.assertEqual((root / ".spacedeck-ci-owned").read_text(encoding="utf-8"), owner + "\n")
                self.assertEqual((short_tmp / ".spacedeck-ci-owned").read_text(encoding="utf-8"), owner + "\n")
                if collide_with is not None:
                    collision = self.invoke(run_environment | {
                        "GITHUB_RUN_ID": collide_with[0],
                        "GITHUB_RUN_ATTEMPT": collide_with[1],
                    })
                    self.assertNotEqual(collision.returncode, 0, collision.stdout)
                    self.assertTrue(root.exists())
                    self.assertEqual((root / ".spacedeck-ci-owned").read_text(encoding="utf-8"), owner + "\n")
                post_environment = run_environment | {
                    "STATE_CI_ROOT": state["CI_ROOT"],
                    "STATE_CI_TMPDIR": state["CI_TMPDIR"],
                    "STATE_CI_OWNER": owner,
                }
                post = self.invoke(post_environment)
                self.assertEqual(post.returncode, 0, post.stderr)
                self.assertFalse(root.exists())
                self.assertFalse(short_tmp.exists())
                return {
                    "cargo": values["CARGO_HOME"],
                    "rustup": values["RUSTUP_HOME"],
                    "owner": owner,
                }

            hosted = [
                run_and_cleanup("401", "1", "github-hosted", ("402", "2")),
                run_and_cleanup("402", "2", "github-hosted"),
            ]
            self.assertNotEqual(hosted[0]["owner"], hosted[1]["owner"])
            self.assertEqual(hosted[0]["cargo"], hosted[1]["cargo"])
            self.assertEqual(hosted[0]["rustup"], hosted[1]["rustup"])

            other = [
                run_and_cleanup("501", "1", "self-hosted"),
                run_and_cleanup("502", "2", "self-hosted"),
            ]
            self.assertNotEqual(other[0]["cargo"], other[1]["cargo"])
            self.assertNotEqual(other[0]["rustup"], other[1]["rustup"])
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

    def test_all_workflow_jobs_use_hosted_runners_with_read_only_checkouts(self) -> None:
        repo = ACTION.parents[3]
        workflow_dir = repo / ".github" / "workflows"
        workflows = sorted((*workflow_dir.glob("*.yml"), *workflow_dir.glob("*.yaml")))
        self.assertTrue(workflows, "workflow contract scan found no .yml files")
        fixed_runners = {"ubuntu-24.04", "ubuntu-24.04-arm", "macos-latest", "macos-15-intel"}
        external_uses = []
        for workflow in workflows:
            source = workflow.read_text(encoding="utf-8")
            jobs = self.workflow_jobs(source)
            self.assertTrue(jobs, workflow.name)
            self.assertIn("permissions:\n  contents: read", source, workflow.name)
            for job, block in jobs.items():
                lines = "\n".join(block)
                runner_lines = re.findall(r"(?m)^[ \t]+runs-on:[ \t]*(.*?)[ \t]*$", lines)
                self.assertEqual(len(runner_lines), 1, f"{workflow.name}:{job} needs one runner")
                runner = runner_lines[0]
                if runner == "${{ matrix.runner }}":
                    self.assertIn("matrix:\n        include:", lines, f"{workflow.name}:{job}")
                    allowed = set(re.findall(
                        r"(?m)^[ \t]*(?:- )?runner:\s*([^\s#]+)", lines
                    ))
                    self.assertTrue(allowed, f"{workflow.name}:{job} has no runner matrix")
                    self.assertLessEqual(allowed, fixed_runners, f"{workflow.name}:{job}: {allowed}")
                else:
                    self.assertIn(runner, fixed_runners, f"{workflow.name}:{job}: {runner}")

                steps = re.split(r"(?m)^\s+- (?=uses:|name:)", lines)
                checkouts = [step for step in steps if re.search(r"(?m)^\s*uses: actions/checkout@", step)]
                for checkout in checkouts:
                    self.assertRegex(checkout, r"(?m)^\s*uses: actions/checkout@[0-9a-f]{40}\b")
                    self.assertRegex(checkout, r"(?m)^\s+persist-credentials:\s*false\s*$")
            external_uses.extend(re.findall(r"(?m)^\s*-?\s*uses:\s*(\S+)", source))

        setup = (repo / ".github" / "actions" / "setup-rust" / "action.yml").read_text(encoding="utf-8")
        external_uses.extend(re.findall(r"(?m)^\s*-?\s*uses:\s*(\S+)", setup))
        for reference in external_uses:
            if reference.startswith("./"):
                continue
            self.assertRegex(reference, r"^[^@]+@[0-9a-f]{40}$",
                             f"external action must be pinned to a full commit: {reference}")

    def test_hosted_rust_matrix_macos_and_phone_lane_are_accepted(self) -> None:
        repo = ACTION.parents[3]
        source = (repo / ".github" / "workflows" / "rust.yml").read_text(encoding="utf-8")
        self.assertIn("  pull_request:\n", source)
        self.assertNotIn("contents: write", source)
        gate = "\n".join(self.job_lines(source, "gate"))
        matrix = {
            (runner, suite)
            for runner, suite in re.findall(
                r"- runner:\s*([^\s#]+)\s*\n\s+suite:\s*([^\s#]+)", gate
            )
        }
        self.assertEqual(matrix, {
            ("ubuntu-24.04", "native"),
            ("ubuntu-24.04", "wasm"),
            ("ubuntu-24.04-arm", "native"),
        })
        for workflow in ("rust.yml", "release.yml"):
            gate_source = (repo / ".github" / "workflows" / workflow).read_text(encoding="utf-8")
            gate = "\n".join(self.job_lines(gate_source, "gate"))
            self.assertIn("native-tests: ${{ matrix.suite == 'native' }}", gate, workflow)
        self.assertIn("targets: wasm32-unknown-unknown", gate)
        self.assertIn("ci-gates.sh ${{ matrix.suite }}", gate)
        self.assertIn("contents: read", source)
        macos = self.job_lines(source, "macos")
        self.assertIn("runs-on: macos-latest", "\n".join(macos))
        self.assertNotRegex("\n".join(macos), r"(?m)^\s+if:", "macOS acceptance must be active")
        self.assertIn("cargo build --release --locked -p spacedeck_cli", "\n".join(macos))
        phone = "\n".join(self.job_lines(source, "termux"))
        self.assertIn("runs-on: ubuntu-24.04-arm", phone)
        self.assertIn("github.event_name == 'workflow_dispatch' || github.ref == 'refs/heads/main'", phone)
        self.assertIn("aarch64-unknown-linux-musl", phone)
        self.assertIn("musl: true", phone)
        self.assertIn("test -x \"$binary\"", phone)
        self.assertIn("file -- \"$binary\"", phone)
        self.assertIn("sha256sum -- \"$binary\"", phone)

    def test_release_is_read_only_until_tag_only_publish_and_verifies_both_musl_targets(self) -> None:
        repo = ACTION.parents[3]
        source = (repo / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
        self.assertRegex(source, r"(?m)^  push:\n    tags:\n      - [\"']v\*\.\*\.\*[\"']")
        self.assertIn("  workflow_dispatch:", source)
        self.assertIn("permissions:\n  contents: read", source)
        publish = "\n".join(self.job_lines(source, "publish"))
        self.assertIn("if: github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')", publish)
        self.assertIn("permissions:\n      contents: write", publish)
        self.assertNotIn("contents: write", "\n".join(self.job_lines(source, "gate")))
        self.assertNotIn("contents: write", "\n".join(self.job_lines(source, "build")))
        self.assertNotIn("--draft", publish)
        crates = "\n".join(self.job_lines(source, "crates"))
        self.assertIn("if: github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')", crates)
        self.assertIn("needs: publish", crates)
        self.assertIn("environment: crates-io", crates)
        self.assertIn("permissions:\n      contents: read", crates)
        self.assertNotIn("contents: write", crates)
        self.assertIn("cargo publish --locked", crates)
        build = "\n".join(self.job_lines(source, "build"))
        target_runners = set(re.findall(
            r"- target:\s*([^\s#]+)\s*\n\s+runner:\s*([^\s#]+)", build
        ))
        self.assertEqual(target_runners, {
            ("x86_64-unknown-linux-musl", "ubuntu-24.04"),
            ("aarch64-unknown-linux-musl", "ubuntu-24.04-arm"),
            ("x86_64-apple-darwin", "macos-15-intel"),
            ("aarch64-apple-darwin", "macos-latest"),
        })
        self.assertIn("musl: true", build)
        self.assertIn("musl: ${{ matrix.musl }}", build)
        self.assertIn('MACOSX_DEPLOYMENT_TARGET: "11.0"', build)
        self.assertIn("--run-native", build)
        self.assertEqual(build.count("TARGET: ${{ matrix.target }}"), 2)
        self.assertIn("--target \"$TARGET\"", build)
        self.assertIn("--evidence \"${staging}.verification.json\"", build)

    def test_shared_rust_setup_checks_private_node_and_uses_the_repository_toolchain(self) -> None:
        repo = ACTION.parents[3]
        setup = repo / ".github" / "actions" / "setup-rust" / "action.yml"
        self.assertTrue(setup.is_file(), "shared setup-rust composite action is required")
        source = setup.read_text(encoding="utf-8")
        call_sites = (
            ("rust.yml", ("gate", "macos", "termux", "package")),
            ("release.yml", ("gate", "build", "crates")),
        )
        for workflow, jobs in call_sites:
            workflow_source = (repo / ".github" / "workflows" / workflow).read_text(encoding="utf-8")
            for job in jobs:
                self.assertIn("uses: ./.github/actions/setup-rust", "\n".join(
                    self.job_lines(workflow_source, job)
                ), f"{workflow}:{job} must use the shared Rust setup")
        bootstrap = source.index("uses: ./.github/actions/ci-environment")
        preflight = source.index("id: rust-toolchain")
        toolchain = source.index("uses: dtolnay/rust-toolchain@")
        cache = source.index("uses: Swatinem/rust-cache@")
        self.assertLess(bootstrap, preflight)
        self.assertLess(preflight, toolchain)
        self.assertLess(toolchain, cache)
        self.assertIn("toolchain: ${{ steps.rust-toolchain.outputs.toolchain }}", source)
        self.assertIn("bash .github/scripts/verify-private-node.sh", source)
        script = self.composite_run_script(source, "rust-toolchain")
        self.assertTrue(script.strip(), "toolchain preflight script missing")

        with tempfile.TemporaryDirectory(prefix="setup-rust-preflight-") as temporary:
            root = Path(temporary)
            helper = root / ".github" / "scripts" / "verify-private-node.sh"
            helper.parent.mkdir(parents=True)
            shutil.copyfile(repo / ".github" / "scripts" / "verify-private-node.sh", helper)
            private_bin = root / "owned" / "tools" / "bin"
            other_bin = root / "other" / "bin"
            private_bin.mkdir(parents=True)
            other_bin.mkdir(parents=True)
            private_node = private_bin / "node"
            other_node = other_bin / "node"
            for node in (private_node, other_node):
                node.write_text("#!/bin/sh\nprintf '%s\\n' 'v24.12.0'\n", encoding="utf-8")
                node.chmod(0o755)
            output = root / "github-output"
            github_env = root / "github-env"
            output.touch()
            github_env.touch()
            shutil.copyfile(repo / "rust-toolchain.toml", root / "rust-toolchain.toml")
            environment = os.environ.copy()
            environment.update({
                "SPACEDECK_CI_ROOT": str(root / "owned"),
                "SPACEDECK_CI_TOOLS": str(root / "owned" / "tools"),
                "SPACEDECK_VERIFY_NODE": str(private_node),
                "GITHUB_OUTPUT": str(output),
                "GITHUB_ENV": str(github_env),
                "PATH": os.pathsep.join((str(private_bin), environment["PATH"])),
            })
            accepted = subprocess.run(
                ["bash", "-c", script], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(accepted.returncode, 0, accepted.stderr)
            self.assertEqual(Path(environment["SPACEDECK_VERIFY_NODE"]), root / "owned/tools/bin/node")
            channel = re.search(
                r'(?m)^channel\s*=\s*["\']([^"\']+)["\']\s*$',
                (root / "rust-toolchain.toml").read_text(encoding="utf-8"),
            )
            self.assertIsNotNone(channel)
            self.assertEqual(output.read_text(encoding="utf-8"), f"toolchain={channel.group(1)}\n")

            environment["PATH"] = os.pathsep.join((str(other_bin), environment["PATH"]))
            mismatch = subprocess.run(
                ["bash", "-c", script], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(mismatch.returncode, 0, mismatch.stdout)


    def test_setup_action_runs_the_private_node_validator_once_after_bootstrap(self) -> None:
        setup = ACTION.parents[2] / "actions" / "setup-rust" / "action.yml"
        source = setup.read_text(encoding="utf-8")
        bootstrap = source.index("uses: ./.github/actions/ci-environment")
        validator = source.index("bash .github/scripts/verify-private-node.sh")
        rust = source.index("uses: dtolnay/rust-toolchain@")
        self.assertLess(bootstrap, validator)
        self.assertLess(validator, rust)
        self.assertEqual(source.count("bash .github/scripts/verify-private-node.sh"), 1)
        self.assertNotIn("node_path=", source)

    def test_private_node_validator_accepts_private_paths_and_rejects_invalid_selections(self) -> None:
        with tempfile.TemporaryDirectory(prefix='private Node "fixture" \\ root ') as temporary:
            root = Path(temporary)
            tools = root / "tools"
            bin_dir = tools / "bin"
            bin_dir.mkdir(parents=True)
            node = bin_dir / "node"

            def install_node(version: str) -> None:
                node.write_text(
                    "#!/bin/sh\nprintf '%s\\n' " + repr(version) + "\n",
                    encoding="utf-8",
                )
                node.chmod(0o755)

            def run_validator(*, selected: str | None = None, tools_path: str | None = None,
                              path: str | None = None) -> subprocess.CompletedProcess[str]:
                environment = {
                    "SPACEDECK_CI_ROOT": str(root),
                    "SPACEDECK_CI_TOOLS": tools_path or str(tools),
                    "SPACEDECK_VERIFY_NODE": selected or str(node),
                    "PATH": path or os.pathsep.join((str(bin_dir), "/usr/bin", "/bin")),
                }
                return subprocess.run(
                    ["bash", str(VERIFY_PRIVATE_NODE)], env=environment,
                    capture_output=True, text=True, check=False, timeout=10,
                )

            install_node("v24.12.0")
            result = run_validator()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(f"Private Node: {node} (v24.12.0)", result.stdout)

            cases: list[tuple[str, object]] = [
                ("different tools root", lambda: run_validator(tools_path=str(root / "elsewhere"))),
                ("different selected executable", lambda: run_validator(selected=str(root / "other-node"))),
                ("PATH selects another Node", lambda: run_validator(path="/usr/bin:/bin")),
            ]
            for label, invoke in cases:
                with self.subTest(case=label):
                    self.assertNotEqual(invoke().returncode, 0)

            install_node("v23.9.0")
            failed_version = run_validator()
            self.assertNotEqual(failed_version.returncode, 0)
            self.assertIn(f"Expected Node 24 at {node}, found v23.9.0", failed_version.stderr)

            install_node("v24.0.0")
            node.chmod(0o644)
            self.assertNotEqual(run_validator().returncode, 0)
            node.chmod(0o755)
            node.unlink()
            node.symlink_to("/usr/bin/true")
            self.assertNotEqual(run_validator().returncode, 0)

    def test_release_cockpit_remaps_and_verifies_build_roots(self) -> None:
        workflow = ACTION.parents[3] / ".github" / "workflows" / "release.yml"
        source = workflow.read_text(encoding="utf-8")
        steps = "\n".join(self.job_lines(source, "build")).split("\n      - ")
        build = next(step for step in steps if step.startswith("name: Build cockpit\n"))
        package = next(step for step in steps if step.startswith("name: Package and verify archive\n"))
        for step in (build, package):
            self.assertIn('rust_sysroot="$(rustc --print sysroot)"', step)
        verifier = package.split("python3 -B .github/scripts/verify-release.py", 1)[1]
        for variable in ("GITHUB_WORKSPACE", "SPACEDECK_CI_ROOT", "rust_sysroot"):
            argument = "${" + variable + ":?}"
            self.assertIn(f'--build-root "{argument}"', verifier)

if __name__ == "__main__":
    unittest.main()
