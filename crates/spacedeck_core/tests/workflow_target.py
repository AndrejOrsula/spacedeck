#!/usr/bin/env python3
"""Focused process tests for the target-side workflow authority.

The tests run the helper through the same ``python3 -c`` entry point used by
the Rust transport.  Every state root and payload lives under a temporary
directory owned by this test process.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest


ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "src" / "workflow_target.py"
CONTROL_TIMEOUT = 45
GUARD_TIMEOUT = 45


def _code() -> str:
    return SCRIPT.read_text(encoding="utf-8")


def control(request: dict, state: Path | None = None, code: str | None = None) -> tuple[int, dict, str]:
    request = dict(request)
    if state is not None:
        request.setdefault("state_base", str(state))
    proc = subprocess.run(
        [sys.executable, "-c", _code() if code is None else code, "control"],
        input=json.dumps(request),
        text=True,
        capture_output=True,
        check=False,
        timeout=CONTROL_TIMEOUT,
    )
    try:
        reply = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:  # pragma: no cover - useful failure detail
        raise AssertionError(f"invalid helper output: {proc.stdout!r}; {proc.stderr}") from exc
    return proc.returncode, reply, proc.stderr


def guard(context: dict, argv: list[str], stdin: bytes = b"", code: str | None = None) -> subprocess.CompletedProcess:
    encoded = base64.b64encode(json.dumps(context).encode("utf-8")).decode("ascii")
    try:
        return subprocess.run(
            [sys.executable, "-c", _code() if code is None else code, "guard", encoded, "--", *argv],
            input=stdin,
            capture_output=True,
            check=False,
            timeout=GUARD_TIMEOUT,
        )
    except subprocess.TimeoutExpired as exc:  # pragma: no cover - cleanup signal
        raise AssertionError(f"guard exceeded {GUARD_TIMEOUT}s") from exc


def escaped_payload(ready: Path, parent_exit: Path, parent_done: Path, release: Path) -> str:
    return textwrap.dedent(
        f"""
        import os
        import pathlib
        import time

        ready = pathlib.Path({str(ready)!r})
        parent_exit = pathlib.Path({str(parent_exit)!r})
        parent_done = pathlib.Path({str(parent_done)!r})
        release = pathlib.Path({str(release)!r})
        child = os.fork()
        if child == 0:
            os.setsid()
            pid = os.getpid()
            with open("/proc/%s/stat" % pid, encoding="ascii") as stream:
                value = stream.read(4096)
            start = int(value[value.rfind(")") + 2 :].split()[19])
            ready.write_text(str(pid) + ":" + str(start), encoding="ascii")
            while not release.exists():
                time.sleep(0.01)
            os._exit(0)
        while not parent_exit.exists():
            time.sleep(0.01)
        parent_done.write_text(str(os.getpid()), encoding="ascii")
        os._exit(0)
        """
    )


def stubborn_payload(
    ready: Path,
    parent_exit: Path,
    parent_done: Path,
    term_seen: Path,
    release: Path,
) -> str:
    return textwrap.dedent(
        f"""
        import os
        import pathlib
        import signal
        import time

        ready = pathlib.Path({str(ready)!r})
        parent_exit = pathlib.Path({str(parent_exit)!r})
        parent_done = pathlib.Path({str(parent_done)!r})
        term_seen = pathlib.Path({str(term_seen)!r})
        release = pathlib.Path({str(release)!r})

        def ignore_term(_signum, _frame):
            term_seen.write_text("seen", encoding="ascii")

        child = os.fork()
        if child == 0:
            os.setsid()
            signal.signal(signal.SIGTERM, ignore_term)
            pid = os.getpid()
            with open("/proc/%s/stat" % pid, encoding="ascii") as stream:
                value = stream.read(4096)
            start = int(value[value.rfind(")") + 2 :].split()[19])
            ready.write_text(str(pid) + ":" + str(start), encoding="ascii")
            while not release.exists():
                time.sleep(0.01)
            os._exit(0)
        while not parent_exit.exists():
            time.sleep(0.01)
        parent_done.write_text(str(os.getpid()), encoding="ascii")
        os._exit(0)
        """
    )


def post_spawn_failure_code(ready: Path, observed: Path, release: Path) -> str:
    injected = textwrap.dedent(
        f"""
        def injected_popen(argv):
            child = os.fork()
            if child == 0:
                os.setsid()
                pid = os.getpid()
                with open("/proc/%s/stat" % pid, encoding="ascii") as stream:
                    value = stream.read(4096)
                start = int(value[value.rfind(")") + 2 :].split()[19])
                with open({str(ready)!r}, "w", encoding="ascii") as stream:
                    stream.write(str(pid) + ":" + str(start))
                while not os.path.exists({str(release)!r}):
                    time.sleep(0.01)
                os._exit(0)
            while not os.path.exists({str(observed)!r}):
                time.sleep(0.01)
            raise OSError("injected post-spawn failure")

        subprocess.Popen = injected_popen
        """
    )
    marker = 'if __name__ == "__main__":'
    return _code().replace(marker, injected + "\n" + marker, 1)


def durability_trace_code(log: Path) -> str:
    """The helper with every directory creation and fsync appended to ``log``.

    Each record is ``mkdir <path>`` or ``fsync <path>``; an fsync is named by
    the path its descriptor resolves to, so a test can tell which directory
    entry was made durable and in what order.
    """
    injected = textwrap.dedent(
        f"""
        _traced_mkdir = os.mkdir
        _traced_fsync = os.fsync

        def _trace(kind, path):
            with open({str(log)!r}, "a", encoding="utf-8") as stream:
                stream.write(kind + " " + path + "\\n")

        def traced_mkdir(path, *args, **kwargs):
            _traced_mkdir(path, *args, **kwargs)
            _trace("mkdir", os.path.abspath(path))

        def traced_fsync(fd):
            _traced_fsync(fd)
            _trace("fsync", os.readlink("/proc/self/fd/%d" % fd))

        os.mkdir = traced_mkdir
        os.fsync = traced_fsync
        """
    )
    marker = 'if __name__ == "__main__":'
    return _code().replace(marker, injected + "\n" + marker, 1)


def wait_for(path: Path, description: str) -> None:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {description}: {path}")


def ready_identity(path: Path) -> tuple[int, int]:
    fields = path.read_text(encoding="ascii").strip().split(":")
    if len(fields) != 2:
        raise AssertionError(f"invalid process identity in {path}: {fields!r}")
    return int(fields[0]), int(fields[1])


def proc_start(pid: int) -> int | None:
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii") as stream:
            value = stream.read(4096)
    except OSError:
        return None
    close = value.rfind(")")
    fields = value[close + 2 :].split() if close >= 0 else []
    try:
        return int(fields[19])
    except (IndexError, ValueError):
        return None


def pidfd_supported() -> bool:
    return callable(getattr(os, "pidfd_open", None)) and callable(getattr(signal, "pidfd_send_signal", None))


def open_owned_pidfd(pid: int, expected_start: int) -> int:
    try:
        pidfd_open = os.pidfd_open
        pidfd_send_signal = signal.pidfd_send_signal
    except AttributeError as exc:  # pragma: no cover - Linux test requirement
        raise AssertionError("workflow process tests require pidfd support") from exc
    del pidfd_send_signal
    fd = pidfd_open(pid)
    if proc_start(pid) != expected_start:
        os.close(fd)
        raise AssertionError(f"process start identity changed for pid {pid}")
    return fd


def pidfd_alive(pidfd: int | None) -> bool:
    if pidfd is None:
        return False
    poller = select.poll()
    poller.register(pidfd, select.POLLIN | select.POLLHUP | select.POLLERR)
    return not bool(poller.poll(0))


def send_pidfd(pidfd: int | None, signum: signal.Signals) -> None:
    if pidfd is None:
        return
    try:
        signal.pidfd_send_signal(pidfd, signum)
    except ProcessLookupError:
        pass


def cleanup_escaped_fixture(
    running: subprocess.Popen,
    controller_pidfd: int | None,
    child_pidfd: int | None,
    parent_exit: Path,
    release: Path,
) -> None:
    release.touch()
    parent_exit.touch()
    deadline = time.monotonic() + 5
    while pidfd_alive(child_pidfd) and time.monotonic() < deadline:
        time.sleep(0.01)
    if pidfd_alive(child_pidfd):
        send_pidfd(child_pidfd, signal.SIGKILL)
    if running.poll() is None:
        try:
            running.wait(timeout=5)
        except subprocess.TimeoutExpired:
            running.kill()
            running.wait(timeout=5)
    if pidfd_alive(controller_pidfd):
        send_pidfd(controller_pidfd, signal.SIGKILL)
    for pidfd in (child_pidfd, controller_pidfd):
        if pidfd is not None:
            os.close(pidfd)


class WorkflowTargetTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="spacedeck-workflow-")
        self.state = Path(self.tmp.name) / "state"
        code, reply, stderr = control({"action": "query", "host": "local"}, self.state)
        self.assertEqual((code, stderr), (0, ""))
        self.identity = reply
        self.base = {
            "host": "local",
            "machine_id": reply["machine_id"],
            "boot_id": reply["boot_id"],
            "owner": "driver-a",
            "operation_id": "op-1",
            "attempt_id": "attempt-1",
            "source_digest": "a" * 64,
            "parameters_digest": "b" * 64,
            "token_digest": "c" * 64,
            "ttl_seconds": 60,
        }

    def tearDown(self) -> None:
        try:
            code, reply, _ = control({"action": "query", "host": "local"}, self.state)
            lease = reply.get("lease") if code == 0 else None
            if lease is not None and lease["state"] not in ("fenced", "released"):
                request = {
                    "action": "fence",
                    "state_base": str(self.state),
                    "host": "local",
                    **{field: lease[field] for field in (
                        "machine_id", "boot_id", "lease_id", "owner", "operation_id", "attempt_id",
                        "source_digest", "parameters_digest", "generation",
                    )},
                }
                control(request, self.state)
        except (AssertionError, OSError, subprocess.TimeoutExpired, KeyError, TypeError, ValueError):
            pass
        self.tmp.cleanup()

    def acquire(self, **changes: object) -> tuple[int, dict, str]:
        request = dict(self.base)
        request.update(changes)
        request["action"] = "acquire"
        return control(request, self.state)

    def query(self) -> tuple[int, dict, str]:
        return control({"action": "query", "host": "local"}, self.state)

    def context(self, **changes: object) -> dict:
        reply = self.query()[1]
        lease = reply["lease"]
        context = {
            "state_base": str(self.state),
            "host": "local",
            "machine_id": lease["machine_id"],
            "boot_id": lease["boot_id"],
            "lease_id": lease["lease_id"],
            "owner": lease["owner"],
            "operation_id": lease["operation_id"],
            "attempt_id": lease["attempt_id"],
            "source_digest": lease["source_digest"],
            "parameters_digest": lease["parameters_digest"],
            "generation": lease["generation"],
            "stage_id": "stage-1",
            "ttl_seconds": 60,
            "external_work": False,
        }
        context.update(changes)
        return context

    def marker_path(self, stage_id: str = "stage-1") -> Path:
        lease = self.query()[1]["lease"]
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        stage_dir = workflow / "stages" / hashlib.sha256(lease["lease_id"].encode()).hexdigest()
        name = hashlib.sha256((lease["lease_id"] + "\0" + stage_id).encode()).hexdigest() + ".json"
        return stage_dir / name

    def assert_external_work_blocks(self) -> None:
        lease = self.query()[1]["lease"]
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, _ = control(release, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")

        fence = dict(self.base, action="fence", state_base=str(self.state))
        fence.update(lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, _ = control(fence, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "external_work_uncertain")

        replacement = dict(
            self.base,
            action="acquire",
            token_digest="d" * 64,
            operation_id="op-2",
            attempt_id="attempt-2",
        )
        code, reply, _ = control(replacement, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")

    def test_query_is_read_only_and_public_response_has_no_token(self) -> None:
        self.assertFalse(self.state.exists())
        code, reply, _ = self.query()
        self.assertEqual(code, 0)
        self.assertIsNone(reply["lease"])
        self.assertFalse(self.state.exists())
        self.acquire()
        reply = self.query()[1]
        self.assertNotIn("token_digest", reply["lease"])

    def test_query_advertises_required_workflow_capabilities(self) -> None:
        code, reply, stderr = self.query()
        self.assertEqual(code, 0, stderr)
        self.assertIsInstance(reply.get("capabilities"), list)
        self.assertTrue({"subreaper-v1", "external-work-v1"}.issubset(reply["capabilities"]))

    def test_external_work_success_proves_external_quiescence_and_releases(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "external-success"
        result = guard(self.context(stage_id=stage_id, external_work=True), ["sh", "-c", "exit 0"])
        self.assertEqual(result.returncode, 0)

        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], True)
        self.assertEqual(marker["state"], "completed")
        self.assertEqual(marker["quiescence"], "external-success-v1")
        self.assertEqual(self.query()[1]["lease"]["stages"][0]["state"], "completed")

        lease = self.query()[1]["lease"]
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, stderr = control(release, self.state)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(reply["lease"]["state"], "released")

    def test_acquire_requires_actual_identity_and_bounded_ttl(self) -> None:
        for ttl in (0, 29, 3601):
            code, reply, _ = self.acquire(ttl_seconds=ttl)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "invalid_ttl")
        code, reply, _ = self.acquire(machine_id="0" * 64)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "identity_mismatch")

    def test_retry_and_token_conflict(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        retry = self.acquire()
        self.assertEqual(retry[0], 0)
        self.assertEqual(first[1]["lease"]["lease_id"], retry[1]["lease"]["lease_id"])
        code, reply, _ = self.acquire(operation_id="different")
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "token_conflict")

    def test_retry_after_fence_returns_terminal_and_new_token_can_acquire(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        lease = first[1]["lease"]
        request = dict(self.base, action="fence", state_base=str(self.state))
        request.update(lease_id=lease["lease_id"], generation=lease["generation"])
        fenced = control(request, self.state)
        self.assertEqual(fenced[0], 0)
        self.assertEqual(fenced[1]["lease"]["state"], "fenced")
        token_path = (
            self.state / self.identity["machine_id"] / "workflow-v1" / "tokens"
            / (hashlib.sha256(self.base["token_digest"].encode()).hexdigest() + ".json")
        )
        self.assertEqual(json.loads(token_path.read_text(encoding="utf-8"))["lease"]["state"], "fenced")
        current_request = dict(request, generation=fenced[1]["lease"]["generation"])
        code, reply, _ = control(current_request, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "authority_mismatch")
        repeated = control(request, self.state)
        self.assertEqual(repeated[0], 0)
        self.assertEqual(repeated[1]["lease"]["generation"], fenced[1]["lease"]["generation"])
        retry = self.acquire()
        self.assertEqual(retry[0], 0)
        self.assertEqual(retry[1]["lease"]["lease_id"], lease["lease_id"])
        self.assertEqual(retry[1]["lease"]["state"], "fenced")
        replacement = self.acquire(token_digest="d" * 64, operation_id="op-2", attempt_id="attempt-2")
        self.assertEqual(replacement[0], 0)
        self.assertEqual(replacement[1]["lease"]["state"], "active")

    def test_same_stable_token_new_attempt_waits_for_fence_and_keeps_history(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        mismatched = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(mismatched[0], 2)
        self.assertEqual(mismatched[1]["error"]["code"], "busy")
        old = first[1]["lease"]
        fence = dict(self.base, action="fence", state_base=str(self.state), lease_id=old["lease_id"], generation=old["generation"])
        self.assertEqual(control(fence, self.state)[0], 0)
        second = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(second[0], 0)
        self.assertEqual(second[1]["lease"]["state"], "active")
        self.assertNotEqual(second[1]["lease"]["lease_id"], old["lease_id"])
        old_retry = self.acquire()
        self.assertEqual(old_retry[0], 0)
        self.assertEqual(old_retry[1]["lease"]["lease_id"], old["lease_id"])
        self.assertEqual(old_retry[1]["lease"]["state"], "fenced")
        second_retry = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(second_retry[0], 0)
        self.assertEqual(second_retry[1]["lease"]["lease_id"], second[1]["lease"]["lease_id"])

    def test_release_allows_new_attempt_and_preserves_terminal_retry(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        first_lease = first[1]["lease"]
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=first_lease["lease_id"], generation=first_lease["generation"])
        self.assertEqual(control(release, self.state)[0], 0)
        second = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(second[0], 0)
        self.assertEqual(second[1]["lease"]["state"], "active")
        old_retry = self.acquire()
        self.assertEqual(old_retry[0], 0)
        self.assertEqual(old_retry[1]["lease"]["lease_id"], first_lease["lease_id"])
        self.assertEqual(old_retry[1]["lease"]["state"], "released")

    def test_missing_token_record_repairs_exact_active_lease(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        token_path = (
            self.state / self.identity["machine_id"] / "workflow-v1" / "tokens"
            / (hashlib.sha256(self.base["token_digest"].encode()).hexdigest() + ".json")
        )
        token_path.unlink()
        retry = self.acquire()
        self.assertEqual(retry[0], 0)
        self.assertEqual(retry[1]["lease"]["lease_id"], first[1]["lease"]["lease_id"])
        mismatched = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(mismatched[0], 2)
        self.assertEqual(mismatched[1]["error"]["code"], "busy")

    def test_missing_token_terminal_replays_exact_and_refuses_new_attempt(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        lease = first[1]["lease"]
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=lease["lease_id"], generation=lease["generation"])
        self.assertEqual(control(release, self.state)[0], 0)
        token_path = (
            self.state / self.identity["machine_id"] / "workflow-v1" / "tokens"
            / (hashlib.sha256(self.base["token_digest"].encode()).hexdigest() + ".json")
        )
        token_path.unlink()
        retry = self.acquire()
        self.assertEqual(retry[0], 0)
        self.assertEqual(retry[1]["lease"]["lease_id"], lease["lease_id"])
        self.assertEqual(retry[1]["lease"]["state"], "released")
        new_attempt = self.acquire(owner="driver-b", attempt_id="attempt-2")
        self.assertEqual(new_attempt[0], 2)
        self.assertEqual(new_attempt[1]["error"]["code"], "token_history_missing")

    def test_token_history_capacity_refuses_new_attempt_and_keeps_old_retry(self) -> None:
        first = self.acquire()
        self.assertEqual(first[0], 0)
        lease = first[1]["lease"]
        fence = dict(self.base, action="fence", state_base=str(self.state))
        fence.update(lease_id=lease["lease_id"], generation=lease["generation"])
        self.assertEqual(control(fence, self.state)[0], 0)
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        token_path = workflow / "tokens" / (hashlib.sha256(self.base["token_digest"].encode()).hexdigest() + ".json")
        record = json.loads(token_path.read_text(encoding="utf-8"))
        current = record["lease"]
        record["history"] = [
            {
                **current,
                "lease_id": f"wf-history-{index}",
                "attempt_id": f"history-attempt-{index}",
                "generation": index + 1,
            }
            for index in range(128)
        ]
        token_path.write_text(json.dumps(record), encoding="utf-8")
        token_path.chmod(0o600)
        before_lease = lease_path.read_bytes()
        before_token = token_path.read_bytes()
        new_attempt = self.acquire(owner="driver-b", attempt_id="attempt-new")
        self.assertEqual(new_attempt[0], 2)
        self.assertEqual(new_attempt[1]["error"]["code"], "token_history_full")
        self.assertEqual(lease_path.read_bytes(), before_lease)
        self.assertEqual(token_path.read_bytes(), before_token)
        old_retry = self.acquire(attempt_id="history-attempt-0")
        self.assertEqual(old_retry[0], 0)
        self.assertEqual(old_retry[1]["lease"]["lease_id"], "wf-history-0")
        self.assertEqual(old_retry[1]["lease"]["state"], "fenced")

    def test_expiry_is_uncertain_read_only_and_blocks_mutation(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        lease_path = self.state / self.identity["machine_id"] / "workflow-v1" / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        stored["expires_at"] = time.time() - 1
        stored["expires_mono"] = 0
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)
        code, reply, _ = self.query()
        self.assertEqual(code, 0)
        self.assertEqual(reply["lease"]["state"], "uncertain")
        self.assertEqual(json.loads(lease_path.read_text(encoding="utf-8"))["state"], "active")
        renew = dict(self.context(), action="renew", ttl_seconds=60)
        code, reply, _ = control(renew, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "expired")
        replacement = dict(self.base, action="acquire", token_digest="d" * 64, operation_id="op-2", attempt_id="attempt-2")
        code, reply, _ = control(replacement, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")
        blocked = guard(self.context(), ["sh", "-c", "exit 0"])
        self.assertEqual(blocked.returncode, 2)

    def test_reconcile_uses_target_boot_transition_and_full_context(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        old_boot = "0" * 32
        stored["boot_id"] = old_boot
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)
        request = {
            "action": "reconcile",
            "state_base": str(self.state),
            "host": "local",
            "machine_id": stored["machine_id"],
            "boot_id": old_boot,
            "old_boot_id": old_boot,
            "lease_id": stored["lease_id"],
            "owner": stored["owner"],
            "operation_id": stored["operation_id"],
            "attempt_id": stored["attempt_id"],
            "source_digest": stored["source_digest"],
            "parameters_digest": stored["parameters_digest"],
            "generation": stored["generation"],
            "proof": "reboot",
            "processes_absent": False,
        }
        code, reply, _ = control(request, self.state)
        self.assertEqual(code, 0)
        self.assertEqual(reply["lease"]["state"], "fenced")
        self.assertEqual(reply["lease"]["generation"], stored["generation"] + 1)

    def test_reconcile_same_boot_cannot_use_caller_proof(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        lease = self.query()[1]["lease"]
        request = dict(self.base, action="reconcile", state_base=str(self.state), proof="reboot", processes_absent=True)
        request.update({field: lease[field] for field in (
            "machine_id", "boot_id", "lease_id", "owner", "operation_id", "attempt_id",
            "source_digest", "parameters_digest", "generation",
        )})
        code, reply, _ = control(request, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "uncertain")

    def test_fence_reconciles_prior_boot_without_caller_proof(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        old_boot = "0" * 32
        stored["boot_id"] = old_boot
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)
        request = dict(self.base, action="fence", state_base=str(self.state), boot_id=old_boot)
        request.update({field: stored[field] for field in (
            "machine_id", "lease_id", "owner", "operation_id", "attempt_id",
            "source_digest", "parameters_digest", "generation",
        )})
        code, reply, _ = control(request, self.state)
        self.assertEqual(code, 0)
        self.assertEqual(reply["boot_id"], self.identity["boot_id"])
        self.assertEqual(reply["lease"]["boot_id"], old_boot)
        self.assertEqual(reply["lease"]["state"], "fenced")
        self.assertEqual(reply["lease"]["generation"], stored["generation"] + 1)

    def test_corrupt_state_is_rejected(self) -> None:
        self.acquire()
        record = next((self.state / self.identity["machine_id"] / "workflow-v1").glob("*.json"))
        record.write_text("{broken", encoding="utf-8")
        code, reply, _ = self.query()
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "corrupt_state")

    def test_duplicate_json_keys_are_rejected_in_state_control_and_guard(self) -> None:
        self.acquire()
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        lease_path.write_text('{"schema":"spacedeck/workflow-v1","schema":"spacedeck/workflow-v1"}', encoding="utf-8")
        lease_path.chmod(0o600)
        code, reply, _ = self.query()
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "corrupt_state")

        control_process = subprocess.run(
            [sys.executable, "-c", _code(), "control"],
            input=b'{"action":"query","host":"local","host":"local"}',
            capture_output=True,
            check=False,
            timeout=CONTROL_TIMEOUT,
        )
        self.assertEqual(control_process.returncode, 2)
        self.assertEqual(json.loads(control_process.stdout)["error"]["code"], "invalid_json")

        encoded = base64.b64encode(b'{"state_base":"/tmp/state","state_base":"/tmp/state"}').decode("ascii")
        guard_process = subprocess.run(
            [sys.executable, "-c", _code(), "guard", encoded, "--", "true"],
            capture_output=True,
            check=False,
            timeout=GUARD_TIMEOUT,
        )
        self.assertEqual(guard_process.returncode, 2)
        self.assertEqual(json.loads(guard_process.stderr)["error"]["code"], "invalid_json")

    def test_python_version_floor_is_enforced(self) -> None:
        bootstrap = f"import sys; sys.version_info = (3, 8); exec(compile({_code()!r}, 'workflow_target.py', 'exec'))"
        process = subprocess.run(
            [sys.executable, "-c", bootstrap, "control"],
            input=b'{"action":"query","host":"local"}',
            capture_output=True,
            check=False,
            timeout=CONTROL_TIMEOUT,
        )
        self.assertEqual(process.returncode, 2)
        self.assertEqual(json.loads(process.stdout)["error"]["code"], "unsupported_platform")

    def test_owner_generation_and_boot_checks(self) -> None:
        self.acquire()
        lease = self.query()[1]["lease"]
        for action in ("renew", "fence", "release"):
            request = {
                "action": action,
                "host": "local",
                "lease_id": lease["lease_id"],
                "owner": "wrong",
                "operation_id": lease["operation_id"],
                "attempt_id": lease["attempt_id"],
                "source_digest": lease["source_digest"],
                "parameters_digest": lease["parameters_digest"],
                "machine_id": lease["machine_id"],
                "boot_id": lease["boot_id"],
                "generation": lease["generation"],
                "ttl_seconds": 60,
            }
            code, reply, _ = control(request, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "authority_mismatch")

    def test_guard_preserves_stdio_and_duplicate_stage(self) -> None:
        self.acquire()
        marker = Path(self.tmp.name) / "count"
        script = f"printf 'out'; printf 'err' >&2; printf x >> {marker}; exit 7"
        first = guard(self.context(), ["sh", "-c", script], b"input")
        self.assertEqual(first.returncode, 7)
        self.assertEqual(first.stdout, b"out")
        self.assertEqual(first.stderr, b"err")
        self.assertEqual(marker.read_text(encoding="utf-8"), "x")
        public_stage = self.query()[1]["lease"]["stages"][0]
        self.assertEqual(public_stage["exit"], 7)
        self.assertNotIn("exit_code", public_stage)
        stored = json.loads(self.marker_path().read_text(encoding="utf-8"))
        self.assertIs(stored["external_work"], False)
        self.assertEqual(stored["quiescence"], "subreaper-v1")
        duplicate = guard(self.context(), ["sh", "-c", script], b"again")
        self.assertEqual(duplicate.returncode, 7)
        self.assertEqual(marker.read_text(encoding="utf-8"), "x")
        different = guard(self.context(), ["sh", "-c", "exit 0"])
        self.assertEqual(different.returncode, 2)

    def test_created_directories_are_durable_before_work_starts(self) -> None:
        # A crash may drop a directory entry whose parent was never fsynced.
        # A lost stage directory reads as "no stages" to reboot fencing, so
        # every directory the authority creates must be named durably in its
        # parent before the marker inside it, and the payload, can count.
        log = Path(self.tmp.name) / "trace"
        code = durability_trace_code(log)
        self.assertEqual(control(dict(self.base, action="acquire"), self.state, code)[0], 0)
        payload = f"printf 'payload -\\n' >> {log}"
        self.assertEqual(guard(self.context(), ["sh", "-c", payload], b"", code).returncode, 0)
        events = [tuple(line.split(" ", 1)) for line in log.read_text(encoding="utf-8").splitlines()]
        created = [index for index, (kind, _) in enumerate(events) if kind == "mkdir"]
        stages = str(self.marker_path().parent)
        self.assertIn(("mkdir", str(self.state)), events)
        self.assertIn(("mkdir", stages), events)
        payload_at = events.index(("payload", "-"))
        for index in created:
            path = events[index][1]
            parent_synced = [
                later for later in range(index + 1, len(events))
                if events[later] == ("fsync", os.path.dirname(path))
            ]
            self.assertTrue(parent_synced, f"parent of {path} never fsynced after mkdir: {events}")
            self.assertLess(parent_synced[0], payload_at, f"parent of {path} synced after work began")

    def test_duplicate_stage_cannot_switch_external_work_policy(self) -> None:
        self.acquire()
        stage_id = "policy-bound"
        argv = ["sh", "-c", "exit 0"]
        first = guard(self.context(stage_id=stage_id, external_work=False), argv)
        self.assertEqual(first.returncode, 0)
        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], False)

        duplicate = guard(self.context(stage_id=stage_id, external_work=True), argv)
        self.assertEqual(duplicate.returncode, 2)
        self.assertEqual(json.loads(duplicate.stderr)["error"]["code"], "stage_conflict")
        unchanged = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(unchanged["external_work"], False)

    def test_guard_waits_for_background_group_process(self) -> None:
        self.acquire()
        started = time.monotonic()
        result = guard(self.context(), ["sh", "-c", "sleep 0.35 & wait"])
        self.assertEqual(result.returncode, 0)
        self.assertGreaterEqual(time.monotonic() - started, 0.25)

    def test_guard_maps_payload_signal_to_shell_status(self) -> None:
        self.acquire()
        result = guard(self.context(), ["sh", "-c", "kill -TERM $$"])
        self.assertEqual(result.returncode, 143)
        duplicate = guard(self.context(), ["sh", "-c", "kill -TERM $$"])
        self.assertEqual(duplicate.returncode, 143)

    def test_external_work_nonzero_stays_uncertain_and_blocks_mutation(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "external-failed"
        result = guard(self.context(stage_id=stage_id, external_work=True), ["sh", "-c", "exit 7"])
        self.assertEqual(result.returncode, 7)
        self.assertEqual(self.query()[1]["lease"]["state"], "uncertain")

        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], True)
        self.assertEqual(marker["state"], "uncertain")
        self.assertIsNone(marker["quiescence"])
        self.assert_external_work_blocks()

    def test_external_work_interruption_stays_uncertain_and_blocks_mutation(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "external-interrupted"
        result = guard(self.context(stage_id=stage_id, external_work=True), ["sh", "-c", "kill -TERM $$"])
        self.assertEqual(result.returncode, 143)

        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], True)
        self.assertEqual(marker["state"], "uncertain")
        self.assertIsNone(marker["quiescence"])
        self.assert_external_work_blocks()

    def test_fence_closes_admission_until_long_stage_stops(self) -> None:
        self.acquire()
        ctx = self.context(stage_id="long")
        encoded = base64.b64encode(json.dumps(ctx).encode()).decode()
        running = subprocess.Popen(
            [sys.executable, "-c", _code(), "guard", encoded, "--", "sh", "-c", "trap '' TERM; sleep 30"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        fence_process = None
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if self.query()[1]["lease"]["stages"]:
                    break
                time.sleep(0.01)
            lease = self.query()[1]["lease"]
            self.assertTrue(lease["stages"], "guard never registered its stage")
            request = dict(self.base)
            request.update(
                state_base=str(self.state),
                action="fence",
                lease_id=lease["lease_id"],
                generation=lease["generation"],
                machine_id=lease["machine_id"],
                boot_id=lease["boot_id"],
            )
            replacement = dict(self.base)
            replacement.update(token_digest="d" * 64, operation_id="op-2", attempt_id="attempt-2")
            fence_process = subprocess.Popen(
                [sys.executable, "-c", _code(), "control"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            fence_process.stdin.write((json.dumps(request) + "\n").encode())
            fence_process.stdin.close()
            fence_process.stdin = None
            observed_block = False
            deadline = time.monotonic() + 1.0
            while fence_process.poll() is None and time.monotonic() < deadline:
                blocked, blocked_reply, _ = control({"action": "acquire", **replacement}, self.state)
                if blocked == 2 and blocked_reply["error"]["code"] in ("busy", "fence_timeout"):
                    observed_block = True
                    break
                time.sleep(0.02)
            self.assertTrue(observed_block)
            fence_output, fence_error = fence_process.communicate(timeout=10)
            self.assertEqual(fence_process.returncode, 0, fence_error.decode())
            reply = json.loads(fence_output)
            self.assertGreater(reply["lease"]["generation"], lease["generation"])
            running.wait(timeout=10)
            self.assertNotEqual(running.returncode, 0)
            self.assertEqual(control({"action": "acquire", **replacement}, self.state)[0], 0)
        finally:
            if fence_process is not None and fence_process.poll() is None:
                fence_process.kill()
                fence_process.communicate(timeout=5)
            if running.poll() is None:
                running.kill()
            try:
                running.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                running.kill()
                running.communicate(timeout=5)

    def test_driver_death_retains_target_ownership_until_fence(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        context = self.context(stage_id="orphan")
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        driver = subprocess.Popen(
            [sys.executable, "-c", _code(), "guard", encoded, "--", "sh", "-c", "trap '' TERM; sleep 30"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                lease = self.query()[1]["lease"]
                if any(stage["state"] == "running" for stage in lease["stages"]):
                    break
                time.sleep(0.02)
            self.assertTrue(any(stage["state"] == "running" for stage in self.query()[1]["lease"]["stages"]))
            driver.kill()
            driver.wait(timeout=5)
            lease = self.query()[1]["lease"]
            replacement = dict(self.base, action="acquire", token_digest="d" * 64, operation_id="op-2", attempt_id="attempt-2")
            blocked, blocked_reply, _ = control(replacement, self.state)
            self.assertEqual(blocked, 2)
            self.assertEqual(blocked_reply["error"]["code"], "busy")
            fence = dict(self.base, action="fence", state_base=str(self.state))
            fence.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, stderr = control(fence, self.state)
            self.assertEqual(code, 0, stderr)
            self.assertEqual(reply["lease"]["state"], "fenced")
            self.assertEqual(control(replacement, self.state)[0], 0)
        finally:
            if driver.poll() is None:
                driver.kill()
            try:
                driver.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.communicate(timeout=5)

    def test_guard_waits_for_escaped_child_before_completion(self) -> None:
        self.assertTrue(pidfd_supported(), "workflow cleanup requires pidfd support")
        self.assertEqual(self.acquire()[0], 0)
        ready = Path(self.tmp.name) / "escaped-ready"
        parent_exit = Path(self.tmp.name) / "escaped-parent-exit"
        parent_done = Path(self.tmp.name) / "escaped-parent-done"
        release = Path(self.tmp.name) / "escaped-release"
        payload = escaped_payload(ready, parent_exit, parent_done, release)
        context = self.context(stage_id="escaped-child")
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        running = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _code(),
                "guard",
                encoded,
                "--",
                sys.executable,
                "-c",
                payload,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_pid = None
        child_pidfd = None
        controller_pid = None
        controller_pidfd = None
        try:
            wait_for(ready, "escaped child readiness")
            child_pid, child_start = ready_identity(ready)
            child_pidfd = open_owned_pidfd(child_pid, child_start)
            self.assertNotEqual(child_pid, os.getpid())

            deadline = time.monotonic() + 5
            controller_start = None
            while time.monotonic() < deadline:
                stage = self.query()[1]["lease"]["stages"][0]
                controller_pid = stage.get("controller_pid")
                controller_start = stage.get("controller_start")
                if stage["state"] == "running" and controller_pid is not None and controller_start is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("timed out waiting for controller readiness")
            controller_pidfd = open_owned_pidfd(controller_pid, controller_start)
            self.assertTrue(pidfd_alive(child_pidfd))
            self.assertNotEqual(controller_pid, os.getpid())

            parent_exit.touch()
            wait_for(parent_done, "escaped payload parent exit")
            deadline = time.monotonic() + 1
            while running.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertIsNone(running.poll(), "guard completed while escaped child was alive")
            self.assertTrue(pidfd_alive(child_pidfd))

            lease = self.query()[1]["lease"]
            release_request = dict(self.base, action="release", state_base=str(self.state))
            release_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, _ = control(release_request, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")

            replacement = dict(
                self.base,
                action="acquire",
                token_digest="d" * 64,
                operation_id="op-2",
                attempt_id="attempt-2",
            )
            code, reply, _ = control(replacement, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")

            release.touch()
            self.assertEqual(running.wait(timeout=5), 0)
            released = control(release_request, self.state)
            self.assertEqual(released[0], 0)
            self.assertEqual(released[1]["lease"]["state"], "released")
            acquired = control(replacement, self.state)
            self.assertEqual(acquired[0], 0)
            self.assertEqual(acquired[1]["lease"]["state"], "active")
        finally:
            cleanup_escaped_fixture(running, controller_pidfd, child_pidfd, parent_exit, release)

    def test_fence_waits_for_setsid_child_and_escalates_to_kill(self) -> None:
        self.assertTrue(pidfd_supported(), "workflow cleanup requires pidfd support")
        self.assertEqual(self.acquire()[0], 0)
        ready = Path(self.tmp.name) / "stubborn-ready"
        parent_exit = Path(self.tmp.name) / "stubborn-parent-exit"
        parent_done = Path(self.tmp.name) / "stubborn-parent-done"
        term_seen = Path(self.tmp.name) / "stubborn-term-seen"
        release = Path(self.tmp.name) / "stubborn-release"
        payload = stubborn_payload(ready, parent_exit, parent_done, term_seen, release)
        context = self.context(stage_id="fence-setsid-child")
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        running = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _code(),
                "guard",
                encoded,
                "--",
                sys.executable,
                "-c",
                payload,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_pid = None
        child_pidfd = None
        controller_pid = None
        controller_pidfd = None
        fence_process = None
        try:
            wait_for(ready, "stubborn child readiness")
            child_pid, child_start = ready_identity(ready)
            child_pidfd = open_owned_pidfd(child_pid, child_start)
            self.assertNotEqual(child_pid, os.getpid())

            deadline = time.monotonic() + 5
            controller_start = None
            while time.monotonic() < deadline:
                stage = self.query()[1]["lease"]["stages"][0]
                controller_pid = stage.get("controller_pid")
                controller_start = stage.get("controller_start")
                if stage["state"] == "running" and controller_pid is not None and controller_start is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("timed out waiting for controller readiness")
            controller_pidfd = open_owned_pidfd(controller_pid, controller_start)
            self.assertNotEqual(controller_pid, os.getpid())

            parent_exit.touch()
            wait_for(parent_done, "stubborn payload parent exit")
            lease = self.query()[1]["lease"]
            fence_request = dict(self.base, action="fence", state_base=str(self.state))
            fence_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            fence_process = subprocess.Popen(
                [sys.executable, "-c", _code(), "control"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            assert fence_process.stdin is not None
            fence_process.stdin.write((json.dumps(fence_request) + "\n").encode())
            fence_process.stdin.close()
            fence_process.stdin = None

            wait_for(term_seen, "TERM delivery to stubborn child")
            self.assertTrue(pidfd_alive(child_pidfd))
            self.assertTrue(pidfd_alive(controller_pidfd))
            self.assertIsNone(fence_process.poll(), "fence completed before KILL escalation")

            replacement = dict(
                self.base,
                action="acquire",
                token_digest="d" * 64,
                operation_id="op-2",
                attempt_id="attempt-2",
            )
            code, reply, _ = control(replacement, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")

            output, error = fence_process.communicate(timeout=15)
            self.assertEqual(fence_process.returncode, 0, error.decode())
            reply = json.loads(output)
            self.assertEqual(reply["lease"]["state"], "fenced")
            self.assertFalse(pidfd_alive(child_pidfd))
            self.assertEqual(running.wait(timeout=5), 143)
            observed = self.query()[1]["lease"]
            self.assertEqual(observed["state"], "fenced")
            self.assertEqual(observed["stages"][0]["state"], "fenced")
            acquired = control(replacement, self.state)
            self.assertEqual(acquired[0], 0)
            self.assertEqual(acquired[1]["lease"]["state"], "active")
        finally:
            if fence_process is not None and fence_process.poll() is None:
                fence_process.kill()
                fence_process.communicate(timeout=5)
            cleanup_escaped_fixture(running, controller_pidfd, child_pidfd, parent_exit, release)

    def test_controller_death_with_escaped_child_stays_uncertain(self) -> None:
        self.assertTrue(pidfd_supported(), "workflow cleanup requires pidfd support")
        self.assertEqual(self.acquire()[0], 0)
        ready = Path(self.tmp.name) / "escaped-ready"
        parent_exit = Path(self.tmp.name) / "escaped-parent-exit"
        parent_done = Path(self.tmp.name) / "escaped-parent-done"
        release = Path(self.tmp.name) / "escaped-release"
        payload = escaped_payload(ready, parent_exit, parent_done, release)
        context = self.context(stage_id="controller-loss-escaped")
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        running = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _code(),
                "guard",
                encoded,
                "--",
                sys.executable,
                "-c",
                payload,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_pid = None
        child_pidfd = None
        controller_pid = None
        controller_pidfd = None

        try:
            wait_for(ready, "escaped child readiness")
            child_pid, child_start = ready_identity(ready)
            child_pidfd = open_owned_pidfd(child_pid, child_start)
            self.assertNotEqual(child_pid, os.getpid())

            deadline = time.monotonic() + 5
            controller_start = None
            while time.monotonic() < deadline:
                stage = self.query()[1]["lease"]["stages"][0]
                controller_pid = stage.get("controller_pid")
                controller_start = stage.get("controller_start")
                if stage["state"] == "running" and controller_pid is not None and controller_start is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("timed out waiting for controller readiness")
            controller_pidfd = open_owned_pidfd(controller_pid, controller_start)
            self.assertTrue(pidfd_alive(child_pidfd))
            self.assertNotEqual(controller_pid, os.getpid())

            send_pidfd(controller_pidfd, signal.SIGKILL)
            parent_exit.touch()
            wait_for(parent_done, "escaped payload parent exit")
            self.assertEqual(running.wait(timeout=5), 137)
            self.assertTrue(pidfd_alive(child_pidfd))

            lease = self.query()[1]["lease"]
            release_request = dict(self.base, action="release", state_base=str(self.state))
            release_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, _ = control(release_request, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")

            fence_request = dict(self.base, action="fence", state_base=str(self.state))
            fence_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, _ = control(fence_request, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "uncertain")
            self.assertTrue(pidfd_alive(child_pidfd))

            replacement = dict(
                self.base,
                action="acquire",
                token_digest="d" * 64,
                operation_id="op-2",
                attempt_id="attempt-2",
            )
            code, reply, _ = control(replacement, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")
        finally:
            cleanup_escaped_fixture(running, controller_pidfd, child_pidfd, parent_exit, release)

    def test_external_work_controller_loss_stays_uncertain_and_blocks_mutation(self) -> None:
        self.assertTrue(pidfd_supported(), "workflow cleanup requires pidfd support")
        self.assertEqual(self.acquire()[0], 0)
        ready = Path(self.tmp.name) / "external-lost-ready"
        parent_exit = Path(self.tmp.name) / "external-lost-parent-exit"
        parent_done = Path(self.tmp.name) / "external-lost-parent-done"
        release = Path(self.tmp.name) / "external-lost-release"
        payload = escaped_payload(ready, parent_exit, parent_done, release)
        stage_id = "external-lost-controller"
        context = self.context(stage_id=stage_id, external_work=True)
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        running = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _code(),
                "guard",
                encoded,
                "--",
                sys.executable,
                "-c",
                payload,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_pidfd = None
        controller_pidfd = None
        try:
            wait_for(ready, "external-work child readiness")
            child_pid, child_start = ready_identity(ready)
            child_pidfd = open_owned_pidfd(child_pid, child_start)

            deadline = time.monotonic() + 5
            controller_pid = None
            controller_start = None
            while time.monotonic() < deadline:
                stage = self.query()[1]["lease"]["stages"][0]
                controller_pid = stage.get("controller_pid")
                controller_start = stage.get("controller_start")
                if stage["state"] == "running" and controller_pid is not None and controller_start is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("timed out waiting for external-work controller readiness")
            controller_pidfd = open_owned_pidfd(controller_pid, controller_start)
            self.assertTrue(pidfd_alive(child_pidfd))

            send_pidfd(controller_pidfd, signal.SIGKILL)
            parent_exit.touch()
            wait_for(parent_done, "external-work payload parent exit")
            self.assertEqual(running.wait(timeout=5), 137)
            self.assertTrue(pidfd_alive(child_pidfd))

            marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
            self.assertIs(marker["external_work"], True)
            self.assertIsNone(marker.get("quiescence"))
            self.assert_external_work_blocks()
            self.assertEqual(self.query()[1]["lease"]["state"], "uncertain")
        finally:
            cleanup_escaped_fixture(running, controller_pidfd, child_pidfd, parent_exit, release)

    def test_post_spawn_popen_failure_stays_uncertain(self) -> None:
        self.assertTrue(pidfd_supported(), "workflow cleanup requires pidfd support")
        self.assertEqual(self.acquire()[0], 0)
        ready = Path(self.tmp.name) / "post-spawn-ready"
        observed = Path(self.tmp.name) / "post-spawn-observed"
        parent_exit = Path(self.tmp.name) / "post-spawn-parent-exit"
        release = Path(self.tmp.name) / "post-spawn-release"
        context = self.context(stage_id="post-spawn-failure")
        encoded = base64.b64encode(json.dumps(context).encode()).decode()
        running = subprocess.Popen(
            [
                sys.executable,
                "-c",
                post_spawn_failure_code(ready, observed, release),
                "guard",
                encoded,
                "--",
                "true",
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        child_pid = None
        child_pidfd = None
        controller_pid = None
        controller_pidfd = None
        try:
            wait_for(ready, "post-spawn child readiness")
            child_pid, child_start = ready_identity(ready)
            child_pidfd = open_owned_pidfd(child_pid, child_start)
            self.assertNotEqual(child_pid, os.getpid())
            deadline = time.monotonic() + 5
            controller_start = None
            while time.monotonic() < deadline:
                stage = self.query()[1]["lease"]["stages"][0]
                controller_pid = stage.get("controller_pid")
                controller_start = stage.get("controller_start")
                if controller_pid is not None and controller_start is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("timed out waiting for controller readiness")
            controller_pidfd = open_owned_pidfd(controller_pid, controller_start)
            self.assertNotEqual(controller_pid, os.getpid())
            self.assertTrue(pidfd_alive(child_pidfd))
            observed.touch()
            self.assertNotEqual(running.wait(timeout=5), 0)

            observed = self.query()[1]["lease"]
            self.assertEqual(observed["stages"][0]["state"], "uncertain")
            lease = observed
            release_request = dict(self.base, action="release", state_base=str(self.state))
            release_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, _ = control(release_request, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")
            replacement = dict(
                self.base,
                action="acquire",
                token_digest="d" * 64,
                operation_id="op-2",
                attempt_id="attempt-2",
            )
            code, reply, _ = control(replacement, self.state)
            self.assertEqual(code, 2)
            self.assertEqual(reply["error"]["code"], "busy")
            self.assertTrue(pidfd_alive(child_pidfd))

            fence_request = dict(self.base, action="fence", state_base=str(self.state))
            fence_request.update(lease_id=lease["lease_id"], generation=lease["generation"])
            code, reply, _ = control(fence_request, self.state)
            self.assertEqual(code, 2)
            self.assertIn(reply["error"]["code"], ("uncertain", "fence_timeout"))
            self.assertTrue(pidfd_alive(child_pidfd))
        finally:
            cleanup_escaped_fixture(running, controller_pidfd, child_pidfd, parent_exit, release)

    def test_pending_marker_stays_uncertain(self) -> None:
        self.acquire()
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_id = self.query()[1]["lease"]["lease_id"]
        marker = workflow / "stages" / hashlib.sha256(lease_id.encode()).hexdigest() / "pending.json"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.parent.chmod(0o700)
        marker.write_text(
            json.dumps({
                "schema": "spacedeck/workflow-v1",
                "stage_id": "pending",
                "state": "launching",
                "lease_id": lease_id,
                "generation": 1,
                "argv_digest": "e" * 64,
                "external_work": False,
            }),
            encoding="utf-8",
        )
        marker.chmod(0o600)
        lease = self.query()[1]["lease"]
        request = dict(self.base)
        request.update(action="fence", lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, _ = control(request, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "uncertain")

    def test_legacy_terminal_marker_blocks_until_reboot_reconcile(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "legacy-terminal"
        result = guard(self.context(stage_id=stage_id), ["sh", "-c", "exit 0"])
        self.assertEqual(result.returncode, 0)

        lease = self.query()[1]["lease"]
        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        stage_dir = workflow / "stages" / hashlib.sha256(lease["lease_id"].encode()).hexdigest()
        marker_path = stage_dir / (
            hashlib.sha256((lease["lease_id"] + "\0" + stage_id).encode()).hexdigest() + ".json"
        )
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        self.assertEqual(marker["state"], "completed")
        self.assertIs(marker["external_work"], False)
        self.assertIn("quiescence", marker)
        marker.pop("quiescence")
        marker_path.write_text(json.dumps(marker), encoding="utf-8")
        marker_path.chmod(0o600)

        observed = self.query()[1]["lease"]
        self.assertEqual(observed["stages"][0]["state"], "uncertain")
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, _ = control(release, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")
        replacement = dict(
            self.base,
            action="acquire",
            token_digest="d" * 64,
            operation_id="op-2",
            attempt_id="attempt-2",
        )
        code, reply, _ = control(replacement, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")

        lease_path = workflow / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        old_boot = "0" * 32
        stored["boot_id"] = old_boot
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)
        reconcile = dict(self.base, action="reconcile", state_base=str(self.state), boot_id=old_boot)
        reconcile.update(
            lease_id=stored["lease_id"],
            old_boot_id=old_boot,
            generation=stored["generation"],
        )
        code, reply, _ = control(reconcile, self.state)
        self.assertEqual(code, 0)
        self.assertEqual(reply["lease"]["state"], "fenced")
        self.assertEqual(reply["lease"]["generation"], stored["generation"] + 1)
        self.assertEqual(reply["lease"]["stages"][0]["state"], "fenced")
        acquired = control(replacement, self.state)
        self.assertEqual(acquired[0], 0)
        self.assertEqual(acquired[1]["lease"]["state"], "active")

    def test_external_work_reboot_fence_and_reconcile_stay_uncertain(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "external-reboot"
        result = guard(self.context(stage_id=stage_id, external_work=True), ["sh", "-c", "exit 7"])
        self.assertEqual(result.returncode, 7)
        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], True)
        self.assertEqual(marker["state"], "uncertain")

        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        old_boot = "0" * 32
        stored["boot_id"] = old_boot
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)

        fence = dict(self.base, action="fence", state_base=str(self.state), boot_id=old_boot)
        fence.update(lease_id=stored["lease_id"], generation=stored["generation"])
        code, reply, _ = control(fence, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "external_work_uncertain")
        unchanged = json.loads(lease_path.read_text(encoding="utf-8"))
        self.assertEqual(unchanged["state"], "active")
        self.assertEqual(unchanged["generation"], stored["generation"])

        reconcile = dict(self.base, action="reconcile", state_base=str(self.state), boot_id=old_boot)
        reconcile.update(
            lease_id=stored["lease_id"],
            old_boot_id=old_boot,
            generation=stored["generation"],
        )
        code, reply, _ = control(reconcile, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "external_work_uncertain")
        marker = json.loads(self.marker_path(stage_id).read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], True)
        self.assertEqual(marker["state"], "uncertain")

        replacement = dict(
            self.base,
            action="acquire",
            token_digest="d" * 64,
            operation_id="op-2",
            attempt_id="attempt-2",
        )
        code, reply, _ = control(replacement, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")

    def test_legacy_marker_missing_external_policy_stays_unknown_after_reboot(self) -> None:
        self.assertEqual(self.acquire()[0], 0)
        stage_id = "legacy-unknown-policy"
        result = guard(self.context(stage_id=stage_id), ["sh", "-c", "exit 0"])
        self.assertEqual(result.returncode, 0)
        marker_path = self.marker_path(stage_id)
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        self.assertIs(marker["external_work"], False)
        marker.pop("external_work")
        marker_path.write_text(json.dumps(marker), encoding="utf-8")
        marker_path.chmod(0o600)

        observed = self.query()[1]
        self.assertEqual(observed["lease"]["stages"][0]["state"], "uncertain")
        lease = observed["lease"]
        release = dict(self.base, action="release", state_base=str(self.state))
        release.update(lease_id=lease["lease_id"], generation=lease["generation"])
        code, reply, _ = control(release, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "busy")

        workflow = self.state / self.identity["machine_id"] / "workflow-v1"
        lease_path = workflow / "lease.json"
        stored = json.loads(lease_path.read_text(encoding="utf-8"))
        old_boot = "0" * 32
        stored["boot_id"] = old_boot
        lease_path.write_text(json.dumps(stored), encoding="utf-8")
        lease_path.chmod(0o600)

        fence = dict(self.base, action="fence", state_base=str(self.state), boot_id=old_boot)
        fence.update(lease_id=stored["lease_id"], generation=stored["generation"])
        code, reply, _ = control(fence, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "external_work_uncertain")
        reconcile = dict(self.base, action="reconcile", state_base=str(self.state), boot_id=old_boot)
        reconcile.update(
            lease_id=stored["lease_id"],
            old_boot_id=old_boot,
            generation=stored["generation"],
        )
        code, reply, _ = control(reconcile, self.state)
        self.assertEqual(code, 2)
        self.assertEqual(reply["error"]["code"], "external_work_uncertain")
        self.assertNotIn("external_work", json.loads(marker_path.read_text(encoding="utf-8")))

    def test_independent_state_bases_can_acquire(self) -> None:
        other = Path(self.tmp.name) / "other"
        request = dict(self.base, action="acquire")
        self.assertEqual(control(request, self.state)[0], 0)
        self.assertEqual(control(request, other)[0], 0)


if __name__ == "__main__":
    unittest.main()
