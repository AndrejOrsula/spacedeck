#!/usr/bin/env python3
"""Linux-only target authority embedded by spacedeck's Rust transport."""
from __future__ import annotations

import base64
import binascii
import errno
import fcntl
import hashlib
import json
import math
import os
import signal
import stat
import subprocess
import sys
import time

SCHEMA = "spacedeck/workflow-v1"
MAX_RECORD = 1 << 20
MAX_STAGES = 128
MAX_TOKEN_HISTORY = 128
LOCK_WAIT = 30.0
FENCE_WAIT = 10.0
MIN_TTL, MAX_TTL, DEFAULT_TTL = 30, 3600, 60
POLL, TERM_GRACE = 0.05, 2.0
WAIT_ALL_CHILDREN = 0x40000000  # Linux __WALL includes non-SIGCHLD clone children.
QUIESCENCE_PROOFS = ("subreaper-v1", "not-started-v1", "reboot-v1", "external-success-v1")
CAPABILITIES = ("subreaper-v1", "external-work-v1")
IDENTITY = ("host", "machine_id", "boot_id", "lease_id", "owner", "operation_id", "attempt_id", "source_digest", "parameters_digest")
CONTEXT = IDENTITY + ("generation",)
TOKEN = ("host", "operation_id", "source_digest", "parameters_digest", "token_digest")


class Failure(Exception):
    def __init__(self, code: str, message: str):
        self.code, self.message = code, message


class DuplicateKeyError(ValueError):
    """Raised when a JSON object repeats a member name."""


def reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise DuplicateKeyError(f"duplicate JSON key: {key}")
        value[key] = item
    return value


def parse_json(raw: bytes | str, code: str) -> object:
    try:
        if isinstance(raw, bytes):
            raw = raw.decode()
        return json.loads(raw, object_pairs_hook=reject_duplicate_keys)
    except DuplicateKeyError as exc:
        fail(code, str(exc))
    except (UnicodeError, json.JSONDecodeError) as exc:
        fail(code, f"invalid state JSON: {exc}" if code == "corrupt_state" else str(exc))


def fail(code: str, message: str) -> None:
    raise Failure(code, message)


def text(value: object, name: str, limit: int = 256) -> str:
    if not isinstance(value, str) or not value or len(value) > limit:
        fail("invalid_request", f"{name} must be a bounded non-empty string")
    if any(ord(c) < 32 or ord(c) == 127 for c in value):
        fail("invalid_request", f"{name} contains a control character")
    return value


def digest(value: object, name: str) -> str:
    value = text(value, name, 64)
    if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        fail("invalid_request", f"{name} must be a lowercase SHA-256 digest")
    return value


def integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        fail("invalid_request", f"{name} must be an integer")
    return value


def ttl(value: object, optional: bool = False) -> int:
    if value is None and optional:
        return DEFAULT_TTL
    value = integer(value, "ttl_seconds")
    if not MIN_TTL <= value <= MAX_TTL:
        fail("invalid_ttl", f"ttl_seconds must be between {MIN_TTL} and {MAX_TTL}")
    return value


def identity() -> tuple[str, str]:
    if sys.version_info < (3, 9):
        fail("unsupported_platform", "workflow-v1 requires Python 3.9 or newer")
    if not sys.platform.startswith("linux") or not hasattr(fcntl, "flock"):
        fail("unsupported_platform", "workflow-v1 requires Linux advisory locking and /proc")
    try:
        with open("/proc/mounts", encoding="ascii") as stream:
            for line in stream:
                fields = line.split()
                if len(fields) >= 4 and fields[1] == "/proc":
                    options = set(fields[3].split(","))
                    if any(option.startswith("hidepid=") and option != "hidepid=0" for option in options):
                        fail("unsupported_platform", "workflow-v1 requires visible /proc process identities")
                    break
            else:
                fail("unsupported_platform", "cannot identify the /proc mount")
    except (OSError, UnicodeError) as exc:
        fail("unsupported_platform", f"cannot inspect /proc capability: {exc}")
    try:
        with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as stream:
            boot = stream.read(128).strip().lower()
    except OSError as exc:
        fail("unsupported_platform", f"cannot read boot identity: {exc}")
    machine = ""
    for path in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
        try:
            info = os.lstat(path)
            if not stat.S_ISREG(info.st_mode):
                continue
            with open(path, encoding="ascii") as stream:
                machine = stream.read(128).strip().lower()
            if machine:
                break
        except (OSError, UnicodeError):
            continue
    if not machine or not boot or any(c not in "0123456789abcdef-" for c in machine + boot):
        fail("unsupported_platform", "Linux machine or boot identity is unavailable")
    return machine, boot


def uptime() -> float:
    try:
        with open("/proc/uptime", encoding="ascii") as stream:
            value = float(stream.read(64).split()[0])
            if not math.isfinite(value) or value < 0:
                raise ValueError("invalid uptime")
            return value
    except (OSError, ValueError, IndexError) as exc:
        fail("unsupported_platform", f"cannot read monotonic Linux uptime: {exc}")


def host(value: object) -> str:
    value = text(value, "host")
    if value != value.strip() or "/" in value or "\\" in value or value in (".", ".."):
        fail("invalid_request", "host is not canonical")
    return value


def state_base(value: object | None, create: bool) -> str:
    if value is None:
        value = os.path.expanduser("~/.local/state/spacedeck")
    value = text(value, "state_base", 4096)
    if not os.path.isabs(value) or any(part in (".", "..") for part in value.split(os.sep)):
        fail("unsafe_root", "state_base must be absolute and normalized")
    value = os.path.abspath(value)
    current = os.sep
    for part in value.split(os.sep)[1:]:
        current = os.path.join(current, part)
        try:
            info = os.lstat(current)
        except FileNotFoundError:
            if not create:
                return value
            make_dir(current)
            info = os.lstat(current)
        except OSError as exc:
            fail("unsafe_root", f"cannot inspect state root: {exc}")
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            fail("unsafe_root", "state root contains a symlink or non-directory")
        if current == value and info.st_uid != os.getuid():
            fail("unsafe_root", "state root is not user-owned")
        if info.st_mode & 0o002 and not info.st_mode & stat.S_ISVTX:
            fail("unsafe_root", "state root is writable by other users")
        if create and current == value and info.st_mode & 0o022:
            fail("unsafe_root", "state root must not be group-writable")
    return value


def sync_dir(path: str) -> None:
    """Flushes a directory so the entries it names survive a crash."""
    try:
        dfd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError as exc:
        fail("state_io", f"cannot sync state directory: {exc}")


def make_dir(path: str) -> None:
    """Creates a private directory whose name in its parent is durable.

    A new directory is only an entry in its parent until the parent is
    flushed: a crash could drop a fresh stage directory together with the
    marker inside it, and markers() reads an absent directory as no stages.
    The parent is flushed even when another process won the creation race,
    because that process may not have flushed it yet.
    """
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    sync_dir(os.path.dirname(path))


def private_dir(path: str) -> None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        make_dir(path)
        info = os.lstat(path)
    except OSError as exc:
        fail("unsafe_root", f"cannot inspect workflow directory: {exc}")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        fail("unsafe_root", "workflow directory is not private")


def paths(base: object | None, machine: str, create: bool) -> str:
    root = state_base(base, create)
    namespace = os.path.join(root, machine, "workflow-v1")
    if create:
        private_dir(os.path.dirname(namespace))
        private_dir(namespace)
        private_dir(os.path.join(namespace, "stages"))
        private_dir(os.path.join(namespace, "tokens"))
    else:
        for path in (os.path.dirname(namespace), namespace):
            if os.path.lexists(path):
                private_dir(path)
        stages = os.path.join(namespace, "stages")
        if os.path.lexists(stages):
            private_dir(stages)
    return namespace


def json_bytes(value: object) -> bytes:
    try:
        data = json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode()
    except (TypeError, ValueError) as exc:
        fail("invalid_json", str(exc))
    if len(data) > MAX_RECORD:
        fail("record_too_large", "record exceeds 1 MiB")
    return data


def read_file(path: str) -> bytes | None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_io", str(exc))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        fail("unsafe_root", "state record is not a private regular file")
    if info.st_size > MAX_RECORD:
        fail("record_too_large", "state record exceeds 1 MiB")
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        checked = os.fstat(fd)
        if not stat.S_ISREG(checked.st_mode) or checked.st_uid != os.getuid() or checked.st_mode & 0o077:
            os.close(fd)
            fail("unsafe_root", "state record changed to an unsafe file")
        data = os.read(fd, MAX_RECORD + 1)
        os.close(fd)
    except OSError as exc:
        fail("state_io", str(exc))
    if len(data) > MAX_RECORD:
        fail("record_too_large", "state record exceeds 1 MiB")
    return data


def read_json(path: str, required: bool = False) -> dict | None:
    data = read_file(path)
    if data is None:
        if required:
            fail("missing_state", "state record is absent")
        return None
    value = parse_json(data, "corrupt_state")
    if not isinstance(value, dict) or value.get("schema") != SCHEMA:
        fail("corrupt_state", "state schema is invalid")
    return value


def write_json(path: str, value: dict) -> None:
    data = json_bytes(value)
    directory = os.path.dirname(path)
    try:
        info = os.lstat(directory)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            fail("unsafe_root", "state parent is not a directory")
        old = os.lstat(path)
        if stat.S_ISLNK(old.st_mode):
            fail("unsafe_root", "state record is a symlink")
    except FileNotFoundError:
        pass
    temporary = os.path.join(directory, f".tmp-{os.getpid()}-{os.urandom(8).hex()}")
    fd = -1
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        written = 0
        while written < len(data):
            written += os.write(fd, data[written:])
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(temporary, path)
        sync_dir(directory)
    except Failure:
        raise
    except OSError as exc:
        fail("state_io", f"atomic publication failed: {exc}")
    finally:
        if fd >= 0:
            os.close(fd)
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


class Lock:
    def __init__(self, path: str, write: bool):
        flags = (os.O_RDWR if write else os.O_RDONLY) | getattr(os, "O_NOFOLLOW", 0)
        try:
            self.fd = os.open(path, flags | (os.O_CREAT if write else 0), 0o600)
        except FileNotFoundError:
            fail("missing_state" if not write else "state_io", "workflow lock is absent")
        except OSError as exc:
            fail("state_io", f"cannot open workflow lock: {exc}")
        info = os.fstat(self.fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            os.close(self.fd)
            fail("unsafe_root", "workflow lock is not private")
        deadline = time.monotonic() + LOCK_WAIT
        mode = (fcntl.LOCK_EX if write else fcntl.LOCK_SH) | fcntl.LOCK_NB
        while True:
            try:
                fcntl.flock(self.fd, mode)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    os.close(self.fd)
                    fail("lock_timeout", "workflow lock wait exceeded 30 seconds")
                time.sleep(POLL)
            except OSError as exc:
                os.close(self.fd)
                fail("state_io", str(exc))

    def close(self) -> None:
        if self.fd >= 0:
            fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
            self.fd = -1

    def __enter__(self) -> "Lock":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def lease_path(namespace: str) -> str:
    return os.path.join(namespace, "lease.json")


def token_path(namespace: str, token_digest: str) -> str:
    name = hashlib.sha256(token_digest.encode()).hexdigest()
    return os.path.join(namespace, "tokens", name + ".json")


def stage_path(namespace: str, lease_id: str, stage_id: str) -> str:
    name = hashlib.sha256((lease_id + "\0" + stage_id).encode()).hexdigest()
    return os.path.join(stage_dir(namespace, lease_id), name + ".json")


def stage_dir(namespace: str, lease_id: str) -> str:
    name = hashlib.sha256(lease_id.encode()).hexdigest()
    return os.path.join(namespace, "stages", name)


def validate_lease(value: dict) -> None:
    if value.get("schema") != SCHEMA:
        fail("corrupt_state", "lease schema is invalid")
    for field in IDENTITY:
        text(value.get(field), field)
    digest(value.get("source_digest"), "source_digest")
    digest(value.get("parameters_digest"), "parameters_digest")
    digest(value.get("token_digest"), "token_digest")
    if isinstance(value.get("generation"), bool) or not isinstance(value.get("generation"), int) or value["generation"] < 1:
        fail("corrupt_state", "lease generation is invalid")
    if not isinstance(value.get("expires_at"), (int, float)) or not math.isfinite(value["expires_at"]):
        fail("corrupt_state", "lease expiry is invalid")
    if not isinstance(value.get("expires_mono"), (int, float)) or not math.isfinite(value["expires_mono"]):
        fail("corrupt_state", "lease monotonic expiry is invalid")
    if value.get("state") not in ("active", "fencing", "fenced", "uncertain", "released"):
        fail("corrupt_state", "lease state is invalid")


def stable_token_match(lease: dict, given: dict) -> bool:
    return all(lease.get(field) == given.get(field) for field in TOKEN)


def attempt_match(lease: dict, given: dict) -> bool:
    return all(lease.get(field) == given.get(field) for field in (
        "host", "machine_id", "owner", "operation_id", "attempt_id",
        "source_digest", "parameters_digest", "token_digest",
    ))


def token_candidates(record: dict) -> list[dict]:
    if record.get("schema") != SCHEMA or not isinstance(record.get("lease"), dict):
        fail("corrupt_state", "token record is invalid")
    if digest(record.get("token_digest"), "token_digest") != record["token_digest"]:
        fail("corrupt_state", "token record fingerprint is invalid")
    values = [record["lease"]]
    history = record.get("history", [])
    if not isinstance(history, list) or len(history) > MAX_TOKEN_HISTORY:
        fail("corrupt_state", "token history is invalid")
    values.extend(history)
    for value in values:
        if not isinstance(value, dict):
            fail("corrupt_state", "token history entry is invalid")
        validate_lease(value)
        if value["token_digest"] != record["token_digest"]:
            fail("corrupt_state", "token history fingerprint is invalid")
    return values


def token_history(lease: dict, previous: dict | None = None, prior: list[dict] | None = None) -> list[dict]:
    values = []
    values.extend(prior or [])
    if previous is not None:
        values.extend(token_candidates(previous))
    history = []
    seen = {lease["lease_id"]}
    for value in values:
        if value["lease_id"] in seen:
            continue
        seen.add(value["lease_id"])
        history.append(value)
    if len(history) > MAX_TOKEN_HISTORY:
        fail("token_history_full", "token history capacity is exhausted")
    return history


def write_token(namespace: str, lease: dict, previous: dict | None = None, prior: list[dict] | None = None) -> None:
    history = token_history(lease, previous, prior)
    record = {"schema": SCHEMA, "token_digest": lease["token_digest"], "lease": lease}
    if history:
        record["history"] = history
    write_json(token_path(namespace, lease["token_digest"]), record)


def validate_stage(value: dict) -> None:
    if value.get("schema") != SCHEMA:
        fail("corrupt_state", "stage schema is invalid")
    text(value.get("stage_id"), "stage_id", 128)
    text(value.get("lease_id"), "lease_id")
    if value.get("boot_id") is not None:
        text(value.get("boot_id"), "boot_id", 128)
    digest(value.get("argv_digest"), "argv_digest")
    if value.get("state") not in ("launching", "running", "completed", "failed", "fenced", "uncertain"):
        fail("corrupt_state", "stage state is invalid")
    if isinstance(value.get("generation"), bool) or not isinstance(value.get("generation"), int) or value["generation"] < 1:
        fail("corrupt_state", "stage generation is invalid")
    for field in ("controller_pid", "controller_start", "pgid", "payload_pid", "payload_start"):
        current = value.get(field)
        if current is not None and (isinstance(current, bool) or not isinstance(current, int) or current < 1):
            fail("corrupt_state", f"stage {field} is invalid")
    if value.get("exit_code") is not None and (isinstance(value["exit_code"], bool) or not isinstance(value["exit_code"], int) or not 0 <= value["exit_code"] <= 255):
        fail("corrupt_state", "stage exit code is invalid")
    if value.get("quiescence") is not None and value["quiescence"] not in QUIESCENCE_PROOFS:
        fail("corrupt_state", "stage quiescence proof is invalid")
    if "external_work" in value and not isinstance(value["external_work"], bool):
        fail("corrupt_state", "stage external_work policy is invalid")


def markers(namespace: str, lease_id: str | None = None) -> list[dict]:
    if lease_id is None:
        return []
    directory = stage_dir(namespace, lease_id)
    if not os.path.lexists(directory):
        return []
    private_dir(directory)
    try:
        entries = sorted(name for name in os.listdir(directory) if name.endswith(".json"))
    except FileNotFoundError:
        return []
    except OSError as exc:
        fail("state_io", str(exc))
    if len(entries) > MAX_STAGES:
        fail("record_too_large", "workflow has more than 128 stage markers")
    result = []
    for name in entries:
        value = read_json(os.path.join(directory, name), True)
        validate_stage(value)
        if value["lease_id"] == lease_id:
            result.append(value)
    return result


def stage_quiescent(value: dict) -> bool:
    if value["state"] not in ("completed", "failed", "fenced"):
        return False
    external = value.get("external_work")
    if not isinstance(external, bool):
        # Older markers did not distinguish process-tree and daemon work.
        return False
    proof = value.get("quiescence")
    if proof == "not-started-v1":
        return True
    if external:
        return proof == "external-success-v1"
    return proof in ("subreaper-v1", "reboot-v1")


def active(value: list[dict]) -> list[dict]:
    return [item for item in value if not stage_quiescent(item)]


def require_reboot_quiescence(value: list[dict]) -> None:
    if any(item.get("external_work") is not False for item in active(value)):
        fail("external_work_uncertain", "reboot cannot prove external workflow work stopped; daemon-specific terminal evidence is required")


def public_stage(value: dict) -> dict:
    result = {"stage_id": value["stage_id"], "state": value["state"]}
    if value["state"] in ("completed", "failed", "fenced") and active([value]):
        result["state"] = "uncertain"
    if value.get("exit_code") is not None:
        result["exit"] = value["exit_code"]
    for field in ("controller_pid", "controller_start", "pgid", "payload_pid", "payload_start"):
        if value.get(field) is not None:
            result[field] = value[field]
    if value.get("boot_id") is not None:
        result["boot_id"] = value["boot_id"]
    if isinstance(value.get("external_work"), bool):
        result["external_work"] = value["external_work"]
    return result


def public_lease(value: dict, stage_values: list[dict]) -> dict:
    stages = [public_stage(item) for item in sorted(stage_values, key=lambda item: item["stage_id"])]
    state = value["state"]
    if any(item["state"] == "uncertain" for item in stages) or state in ("released", "fenced") and active(stage_values):
        state = "uncertain"
    return {
        "host": value["host"], "lease_id": value["lease_id"], "owner": value["owner"], "operation_id": value["operation_id"],
        "attempt_id": value["attempt_id"], "source_digest": value["source_digest"], "parameters_digest": value["parameters_digest"],
        "generation": value["generation"], "machine_id": value["machine_id"], "boot_id": value["boot_id"],
        "state": state, "expires_at": value["expires_at"],
        "stages": stages,
    }


def lease_expired(value: dict, actual: tuple[str, str]) -> bool:
    """Conservatively enforce both persisted wall and boot-scoped deadlines."""
    if value["boot_id"] != actual[1]:
        return True
    return value["expires_at"] <= time.time() or value["expires_mono"] <= uptime()


def lease_view(value: dict, actual: tuple[str, str]) -> dict:
    """Return an uncertain read-only view when active authority cannot be used."""
    view = dict(value)
    if value["state"] == "active" and lease_expired(value, actual):
        view["state"] = "uncertain"
    return view


def reply(host_name: str, machine: str, boot: str, lease: dict | None, stage_values: list[dict] = []) -> dict:
    return {"schema": SCHEMA, "ok": True, "host": host_name, "machine_id": machine, "boot_id": boot,
            "capabilities": list(CAPABILITIES),
            "lease": None if lease is None else public_lease(lease, stage_values)}


def context(value: dict) -> dict:
    result = {}
    for field in CONTEXT:
        current = value.get(field)
        if field in ("machine_id", "boot_id"):
            current = text(current, field, 128)
        elif field in ("source_digest", "parameters_digest"):
            current = digest(current, field)
        elif field == "generation":
            current = integer(current, field)
            if current < 1:
                fail("invalid_request", "generation must be positive")
        else:
            current = text(current, field)
        result[field] = current
    return result


def check(lease: dict, value: dict, actual: tuple[str, str]) -> None:
    validate_lease(lease)
    given = context(value)
    if given["machine_id"] != actual[0] or given["boot_id"] != actual[1]:
        fail("identity_mismatch", "machine or boot identity does not match target")
    if any(lease.get(field) != given.get(field) for field in CONTEXT):
        fail("authority_mismatch", "lease identity or generation does not match")


def acquire(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host"))
    machine, boot = actual
    given = {"host": name, "machine_id": text(request.get("machine_id"), "machine_id", 128), "boot_id": text(request.get("boot_id"), "boot_id", 128),
             "owner": text(request.get("owner"), "owner"), "operation_id": text(request.get("operation_id"), "operation_id"), "attempt_id": text(request.get("attempt_id"), "attempt_id"),
             "source_digest": digest(request.get("source_digest"), "source_digest"), "parameters_digest": digest(request.get("parameters_digest"), "parameters_digest"),
             "token_digest": digest(request.get("token_digest"), "token_digest")}
    if given["machine_id"] != machine or given["boot_id"] != boot:
        fail("identity_mismatch", "acquire machine or boot identity does not match target")
    lifetime = ttl(request.get("ttl_seconds"))
    namespace = paths(request.get("state_base"), machine, True)
    with Lock(os.path.join(namespace, "lock"), True):
        old_token = read_json(token_path(namespace, given["token_digest"]))
        lease = read_json(lease_path(namespace))
        if lease is not None:
            validate_lease(lease)
        if old_token is not None:
            candidates = token_candidates(old_token)
            if any(not stable_token_match(saved, given) for saved in candidates):
                fail("token_conflict", "token fingerprint is bound to another workflow")
            exact = next((saved for saved in candidates if attempt_match(saved, given)), None)
            if exact is not None:
                if lease is not None and lease["lease_id"] == exact["lease_id"]:
                    if lease["state"] == "active" and lease_expired(lease, actual):
                        fail("uncertain", "workflow lease has expired or belongs to a prior boot")
                    return reply(name, machine, boot, lease, markers(namespace, lease["lease_id"]))
                if exact["state"] in ("active", "fencing", "uncertain"):
                    fail("token_conflict", "token refers to stale active workflow ownership")
                return reply(name, machine, boot, exact, markers(namespace, exact["lease_id"]))
            if lease is not None:
                if lease["state"] not in ("fenced", "released") or active(markers(namespace, lease["lease_id"])):
                    fail("busy", "another workflow owns this target")
                generation = lease["generation"] + 1
                prior = [lease] if stable_token_match(lease, given) else []
            else:
                generation = max(saved["generation"] for saved in candidates) + 1
                prior = []
        elif lease is not None:
            if lease["state"] == "active":
                if stable_token_match(lease, given) and attempt_match(lease, given) and lease["boot_id"] == boot:
                    write_token(namespace, lease)
                    if lease_expired(lease, actual):
                        fail("uncertain", "workflow lease has expired or belongs to a prior boot")
                    return reply(name, machine, boot, lease, markers(namespace, lease["lease_id"]))
                fail("busy", "another workflow owns this target")
            if lease["state"] not in ("fenced", "released") or active(markers(namespace, lease["lease_id"])):
                fail("busy", "another workflow owns this target")
            if stable_token_match(lease, given):
                if attempt_match(lease, given):
                    return reply(name, machine, boot, lease, markers(namespace, lease["lease_id"]))
                fail("token_history_missing", "token history is absent for a new attempt")
            generation = lease["generation"] + 1
            prior = [lease] if stable_token_match(lease, given) else []
        else:
            generation = 1
            prior = []
        lease = {"schema": SCHEMA, **given, "lease_id": "wf-" + os.urandom(16).hex(), "generation": generation,
                 "state": "active", "expires_at": time.time() + lifetime, "expires_mono": uptime() + lifetime}
        token_history(lease, old_token, prior)
        write_json(lease_path(namespace), lease)
        write_token(namespace, lease, old_token, prior)
        return reply(name, machine, boot, lease)


def query(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host"))
    namespace = paths(request.get("state_base"), actual[0], False)
    lease = read_json(lease_path(namespace))
    if lease is None:
        return reply(name, actual[0], actual[1], None)
    validate_lease(lease)
    if lease["host"] != name or lease["machine_id"] != actual[0]:
        fail("corrupt_state", "lease does not match state root")
    return reply(name, actual[0], actual[1], lease_view(lease, actual), markers(namespace, lease["lease_id"]))


def renew(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host")); namespace = paths(request.get("state_base"), actual[0], False)
    lifetime = ttl(request.get("ttl_seconds"))
    with Lock(os.path.join(namespace, "lock"), True):
        lease = read_json(lease_path(namespace), True)
        check(lease, request, actual)
        if lease["state"] != "active":
            fail("busy", "workflow is no longer renewable")
        if lease_expired(lease, actual):
            fail("expired", "workflow lease has expired")
        lease["expires_at"] = time.time() + lifetime
        lease["expires_mono"] = uptime() + lifetime
        write_json(lease_path(namespace), lease)
        return reply(name, actual[0], actual[1], lease, markers(namespace, lease["lease_id"]))


def check_fence(lease: dict, request: dict, actual: tuple[str, str]) -> bool:
    """Return whether a target reboot proves the old mutation group absent."""
    validate_lease(lease)
    try:
        check(lease, request, actual)
        return False
    except Failure:
        pass
    given = context(request)
    if given["machine_id"] != actual[0]:
        fail("identity_mismatch", "machine identity does not match target")
    if any(lease.get(field) != given.get(field) for field in CONTEXT[:-1]):
        fail("authority_mismatch", "fence identity does not match")
    if lease["boot_id"] == actual[1]:
        if lease.get("state") not in ("fencing", "fenced") or given["generation"] > lease["generation"]:
            fail("authority_mismatch", "fence identity does not match")
        if given["generation"] != lease["generation"] - 1:
            fail("authority_mismatch", "fence generation is stale or already applied")
        return False
    if lease.get("state") in ("fencing", "uncertain", "fenced"):
        if given["generation"] != lease["generation"] - 1:
            fail("authority_mismatch", "fence generation is stale or already applied")
    elif given["generation"] != lease["generation"]:
        fail("authority_mismatch", "fence generation does not match")
    return True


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


def controller_lost(marker: dict) -> bool:
    pid, start = marker.get("controller_pid"), marker.get("controller_start")
    return pid is None or start is None or proc_start(pid) != start


def retained_children() -> list[int]:
    """Enumerate this single-threaded controller's unreaped direct children."""
    try:
        with open(f"/proc/self/task/{os.getpid()}/children", encoding="ascii") as stream:
            value = stream.read(MAX_RECORD + 1)
        if len(value) > MAX_RECORD:
            fail("unsupported_platform", "workflow child enumeration exceeded its bound")
        children = [int(item) for item in value.split()]
        if any(child <= 0 for child in children):
            raise ValueError("invalid child PID")
        return children
    except (OSError, UnicodeError, ValueError) as exc:
        fail("unsupported_platform", f"cannot inspect retained workflow children: {exc}")


def enable_subreaper() -> None:
    """Make detached descendants waitable before any payload can be created."""
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        prctl = libc.prctl
        prctl.argtypes = (ctypes.c_int, ctypes.c_void_p, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong)
        prctl.restype = ctypes.c_int
        if prctl(36, ctypes.c_void_p(1), 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
            raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")
        enabled = ctypes.c_int()
        if prctl(37, ctypes.byref(enabled), 0, 0, 0) != 0 or enabled.value != 1:  # PR_GET_CHILD_SUBREAPER
            raise OSError(ctypes.get_errno(), "PR_GET_CHILD_SUBREAPER did not confirm supervision")
    except (ImportError, AttributeError, OSError) as exc:
        fail("unsupported_platform", f"workflow requires Linux child subreaper support: {exc}")
    # No automatic reaping or signal handler may recycle a child PID between
    # retained_children() and kill(). This controller has exactly one thread.
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    if retained_children():
        fail("unsupported_platform", "workflow controller inherited unexpected children")


def reap_children(payload: subprocess.Popen) -> bool:
    """Return true only for the kernel's authoritative no-children result."""
    for _ in range(1024):
        try:
            child, status = os.waitpid(-1, os.WNOHANG | WAIT_ALL_CHILDREN)
        except ChildProcessError:
            return True
        except InterruptedError:
            continue
        if child == 0:
            return False
        if child == payload.pid and (os.WIFEXITED(status) or os.WIFSIGNALED(status)):
            payload.returncode = os.waitstatus_to_exitcode(status)
    return False


def signal_children(signum: int) -> None:
    # Signal only our direct children, without reaping between enumeration and
    # signaling. Even if one exits now, its unreaped PID cannot be recycled.
    # Killing an ancestor reparents its descendants to this subreaper; a later
    # pass reaches them even if they called setsid() or changed credentials.
    for child in retained_children():
        try:
            os.kill(child, signum)
        except ProcessLookupError:
            pass
        except OSError:
            # Permission failure is not quiescence. The controller keeps
            # waiting, and an external fence request eventually times out.
            pass


def update_marker(namespace: str, marker: dict, **changes: object) -> dict:
    marker = dict(marker); marker.update(changes); validate_stage(marker)
    private_dir(stage_dir(namespace, marker["lease_id"]))
    write_json(stage_path(namespace, marker["lease_id"], marker["stage_id"]), marker)
    return marker


def terminal_marker(namespace: str, marker: dict, state: str, code: int | None, proof: str | None = None) -> None:
    try:
        with Lock(os.path.join(namespace, "lock"), True):
            lease = read_json(lease_path(namespace))
            if lease is None or lease.get("lease_id") != marker["lease_id"]:
                update_marker(namespace, marker, state="uncertain", exit_code=code)
            elif lease.get("state") in ("fencing", "fenced", "released", "uncertain"):
                update_marker(namespace, marker, state="fenced" if proof is not None else "uncertain", exit_code=code, quiescence=proof)
            else:
                update_marker(namespace, marker, state=state, exit_code=code, quiescence=proof)
    except Failure:
        pass


def internal_renew(namespace: str, ctx: dict, actual: tuple[str, str], lifetime: int) -> bool:
    try:
        with Lock(os.path.join(namespace, "lock"), True):
            lease = read_json(lease_path(namespace), True); check(lease, ctx, actual)
            if lease["state"] != "active":
                return False
            if lease_expired(lease, actual):
                return False
            lease["expires_at"] = time.time() + lifetime
            lease["expires_mono"] = uptime() + lifetime
            write_json(lease_path(namespace), lease)
        return True
    except Failure:
        return False


def controller(namespace: str, ctx: dict, marker: dict, argv: list[str], lifetime: int) -> int:
    try:
        os.setsid()
        enable_subreaper()
    except (OSError, Failure) as exc:
        print(f"workflow supervision unavailable: {exc}", file=sys.stderr)
        terminal_marker(namespace, marker, "failed", 2, "not-started-v1"); return 2
    pid, pgid, start = os.getpid(), os.getpgrp(), proc_start(os.getpid())
    if start is None:
        terminal_marker(namespace, marker, "failed", 2, "not-started-v1"); return 2
    try:
        with Lock(os.path.join(namespace, "lock"), True):
            actual = identity(); lease = read_json(lease_path(namespace), True); check(lease, ctx, actual)
            if lease["state"] != "active":
                update_marker(namespace, marker, state="fenced", controller_pid=pid, controller_start=start, pgid=pgid, quiescence="not-started-v1"); return 143
            marker = update_marker(namespace, marker, state="running", controller_pid=pid, controller_start=start, pgid=pgid)
            check(read_json(lease_path(namespace), True), ctx, actual)
    except Failure:
        terminal_marker(namespace, marker, "failed", 2, "not-started-v1"); return 2
    stopped = [False]

    def stop(_signal: int, _frame: object) -> None:
        stopped[0] = True

    signal.signal(signal.SIGTERM, stop); signal.signal(signal.SIGINT, stop)
    try:
        payload = subprocess.Popen(argv)
    except (OSError, ValueError):
        # Popen can fail while observing a child it already forked. Without
        # its launch handle, an exception is not proof that no writer started.
        terminal_marker(namespace, marker, "uncertain", None); return 127
    try:
        with Lock(os.path.join(namespace, "lock"), True):
            actual = identity(); lease = read_json(lease_path(namespace), True); check(lease, ctx, actual)
            marker = update_marker(namespace, marker, payload_pid=payload.pid, payload_start=proc_start(payload.pid))
            if lease["state"] != "active":
                stopped[0] = True
    except Failure:
        stopped[0] = True
    sent, term_at, last_renew = False, 0.0, time.monotonic()
    while True:
        try:
            lease = read_json(lease_path(namespace), True)
            if lease.get("lease_id") != ctx["lease_id"] or lease.get("generation") != ctx["generation"] or lease.get("state") != "active":
                stopped[0] = True
        except Failure:
            stopped[0] = True
        if stopped[0] and not sent:
            sent, term_at = True, time.monotonic()
        if not stopped[0] and time.monotonic() - last_renew >= max(1.0, min(lifetime / 3.0, 10.0)):
            try:
                renewed = internal_renew(namespace, ctx, identity(), lifetime)
            except Failure:
                renewed = False
            if not renewed:
                stopped[0] = True
            last_renew = time.monotonic()
        if reap_children(payload):
            break
        if sent:
            try:
                signal_children(signal.SIGKILL if time.monotonic() - term_at >= TERM_GRACE else signal.SIGTERM)
            except Failure:
                # Missing child enumeration must never become successful
                # fencing. Keep the controller and its uncertain marker alive.
                pass
        time.sleep(POLL)
    result = payload.returncode
    if result is None:
        terminal_marker(namespace, marker, "uncertain", None); return 2
    exit_code = 143 if stopped[0] else (result if result >= 0 else 128 - result)
    if marker["external_work"] and (stopped[0] or result != 0):
        # A stopped Docker/systemctl client is not a daemon acknowledgment.
        # Keep this stage unresolved even though the process tree is empty.
        terminal_marker(namespace, marker, "uncertain", exit_code)
    else:
        proof = "external-success-v1" if marker["external_work"] else "subreaper-v1"
        terminal_marker(namespace, marker, "fenced" if stopped[0] else ("completed" if result == 0 else "failed"), exit_code, proof)
    if stopped[0]:
        return 143
    return 128 - result if result < 0 else result & 255


def argv_digest(argv: list[str], external_work: bool = False) -> str:
    if not argv or len(argv) > 128 or any(not isinstance(arg, str) or "\x00" in arg for arg in argv):
        fail("invalid_request", "stage argv must contain 1 to 128 valid arguments")
    bound = {"argv": argv, "external_work": True} if external_work else argv
    return hashlib.sha256(json_bytes(bound)).hexdigest()


def guard(value: dict, argv: list[str]) -> int:
    ctx = context(value); stage_id = text(value.get("stage_id"), "stage_id", 128)
    external_work = value.get("external_work", False)
    if not isinstance(external_work, bool):
        fail("invalid_request", "external_work must be a boolean")
    requested_ttl = value.get("ttl_seconds")
    lifetime = ttl(requested_ttl, True) if requested_ttl is not None else None
    replay = argv_digest(argv, external_work); namespace = paths(value.get("state_base"), ctx["machine_id"], False); actual = identity()
    with Lock(os.path.join(namespace, "lock"), True):
        lease = read_json(lease_path(namespace), True); check(lease, value, actual)
        if lease["state"] != "active":
            fail("busy", "workflow is not active")
        if lease_expired(lease, actual):
            fail("expired", "workflow lease has expired")
        if lifetime is None:
            remaining = min(lease["expires_at"] - time.time(), lease["expires_mono"] - uptime())
            lifetime = max(MIN_TTL, min(MAX_TTL, int(remaining)))
        old = next((item for item in markers(namespace, lease["lease_id"]) if item["stage_id"] == stage_id), None)
        if old is not None:
            if old["argv_digest"] != replay:
                fail("stage_conflict", "stage_id is bound to different argv")
            if not active([old]):
                exit_code = old.get("exit_code")
                return (int(exit_code) if isinstance(exit_code, int) else 1) & 255
            fail("stage_in_progress", "stage launch is already in progress")
        current = markers(namespace, lease["lease_id"])
        if any(
            not isinstance(item.get("external_work"), bool)
            or item["state"] == "uncertain"
            or item["state"] in ("completed", "failed", "fenced") and not stage_quiescent(item)
            for item in current
        ):
            fail("uncertain", "an earlier workflow stage lacks completion evidence")
        if len(current) >= MAX_STAGES:
            fail("stage_limit", "workflow has reached 128 stages")
        marker = {"schema": SCHEMA, "stage_id": stage_id, "lease_id": lease["lease_id"], "generation": lease["generation"], "boot_id": actual[1],
                  "argv_digest": replay, "state": "launching", "controller_pid": None, "controller_start": None, "pgid": None,
                  "payload_pid": None, "payload_start": None, "exit_code": None, "created_at": time.time(), "external_work": external_work}
        private_dir(stage_dir(namespace, marker["lease_id"]))
        write_json(stage_path(namespace, marker["lease_id"], stage_id), marker)
    try:
        child = os.fork()
    except OSError as exc:
        fail("launch_uncertain", str(exc))
    if child == 0:
        os._exit(controller(namespace, ctx, marker, argv, lifetime))
    while True:
        try:
            _, status = os.waitpid(child, 0); break
        except InterruptedError:
            pass
    result = os.waitstatus_to_exitcode(status)
    return 128 - result if result < 0 else result


def fence(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host")); namespace = paths(request.get("state_base"), actual[0], False)
    with Lock(os.path.join(namespace, "lock"), True):
        lease = read_json(lease_path(namespace), True)
        rebooted = check_fence(lease, request, actual)
        if lease["state"] in ("fencing", "uncertain", "fenced") and integer(request.get("generation"), "generation") == lease["generation"]:
            fail("authority_mismatch", "fence generation is already applied")
        if lease["state"] == "released" and not (rebooted and active(markers(namespace, lease["lease_id"]))):
            fail("no_lease", "workflow lease is released")
        if rebooted:
            require_reboot_quiescence(markers(namespace, lease["lease_id"]))
            if lease["state"] == "fenced":
                for item in active(markers(namespace, lease["lease_id"])):
                    update_marker(namespace, item, state="fenced", generation=lease["generation"], exit_code=item.get("exit_code"), quiescence="reboot-v1")
            else:
                if lease["state"] not in ("fencing", "uncertain"):
                    lease["generation"] += 1
                for item in active(markers(namespace, lease["lease_id"])):
                    update_marker(namespace, item, state="fenced", generation=lease["generation"], exit_code=item.get("exit_code"), quiescence="reboot-v1")
                lease["state"] = "fenced"
            lease.pop("fence_requested", None)
            write_json(lease_path(namespace), lease)
            write_token(namespace, lease, read_json(token_path(namespace, lease["token_digest"])))
            return reply(name, actual[0], actual[1], lease, markers(namespace, lease["lease_id"]))
        if lease["state"] == "fenced":
            if active(markers(namespace, lease["lease_id"])):
                fail("busy", "fenced workflow still has live stages")
            write_token(namespace, lease, read_json(token_path(namespace, lease["token_digest"])))
            return reply(name, actual[0], actual[1], lease, markers(namespace, lease["lease_id"]))
        if lease["state"] != "fencing":
            current = markers(namespace, lease["lease_id"])
            if any(item.get("pgid") is None for item in active(current)):
                lease["generation"] += 1; lease["state"] = "uncertain"; write_json(lease_path(namespace), lease)
                fail("uncertain", "launch marker has no process-group identity")
            lease["generation"] += 1; lease["state"] = "fencing"; lease["fence_requested"] = lease["generation"]; write_json(lease_path(namespace), lease)
    deadline = time.monotonic() + FENCE_WAIT
    while time.monotonic() < deadline:
        current = active(markers(namespace, lease["lease_id"]))
        if not current:
            with Lock(os.path.join(namespace, "lock"), True):
                latest = read_json(lease_path(namespace), True)
                if latest.get("lease_id") != lease["lease_id"] or latest.get("generation") != lease["generation"]:
                    fail("authority_mismatch", "workflow changed while fencing")
                latest["state"] = "fenced"; latest.pop("fence_requested", None); write_json(lease_path(namespace), latest)
                write_token(namespace, latest, read_json(token_path(namespace, latest["token_digest"])))
                return reply(name, actual[0], actual[1], latest, markers(namespace, latest["lease_id"]))
        if any(controller_lost(item) for item in current):
            with Lock(os.path.join(namespace, "lock"), True):
                latest = read_json(lease_path(namespace), True)
                if latest.get("lease_id") != lease["lease_id"] or latest.get("generation") != lease["generation"]:
                    fail("authority_mismatch", "workflow changed while fencing")
                # Recheck markers under the lock: the controller could have
                # published its proof immediately before exiting.
                lost = [item for item in active(markers(namespace, lease["lease_id"])) if controller_lost(item)]
                if lost:
                    latest["state"] = "uncertain"
                    write_json(lease_path(namespace), latest)
                    if any(item.get("external_work") is not False for item in lost):
                        fail("external_work_uncertain", "external workflow work needs daemon-specific terminal evidence before ownership can be cleared")
                    fail("uncertain", "workflow controller was lost without descendant quiescence proof")
        time.sleep(POLL)
    fail("fence_timeout", "workflow controllers have not proved descendant quiescence")


def release(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host")); namespace = paths(request.get("state_base"), actual[0], False)
    with Lock(os.path.join(namespace, "lock"), True):
        lease = read_json(lease_path(namespace), True); check(lease, request, actual); current = markers(namespace, lease["lease_id"])
        if active(current):
            fail("busy", "workflow has live or uncertain stages")
        lease["state"] = "released"
        write_token(namespace, lease, read_json(token_path(namespace, lease["token_digest"])))
        write_json(lease_path(namespace), lease)
        return reply(name, actual[0], actual[1], lease, current)


def reconcile_context(lease: dict, request: dict, actual: tuple[str, str], name: str) -> None:
    """Validate the retained old context; only the target boot transition is proof."""
    if lease["host"] != name or lease["machine_id"] != actual[0]:
        fail("authority_mismatch", "reconcile identity does not match lease")
    if lease["boot_id"] == actual[1]:
        fail("uncertain", "reconcile requires a different target boot")
    fields = ("lease_id", "owner", "operation_id", "attempt_id")
    for field in fields:
        if text(request.get(field), field) != lease[field]:
            fail("authority_mismatch", "reconcile identity does not match lease")
    if text(request.get("machine_id"), "machine_id", 128) != actual[0]:
        fail("identity_mismatch", "reconcile machine identity does not match target")
    old_boot = request.get("old_boot_id", request.get("boot_id"))
    if text(old_boot, "old_boot_id", 128) != lease["boot_id"]:
        fail("authority_mismatch", "old boot identity does not match lease")
    if "boot_id" in request and request["boot_id"] not in (lease["boot_id"], actual[1]):
        fail("identity_mismatch", "reconcile boot identity does not match target")
    if digest(request.get("source_digest"), "source_digest") != lease["source_digest"]:
        fail("authority_mismatch", "reconcile source identity does not match lease")
    if digest(request.get("parameters_digest"), "parameters_digest") != lease["parameters_digest"]:
        fail("authority_mismatch", "reconcile parameter identity does not match lease")
    if integer(request.get("generation"), "generation") != lease["generation"]:
        fail("authority_mismatch", "reconcile generation does not match lease")


def reconcile(request: dict, actual: tuple[str, str]) -> dict:
    name = host(request.get("host")); namespace = paths(request.get("state_base"), actual[0], False)
    with Lock(os.path.join(namespace, "lock"), True):
        lease = read_json(lease_path(namespace), True); validate_lease(lease)
        reconcile_context(lease, request, actual, name)
        if lease["state"] == "released" and not active(markers(namespace, lease["lease_id"])):
            fail("no_lease", "workflow lease is released")
        require_reboot_quiescence(markers(namespace, lease["lease_id"]))
        lease["generation"] += 1
        for item in active(markers(namespace, lease["lease_id"])):
            update_marker(namespace, item, state="fenced", generation=lease["generation"], exit_code=item.get("exit_code"), quiescence="reboot-v1")
        lease["state"] = "fenced"; lease.pop("fence_requested", None); write_json(lease_path(namespace), lease)
        write_token(namespace, lease, read_json(token_path(namespace, lease["token_digest"])))
        return reply(name, actual[0], actual[1], lease, markers(namespace, lease["lease_id"]))


def control(request: dict) -> dict:
    action = request.get("action")
    if not isinstance(action, str):
        fail("invalid_request", "action is required")
    actual = identity()
    if action == "query": return query(request, actual)
    if action == "acquire": return acquire(request, actual)
    if action == "renew": return renew(request, actual)
    if action == "fence": return fence(request, actual)
    if action == "release": return release(request, actual)
    if action == "reconcile": return reconcile(request, actual)
    fail("invalid_request", f"unknown action: {action}")


def error(exc: Failure) -> dict:
    return {"schema": SCHEMA, "ok": False, "error": {"code": exc.code, "message": exc.message}}


def main(argv: list[str]) -> int:
    try:
        if len(argv) < 2:
            fail("invalid_request", "expected control or guard")
        if argv[1] == "control":
            raw = sys.stdin.buffer.read(MAX_RECORD + 1)
            if len(raw) > MAX_RECORD: fail("record_too_large", "request exceeds 1 MiB")
            request = parse_json(raw, "invalid_json")
            if not isinstance(request, dict): fail("invalid_request", "request must be an object")
            print(json.dumps(control(request), ensure_ascii=True, separators=(",", ":")))
            return 0
        if argv[1] == "guard":
            if len(argv) < 4 or argv[3] != "--": fail("invalid_request", "guard requires BASE64_JSON -- argv...")
            try: raw = base64.b64decode(argv[2].encode("ascii"), validate=True)
            except (UnicodeError, json.JSONDecodeError, ValueError, binascii.Error) as exc: fail("invalid_request", str(exc))
            if len(raw) > MAX_RECORD: fail("record_too_large", "guard context exceeds 1 MiB")
            request = parse_json(raw, "invalid_json")
            if not isinstance(request, dict): fail("invalid_request", "guard context must be an object")
            return guard(request, argv[4:])
        fail("invalid_request", "expected control or guard")
    except Failure as exc:
        output = json.dumps(error(exc), ensure_ascii=True, separators=(",", ":")) + "\n"
        if len(argv) > 1 and argv[1] == "control": sys.stdout.write(output)
        else: sys.stderr.write(output)
        return 2
    except (OSError, ValueError) as exc:
        failure = Failure("state_io", str(exc)); output = json.dumps(error(failure), separators=(",", ":")) + "\n"
        if len(argv) > 1 and argv[1] == "control": sys.stdout.write(output)
        else: sys.stderr.write(output)
        return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
