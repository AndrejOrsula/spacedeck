"use strict";

const crypto = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");

const MARKER = ".spacedeck-ci-owned";
const PREFLIGHT_SCHEMA = "spacedeck-ci-runner-preflight/v1";
const MAX_PROC_STATUS_BYTES = 16 * 1024;
const MAX_REPORT_BYTES = 16 * 1024;
const MAX_GROUPS = 64;
const MAX_RUNNER_VALUE_LENGTH = 128;

function observation(state, value) {
  return value === undefined ? { state } : { state, value };
}

function errorState(error) {
  const code = error && typeof error.code === "string" ? error.code : "";
  if (code === "ENOENT" || code === "ENOTDIR") return "missing";
  if (code === "EACCES" || code === "EPERM") return "denied";
  if (code === "ENOSYS" || code === "EOPNOTSUPP" || code === "ENOTSUP") return "unsupported";
  return "unavailable";
}

function isSafeId(value) {
  return Number.isSafeInteger(value) && value >= 0 && value <= 0xffffffff;
}

function collectIdentity(processInfo) {
  const result = {};
  for (const [key, getter] of [
    ["uid", "getuid"], ["euid", "geteuid"], ["gid", "getgid"], ["egid", "getegid"],
  ]) {
    try {
      if (typeof processInfo[getter] !== "function") result[key] = observation("unsupported");
      else {
        const value = processInfo[getter]();
        result[key] = isSafeId(value) ? observation("ok", value) : observation("invalid");
      }
    } catch (error) {
      result[key] = observation(errorState(error));
    }
  }
  try {
    if (typeof processInfo.getgroups !== "function") result.groups = observation("unsupported");
    else {
      const groups = processInfo.getgroups();
      const ids = Array.isArray(groups) ? groups.slice(0, MAX_GROUPS) : [];
      if (!Array.isArray(groups) || !ids.every(isSafeId)) result.groups = observation("invalid");
      else result.groups = observation("ok", {
        ids,
        truncated: groups.length > MAX_GROUPS,
      });
    }
  } catch (error) {
    result.groups = observation(errorState(error));
  }
  return result;
}

function collectRunnerMetadata(env) {
  const fields = {
    run_id: { key: "GITHUB_RUN_ID", pattern: /^[1-9][0-9]{0,127}$/ },
    attempt: { key: "GITHUB_RUN_ATTEMPT", pattern: /^[1-9][0-9]{0,127}$/ },
    job: { key: "GITHUB_JOB" },
    sha: { key: "GITHUB_SHA", pattern: /^[0-9a-fA-F]{40}$/ },
    runner_name: { key: "RUNNER_NAME" },
    platform: { key: "RUNNER_OS" },
    architecture: { key: "RUNNER_ARCH" },
  };
  const result = {};
  for (const [field, spec] of Object.entries(fields)) {
    try {
      const raw = env[spec.key];
      if (typeof raw !== "string" || raw.length === 0) {
        result[field] = observation(raw === undefined ? "missing" : "invalid");
        continue;
      }
      if (spec.pattern && !spec.pattern.test(raw)) {
        result[field] = observation("invalid");
        continue;
      }
      if (spec.pattern) {
        result[field] = observation("ok", raw);
        continue;
      }
      const bounded = raw.slice(0, MAX_RUNNER_VALUE_LENGTH);
      const sanitized = bounded.replace(/[^A-Za-z0-9._:/+-]/g, "_");
      if (!sanitized) result[field] = observation("invalid");
      else if (sanitized !== bounded || raw.length > MAX_RUNNER_VALUE_LENGTH) {
        result[field] = observation("invalid");
      } else result[field] = observation("ok", sanitized);
    } catch (error) {
      result[field] = observation(errorState(error));
    }
  }
  return result;
}

function fileType(stats) {
  if (stats.isDirectory()) return "directory";
  if (stats.isFile()) return "file";
  if (stats.isSymbolicLink()) return "symlink";
  if (stats.isSocket()) return "socket";
  if (stats.isFIFO()) return "fifo";
  if (stats.isCharacterDevice()) return "character_device";
  if (stats.isBlockDevice()) return "block_device";
  return "other";
}

function collectPathMetadata(fsApi, candidate) {
  try {
    if (typeof candidate !== "string" || candidate.length === 0 || candidate.length > 4096) {
      return observation("invalid");
    }
    const stats = fsApi.lstatSync(candidate);
    if (!isSafeId(stats.uid) || !isSafeId(stats.gid) ||
        !Number.isInteger(stats.mode) || stats.mode < 0) return observation("invalid");
    return observation("ok", {
      type: fileType(stats),
      uid: stats.uid,
      gid: stats.gid,
      mode: stats.mode & 0o7777,
    });
  } catch (error) {
    return observation(errorState(error));
  }
}

function readBounded(fsApi, file) {
  let fd;
  let result;
  try {
    const flags = fsApi.constants.O_RDONLY | (fsApi.constants.O_NOFOLLOW || 0);
    fd = fsApi.openSync(file, flags);
    const buffer = Buffer.alloc(MAX_PROC_STATUS_BYTES + 1);
    let used = 0;
    while (used < buffer.length) {
      const count = fsApi.readSync(fd, buffer, used, buffer.length - used, null);
      if (count === 0) break;
      used += count;
    }
    result = used > MAX_PROC_STATUS_BYTES
      ? observation("invalid")
      : observation("ok", buffer.toString("utf8", 0, used));
  } catch (error) {
    result = observation(errorState(error));
  } finally {
    if (fd !== undefined) {
      try { fsApi.closeSync(fd); } catch (_) {
        result = observation("unavailable");
      }
    }
  }
  return result || observation("unavailable");
}

function parseSecurityStatus(contents) {
  const wanted = ["NoNewPrivs", "CapEff", "Seccomp"];
  const found = {};
  for (const line of contents.split("\n")) {
    const separator = line.indexOf(":");
    if (separator < 0) continue;
    const key = line.slice(0, separator);
    if (wanted.includes(key) && found[key] === undefined) found[key] = line.slice(separator + 1).trim();
  }
  const result = {};
  for (const key of wanted) {
    const value = found[key];
    if (value === undefined) result[key] = observation("missing");
    else if (key === "CapEff" && /^[0-9a-fA-F]{1,64}$/.test(value)) {
      result[key] = observation("ok", value.toLowerCase());
    } else if (key === "NoNewPrivs" && /^[01]$/.test(value)) {
      result[key] = observation("ok", Number(value));
    } else if (key === "Seccomp" && /^[012]$/.test(value)) {
      result[key] = observation("ok", Number(value));
    } else result[key] = observation("invalid");
  }
  return result;
}

function collectNamespaces(fsApi, platform) {
  const names = ["cgroup", "ipc", "mnt", "net", "pid", "pid_for_children", "time", "time_for_children", "user", "uts"];
  const result = {};
  if (platform !== "linux") {
    for (const name of names) result[name] = observation("unsupported");
    return result;
  }
  for (const name of names) {
    try {
      const target = fsApi.readlinkSync(`/proc/self/ns/${name}`);
      result[name] = typeof target === "string" && /^[A-Za-z0-9_-]{1,32}:\[[0-9]{1,20}\]$/.test(target)
        ? observation("ok", target)
        : observation("invalid");
    } catch (error) {
      result[name] = observation(errorState(error));
    }
  }
  return result;
}

function collectSecurity(fsApi, platform) {
  const keys = ["NoNewPrivs", "CapEff", "Seccomp"];
  if (platform !== "linux") return Object.fromEntries(keys.map((key) => [key, observation("unsupported")]));
  const read = readBounded(fsApi, "/proc/self/status");
  if (read.state !== "ok") return Object.fromEntries(keys.map((key) => [key, observation(read.state)]));
  return parseSecurityStatus(read.value);
}

function collectDockerSocket(fsApi) {
  return collectPathMetadata(fsApi, "/var/run/docker.sock");
}

function collectPreflight({ env = {}, processInfo = {}, fs: fsApi = fs, platform = "", path: ownedPaths = {} } = {}) {
  const report = {
    schema: PREFLIGHT_SCHEMA,
    scope: "current-bootstrap-process",
    qualification: "not-established",
    observations: {
      identity: collectIdentity(processInfo),
      runner: collectRunnerMetadata(env),
      owned_paths: {
        root: collectPathMetadata(fsApi, ownedPaths.root),
        home: collectPathMetadata(fsApi, ownedPaths.home),
        tmp: collectPathMetadata(fsApi, ownedPaths.tmp),
        tools: collectPathMetadata(fsApi, ownedPaths.tools),
      },
      namespaces: collectNamespaces(fsApi, platform),
      security: collectSecurity(fsApi, platform),
      docker_socket: collectDockerSocket(fsApi),
    },
  };
  try {
    if (Buffer.byteLength(JSON.stringify(report), "utf8") <= MAX_REPORT_BYTES) return report;
  } catch (_) { /* Return the fixed fallback below. */ }
  return {
    schema: PREFLIGHT_SCHEMA,
    scope: "current-bootstrap-process",
    qualification: "not-established",
    observations: { collector: observation("invalid") },
  };
}

function emitPreflight(env, processInfo, fsApi, platform, ownedPaths) {
  let line;
  try {
    line = JSON.stringify(collectPreflight({ env, processInfo, fs: fsApi, platform, path: ownedPaths }));
    if (Buffer.byteLength(line, "utf8") > MAX_REPORT_BYTES) throw new Error();
  } catch (_) {
    line = JSON.stringify({
      schema: PREFLIGHT_SCHEMA,
      scope: "current-bootstrap-process",
      qualification: "not-established",
      observations: { collector: observation("unavailable") },
    });
  }
  process.stdout.write(`runner preflight: ${line}\n`);
}

function fail(message) {
  process.stderr.write(`ci-environment: ${message}\n`);
  process.exitCode = 1;
}

function append(file, line) {
  fs.appendFileSync(file, `${line}\n`, { encoding: "utf8", mode: 0o600 });
}

function safePart(value, name) {
  if (!value || !/^[A-Za-z0-9_.-]+$/.test(value)) {
    throw new Error(`invalid ${name}`);
  }
  return value;
}

function main() {
  const runnerTemp = fs.realpathSync(process.env.RUNNER_TEMP || "");
  const runId = safePart(process.env.GITHUB_RUN_ID, "GITHUB_RUN_ID");
  const attempt = safePart(process.env.GITHUB_RUN_ATTEMPT, "GITHUB_RUN_ATTEMPT");
  const job = safePart(process.env.GITHUB_JOB, "GITHUB_JOB");
  const suffix = process.env.INPUT_SUFFIX ? `-${safePart(process.env.INPUT_SUFFIX, "suffix")}` : "";
  // Hosted jobs get a fresh VM. Stable paths let Cargo caches match across runs.
  const prefix = process.env.RUNNER_ENVIRONMENT === "github-hosted" ? "" : `${runId}-${attempt}-`;
  const root = path.join(runnerTemp, `spacedeck-ci-${prefix}${job}${suffix}`);
  const owner = crypto.randomUUID();

  fs.mkdirSync(root, { mode: 0o700 });
  fs.writeFileSync(path.join(root, MARKER), `${owner}\n`, { mode: 0o600, flag: "wx" });
  append(process.env.GITHUB_STATE, `CI_ROOT=${root}`);
  append(process.env.GITHUB_STATE, `CI_OWNER=${owner}`);
  const shortTmp = fs.mkdtempSync(path.join(fs.realpathSync("/tmp"), "sdci."));
  append(process.env.GITHUB_STATE, `CI_TMPDIR=${shortTmp}`);
  fs.writeFileSync(path.join(shortTmp, MARKER), `${owner}\n`, { mode: 0o600, flag: "wx" });
  for (const name of [
    "home", "xdg-config", "xdg-cache", "xdg-state", "xdg-data",
    "xdg-runtime", "xdg-config-dirs", "xdg-data-dirs", "cargo", "rustup",
    "npm-cache", "corepack", "sccache", "cross", "tools",
  ]) {
    fs.mkdirSync(path.join(root, name), { mode: 0o700 });
  }
  const toolsBin = path.join(root, "tools", "bin");
  fs.mkdirSync(toolsBin, { mode: 0o700 });
  const verifyNode = path.join(toolsBin, "node");
  fs.copyFileSync(process.execPath, verifyNode, fs.constants.COPYFILE_EXCL);
  fs.chmodSync(verifyNode, 0o755);
  fs.chmodSync(path.join(root, "xdg-runtime"), 0o700);
  const environment = {
    SPACEDECK_CI_ROOT: root,
    SPACEDECK_CI_TMPDIR: shortTmp,
    HOME: path.join(root, "home"),
    TMPDIR: shortTmp,
    TMP: shortTmp,
    TEMP: shortTmp,
    XDG_CONFIG_HOME: path.join(root, "xdg-config"),
    XDG_CACHE_HOME: path.join(root, "xdg-cache"),
    XDG_STATE_HOME: path.join(root, "xdg-state"),
    XDG_DATA_HOME: path.join(root, "xdg-data"),
    XDG_RUNTIME_DIR: path.join(root, "xdg-runtime"),
    XDG_CONFIG_DIRS: path.join(root, "xdg-config-dirs"),
    XDG_DATA_DIRS: path.join(root, "xdg-data-dirs"),
    CARGO_HOME: path.join(root, "cargo"),
    RUSTUP_HOME: path.join(root, "rustup"),
    NPM_CONFIG_CACHE: path.join(root, "npm-cache"),
    COREPACK_HOME: path.join(root, "corepack"),
    SCCACHE_DIR: path.join(root, "sccache"),
    CROSS_HOME: path.join(root, "cross"),
    SPACEDECK_CI_TOOLS: path.join(root, "tools"),
    SPACEDECK_VERIFY_NODE: verifyNode,
    RUSTC_WRAPPER: "",
    RUSTC_WORKSPACE_WRAPPER: "",
  };
  for (const [key, value] of Object.entries(environment)) append(process.env.GITHUB_ENV, `${key}=${value}`);
  append(process.env.GITHUB_PATH, `${root}/tools/bin`);
  process.stdout.write(`private workflow folders prepared: ${root}\n`);
  emitPreflight(process.env, process, fs, process.platform, {
    root,
    home: environment.HOME,
    tmp: shortTmp,
    tools: environment.SPACEDECK_CI_TOOLS,
  });
}

function removeOwned(candidate, runnerTemp, owner) {
  const resolved = fs.realpathSync(candidate);
  if (resolved === runnerTemp || path.dirname(resolved) !== runnerTemp) {
    throw new Error(`refusing to remove path outside its owned parent: ${candidate}`);
  }
  const marker = path.join(resolved, MARKER);
  if (fs.readFileSync(marker, "utf8") !== `${owner}\n`) {
    throw new Error(`ownership marker mismatch: ${candidate}`);
  }
  fs.rmSync(resolved, { recursive: true, force: false });
  if (fs.existsSync(resolved)) throw new Error(`owned path remains after cleanup: ${candidate}`);
}

function removeShortTmp(candidate, owner) {
  const resolved = fs.realpathSync(candidate);
  if (path.dirname(resolved) !== fs.realpathSync("/tmp") ||
      !path.basename(resolved).startsWith("sdci.")) {
    throw new Error(`refusing to remove unexpected short temp path: ${candidate}`);
  }
  const marker = path.join(resolved, MARKER);
  if (fs.readFileSync(marker, "utf8") !== `${owner}\n`) {
    throw new Error(`ownership marker mismatch: ${candidate}`);
  }
  fs.rmSync(resolved, { recursive: true, force: false });
  if (fs.existsSync(resolved)) throw new Error(`owned path remains after cleanup: ${candidate}`);
}

function post() {
  const runnerTemp = fs.realpathSync(process.env.RUNNER_TEMP || "");
  const root = process.env.STATE_CI_ROOT;
  const shortTmp = process.env.STATE_CI_TMPDIR;
  const owner = process.env.STATE_CI_OWNER;
  if (!root || !owner) throw new Error("missing saved ownership state");
  const errors = [];
  if (shortTmp) {
    try { removeShortTmp(shortTmp, owner); } catch (error) { errors.push(error.message); }
  }
  try { removeOwned(root, runnerTemp, owner); } catch (error) { errors.push(error.message); }
  if (errors.length) throw new Error(errors.join("; "));
  process.stdout.write("private workflow folders removed\n");
}

module.exports = { collectPreflight };

if (require.main === module) {
  try {
    if (process.env.STATE_CI_ROOT) post();
    else main();
  } catch (error) {
    fail(error.message);
  }
}
