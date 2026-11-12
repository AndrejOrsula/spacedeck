//! Opt-in Ray/vLLM integration test for a user-controlled cluster.
//! Keep `SPACEDECK_LIVE_GANG` unset in routine test runs. To opt in, configure
//! a compatible pinned vLLM image, MODEL, and reachable interface in the
//! distributed-service manifest, then name only hosts you control.
//! The test checks rank placement, GET /v1/models, cancellation, and cleanup.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::Cell;
use std::cell::RefCell;
use std::fmt::{self, Display, Formatter};
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CLI_TIMEOUT: Duration = Duration::from_secs(120);
const CURL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const CURL_MAX_TIME: Duration = Duration::from_secs(15);
const CURL_PROCESS_TIMEOUT: Duration = Duration::from_secs(20);
const CURL_MAX_RESPONSE_BYTES: usize = 1024 * 1024;
static MANIFEST_SERIAL: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
enum BoundedCommandError {
    Failed(String),
    TimedOut {
        timeout: Duration,
        status: ExitStatus,
    },
    OutputLimitExceeded {
        stream: &'static str,
        limit: usize,
    },
}

impl Display for BoundedCommandError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(message) => formatter.write_str(message),
            Self::TimedOut { timeout, status } => {
                write!(
                    formatter,
                    "child exceeded {timeout:?}; reaped with {status:?}"
                )
            }
            Self::OutputLimitExceeded { stream, limit } => {
                write!(formatter, "child {stream} exceeded {limit} byte limit")
            }
        }
    }
}

struct PipeReader {
    result: Receiver<io::Result<Vec<u8>>>,
    overflow: Receiver<()>,
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("child guard is armed")
    }

    fn wait(mut self) -> io::Result<ExitStatus> {
        let status = self.child_mut().wait()?;
        self.0 = None;
        Ok(status)
    }

    fn kill_and_wait(mut self) -> io::Result<ExitStatus> {
        let child = self.child_mut();
        let group_result = kill_process_group(child.id());
        let _ = child.kill();
        let wait_result = self.wait();
        group_result?;
        wait_result
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let group_error = kill_process_group(child.id()).err();
            let kill_error = child.kill().err();
            if let Err(wait_error) = child.wait() {
                eprintln!(
                    "could not reap bounded fixture child {}: kill={kill_error:?}, wait={wait_error}",
                    child.id()
                );
            }
            if let Some(group_error) = group_error {
                eprintln!(
                    "could not kill bounded fixture process group {}: {group_error}",
                    child.id()
                );
            }
        }
    }
}

fn kill_process_group(process_id: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::process::Command;
        let group = format!("-{process_id}");
        let status = Command::new("/bin/kill")
            .args(["-KILL", "--", &group])
            .status()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "kill process group {process_id} exited {status}"
            )));
        }
    }
    #[cfg(not(unix))]
    let _ = process_id;
    Ok(())
}

fn read_pipe<R: Read + Send + 'static>(pipe: R, limit: Option<usize>) -> PipeReader {
    let (sender, receiver) = mpsc::channel();
    let (overflow_sender, overflow_receiver) = mpsc::channel();
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = if let Some(limit) = limit {
            match pipe.take(limit as u64 + 1).read_to_end(&mut bytes) {
                Ok(_) if bytes.len() > limit => {
                    let _ = overflow_sender.send(());
                    Err(io::Error::other("output limit exceeded"))
                }
                Ok(_) => Ok(bytes),
                Err(error) => Err(error),
            }
        } else {
            let mut pipe = pipe;
            pipe.read_to_end(&mut bytes).map(|_| bytes)
        };
        let _ = sender.send(result);
    });
    PipeReader {
        result: receiver,
        overflow: overflow_receiver,
    }
}

fn collect_pipe(
    reader: &PipeReader,
    stream: &str,
    deadline: Instant,
    timeout: Duration,
    status: ExitStatus,
) -> Result<Vec<u8>, BoundedCommandError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    match reader.result.recv_timeout(remaining) {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(error)) => Err(BoundedCommandError::Failed(format!(
            "read child {stream}: {error}"
        ))),
        Err(RecvTimeoutError::Timeout) => Err(BoundedCommandError::TimedOut { timeout, status }),
        Err(RecvTimeoutError::Disconnected) => Err(BoundedCommandError::Failed(format!(
            "child {stream} reader stopped without a result"
        ))),
    }
}

fn run_bounded(command: Command, timeout: Duration) -> Result<Output, BoundedCommandError> {
    run_bounded_with_output_limit(command, timeout, None)
}

fn run_bounded_with_output_limit(
    mut command: Command,
    timeout: Duration,
    output_limit: Option<usize>,
) -> Result<Output, BoundedCommandError> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = command
        .spawn()
        .map_err(|error| BoundedCommandError::Failed(format!("spawn child: {error}")))?;
    let mut child = ChildGuard(Some(child));
    let stdout = read_pipe(
        child.child_mut().stdout.take().expect("stdout is piped"),
        output_limit,
    );
    let stderr = read_pipe(
        child.child_mut().stderr.take().expect("stderr is piped"),
        output_limit,
    );
    let deadline = Instant::now() + timeout;
    loop {
        let exceeded_stream = if stdout.overflow.try_recv().is_ok() {
            Some("stdout")
        } else if stderr.overflow.try_recv().is_ok() {
            Some("stderr")
        } else {
            None
        };
        if let (Some(stream), Some(limit)) = (exceeded_stream, output_limit) {
            child.kill_and_wait().map_err(|error| {
                BoundedCommandError::Failed(format!(
                    "kill and reap child after {stream} overflow: {error}"
                ))
            })?;
            return Err(BoundedCommandError::OutputLimitExceeded { stream, limit });
        }
        match child.child_mut().try_wait() {
            Ok(Some(status)) => {
                let stdout = collect_pipe(&stdout, "stdout", deadline, timeout, status)?;
                let stderr = collect_pipe(&stderr, "stderr", deadline, timeout, status)?;
                let status = child
                    .wait()
                    .map_err(|error| BoundedCommandError::Failed(format!("wait child: {error}")))?;
                return Ok(Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Ok(None) => {
                let status = child.kill_and_wait().map_err(|error| {
                    BoundedCommandError::Failed(format!("kill and reap timed-out child: {error}"))
                })?;
                return Err(BoundedCommandError::TimedOut { timeout, status });
            }
            Err(error) => {
                let reap = child.kill_and_wait();
                return Err(BoundedCommandError::Failed(format!(
                    "wait for child: {error}; kill and reap: {reap:?}"
                )));
            }
        }
    }
}

fn manifest() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .join("docs/manifests/distributed-service.toml")
}

#[cfg(unix)]
fn private_state_root(
    paths: &[(&str, std::path::PathBuf)],
    home_owner: u32,
) -> Result<std::path::PathBuf, String> {
    use std::os::unix::fs::MetadataExt;

    let tmp = paths
        .iter()
        .find(|(name, _)| *name == "TMPDIR")
        .map(|(_, path)| path)
        .ok_or_else(|| "TMPDIR is missing".to_owned())?;
    tmp.ancestors()
        .find(|candidate| {
            let private_and_owned = std::fs::metadata(candidate).is_ok_and(|metadata| {
                metadata.uid() == home_owner && metadata.mode() & 0o777 == 0o700
            });
            private_and_owned && paths.iter().all(|(_, path)| path.starts_with(candidate))
        })
        .map(std::path::Path::to_path_buf)
        .ok_or_else(|| {
            format!(
                "TMPDIR {} and local stores need a common user-owned mode-0700 root",
                tmp.display()
            )
        })
}

#[cfg(unix)]
fn require_private_local_state() -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;

    let values = [
        ("HOME", std::env::var("HOME")),
        ("XDG_CONFIG_HOME", std::env::var("XDG_CONFIG_HOME")),
        ("XDG_CONFIG_DIRS", std::env::var("XDG_CONFIG_DIRS")),
        ("XDG_CACHE_HOME", std::env::var("XDG_CACHE_HOME")),
        ("XDG_DATA_HOME", std::env::var("XDG_DATA_HOME")),
        ("XDG_DATA_DIRS", std::env::var("XDG_DATA_DIRS")),
        ("XDG_STATE_HOME", std::env::var("XDG_STATE_HOME")),
        ("XDG_RUNTIME_DIR", std::env::var("XDG_RUNTIME_DIR")),
        ("TMPDIR", std::env::var("TMPDIR")),
    ];
    let paths: Vec<(&str, std::path::PathBuf)> = values
        .iter()
        .map(|(name, value)| {
            let value = value
                .as_ref()
                .map_err(|_| format!("{name} must point inside a private test state root"))?;
            let path = std::fs::canonicalize(value)
                .map_err(|error| format!("cannot resolve {name}={value:?}: {error}"))?;
            if !path.is_dir() {
                return Err(format!("{name} is not a directory: {}", path.display()));
            }
            Ok((*name, path))
        })
        .collect::<Result<_, String>>()?;
    let home = paths
        .iter()
        .find(|(name, _)| *name == "HOME")
        .unwrap()
        .1
        .clone();
    let home_owner = std::fs::metadata(&home)
        .map_err(|error| format!("cannot inspect HOME {}: {error}", home.display()))?
        .uid();
    private_state_root(&paths, home_owner).map(|_| ())
}

#[cfg(unix)]
#[test]
fn private_state_root_accepts_sibling_stores_and_rejects_non_0700_parent() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let outer = OwnedPrivateDirectory::create().unwrap();
    let root = outer.path().join("common-root");
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let names = [
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_CONFIG_DIRS",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "XDG_DATA_DIRS",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
        "TMPDIR",
    ];
    let paths: Vec<_> = names
        .iter()
        .map(|name| {
            let path = root.join(name);
            std::fs::create_dir(&path).unwrap();
            (*name, std::fs::canonicalize(path).unwrap())
        })
        .collect();
    let tmp = &paths.iter().find(|(name, _)| *name == "TMPDIR").unwrap().1;
    std::fs::set_permissions(tmp, std::fs::Permissions::from_mode(0o700)).unwrap();
    let owner = std::fs::metadata(&paths[0].1).unwrap().uid();
    assert_eq!(
        private_state_root(&paths, owner).as_deref(),
        Ok(root.as_path())
    );

    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o710)).unwrap();
    let selected = private_state_root(&paths, owner).unwrap();
    assert_eq!(selected, outer.path());
}

#[cfg(not(unix))]
fn require_private_local_state() -> Result<(), String> {
    Err("live gang fixture requires Unix private state roots".to_owned())
}

struct OwnedManifest {
    path: std::path::PathBuf,
    directory: OwnedPrivateDirectory,
    remove_on_drop: Cell<bool>,
}

impl OwnedManifest {
    fn remove(&self) -> io::Result<()> {
        std::fs::remove_file(&self.path)?;
        self.remove_on_drop.set(false);
        Ok(())
    }

    fn retain_for_recovery(&self) {
        self.remove_on_drop.set(false);
        self.directory.retain();
        eprintln!(
            "retained live gang manifest for recovery: {}",
            self.path.display()
        );
    }
}

struct OwnedConfig {
    path: std::path::PathBuf,
    directory: OwnedPrivateDirectory,
    selected_hosts: Vec<String>,
    target_root: String,
    owned_roots: RefCell<Vec<String>>,
    submit_acknowledged: Cell<bool>,
    acknowledged_jobs: RefCell<Vec<AcknowledgedGangRank>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AcknowledgedGangRank {
    rank: u64,
    host: String,
    id: spacedeck::job::JobId,
}

struct OwnedPrivateDirectory {
    path: std::path::PathBuf,
    remove_on_drop: Cell<bool>,
}

impl OwnedPrivateDirectory {
    fn create() -> Result<Self, String> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| format!("read clock for private gang config: {error}"))?
            .as_nanos();
        for serial in 0..100 {
            let path = spacedeck_test_support::scratch_root().join(format!(
                "sd-live-gang-private-{}-{timestamp}-{serial}",
                std::process::id()
            ));
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                match std::fs::DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => {
                        return Ok(Self {
                            path,
                            remove_on_drop: Cell::new(true),
                        });
                    }
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(format!("create private gang directory: {error}")),
                }
            }
            #[cfg(not(unix))]
            match std::fs::create_dir(&path) {
                Ok(()) => {
                    return Ok(Self {
                        path,
                        remove_on_drop: Cell::new(true),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(format!("create private gang directory: {error}")),
            }
        }
        Err("could not allocate a unique private gang directory".to_owned())
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn retain(&self) {
        self.remove_on_drop.set(false);
    }
}

impl Drop for OwnedPrivateDirectory {
    fn drop(&mut self) {
        if self.remove_on_drop.get()
            && let Err(error) = std::fs::remove_dir_all(&self.path)
        {
            eprintln!(
                "cannot remove owned gang config directory {}: {error}",
                self.path.display()
            );
        }
    }
}

impl OwnedConfig {
    fn with_run_authority(
        contents: &str,
        selected_hosts: &[String],
        locator: &str,
        machine_id: &str,
        gang: &str,
    ) -> Result<String, String> {
        if !selected_hosts.iter().any(|host| host == locator) {
            return Err(
                "live gang token authority locator is outside selected host scope".to_owned(),
            );
        }
        let authority =
            spacedeck::token::TokenAuthority::new(locator, machine_id, format!("live-gang-{gang}"))
                .map_err(|error| format!("validate private live gang run authority: {error}"))?;
        let mut config: spacedeck::Config = toml::from_str(contents)
            .map_err(|error| format!("parse private gang inventory for authority: {error}"))?;
        config.token_authority = Some(authority);
        let contents = toml::to_string(&config)
            .map_err(|error| format!("serialize private gang run authority: {error}"))?;
        spacedeck::Inventory::from_toml(&contents)
            .map_err(|error| format!("validate private gang run authority: {error}"))?;
        Ok(contents)
    }

    fn measured_machine_id(&self, locator: &str) -> Result<String, String> {
        let script = "printf 'machine_id='; cat /etc/machine-id 2>/dev/null || cat /var/lib/dbus/machine-id 2>/dev/null || uname -n 2>/dev/null";
        let output = self
            .command(&[
                "--json",
                "--no-fold",
                "run",
                "--on",
                locator,
                "--",
                "sh",
                "-c",
                script,
            ])
            .map_err(|error| format!("measure selected authority host identity: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "authority identity command exited {:?}: {}",
                output.status.code(),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        Self::parse_measured_machine_id(&output.stdout, locator)
    }

    fn parse_measured_machine_id(output: &[u8], locator: &str) -> Result<String, String> {
        let body: serde_json::Value = serde_json::from_slice(output)
            .map_err(|error| format!("decode authority host identity result: {error}"))?;
        let rows = body["results"]
            .as_array()
            .ok_or_else(|| "authority identity result has no host rows".to_owned())?;
        if body["ok"] != true
            || body["command"] != "run"
            || rows.len() != 1
            || rows[0]["host"].as_str() != Some(locator)
            || rows[0]["status"] != "ok"
            || rows[0]["exit"].as_i64() != Some(0)
        {
            return Err(format!(
                "authority identity probe did not succeed exactly on selected host {locator}: {body}"
            ));
        }
        let stdout = rows[0]["stdout"]
            .as_str()
            .ok_or_else(|| "authority identity probe returned no stdout".to_owned())?;
        let machine_id = stdout
            .strip_prefix("machine_id=")
            .map(str::trim)
            .filter(|machine_id| !machine_id.is_empty())
            .ok_or_else(|| {
                "authority identity probe returned an empty or malformed machine id".to_owned()
            })?;
        Ok(machine_id.to_owned())
    }

    fn isolated_contents(
        source: &str,
        manifest_source: &str,
        selected_set: &str,
        gang: &str,
    ) -> Result<(String, Vec<String>, String), String> {
        let mut config: spacedeck::Config = toml::from_str(source)
            .map_err(|error| format!("parse explicitly selected inventory: {error}"))?;
        let inventory = spacedeck::Inventory::from_config(&config)
            .map_err(|error| format!("validate explicitly selected inventory: {error}"))?;
        let manifest = spacedeck::Manifest::from_toml(manifest_source)
            .map_err(|error| format!("parse gang manifest host scope: {error}"))?;
        let manifest_hosts = spacedeck::hostset::HostSet::resolve(
            &manifest.manifest.on,
            &inventory,
            spacedeck::hostset::Allowlist::Enforced,
        )
        .map_err(|error| format!("resolve manifest host scope: {error}"))?;
        let requested_hosts = spacedeck::hostset::HostSet::resolve(
            selected_set,
            &inventory,
            spacedeck::hostset::Allowlist::Enforced,
        )
        .map_err(|error| format!("resolve explicitly authorized host scope: {error}"))?;
        let selected_hosts: Vec<String> = requested_hosts
            .hosts()
            .iter()
            .filter(|host| manifest_hosts.hosts().contains(host))
            .cloned()
            .collect();
        if selected_hosts.len() < 2 {
            return Err(format!(
                "manifest and explicit host scopes selected fewer than two hosts: {selected_hosts:?}"
            ));
        }
        let target_root = format!("/tmp/spacedeck-live-gang-{gang}");
        config.defaults.state_root = Some(target_root.clone());
        config.defaults.job_retention_days = 0;
        config.groups.clear();
        config.sync.clear();
        config.hosts = selected_hosts
            .iter()
            .map(|name| {
                let host = inventory
                    .get(name)
                    .expect("resolved manifest host exists in source inventory");
                (
                    name.clone(),
                    spacedeck::inventory::HostSpec {
                        addr: (!host.local).then(|| host.addr.clone()),
                        local: host.local,
                        peer_addr: host.peer_addr.clone(),
                        tags: host.tags.clone(),
                        gpus: (host.gpus > 0).then_some(host.gpus),
                        slots: host.slots_explicit.then_some(host.slots),
                        strict_gpu: host.strict_gpu,
                        strict_runner: host.strict_runner,
                        path: host.path.clone(),
                        mac: host.mac.clone(),
                        state_root: Some(target_root.clone()),
                        reserve: host.reserve.clone(),
                        window: host.window.clone(),
                        machine_id: host
                            .identity
                            .as_ref()
                            .and_then(|identity| identity.machine_id.clone()),
                        hostname: host
                            .identity
                            .as_ref()
                            .and_then(|identity| identity.hostname.clone()),
                    },
                )
            })
            .collect();
        if !manifest.manifest.sync_before.is_empty() || !manifest.manifest.sync_after.is_empty() {
            return Err(
                "live gang manifest sync hooks exceed the fixture's exact host scope".to_owned(),
            );
        }
        // Bootstrap config is used only for the read-only, selected-host
        // identity probe; `create` installs the measured private authority
        config.token_authority = None;
        config.hooks = spacedeck::inventory::Hooks::default();
        config.usage.enabled = false;
        let contents = toml::to_string(&config)
            .map_err(|error| format!("serialize private gang inventory: {error}"))?;
        Ok((contents, selected_hosts, target_root))
    }

    fn create(gang: &str, selected_set: &str) -> Result<Self, String> {
        let source = std::env::var_os("SPACEDECK_CONFIG")
            .map(std::path::PathBuf::from)
            .ok_or_else(|| "SPACEDECK_CONFIG must name the authorized inventory".to_owned())?;
        let source = std::fs::read_to_string(&source)
            .map_err(|error| format!("read explicitly selected inventory: {error}"))?;
        let manifest_source = std::fs::read_to_string(manifest())
            .map_err(|error| format!("read canonical gang manifest: {error}"))?;
        let (contents, selected_hosts, target_root) =
            Self::isolated_contents(&source, &manifest_source, selected_set, gang)?;
        let directory = OwnedPrivateDirectory::create()?;
        let path = directory.path().join("config.toml");
        spacedeck::Inventory::from_toml(&contents)
            .map_err(|error| format!("validate private gang inventory: {error}"))?;
        std::fs::write(&path, contents)
            .map_err(|error| format!("write private gang inventory: {error}"))?;
        let config = Self {
            path,
            directory,
            selected_hosts,
            target_root,
            owned_roots: RefCell::new(Vec::new()),
            submit_acknowledged: Cell::new(false),
            acknowledged_jobs: RefCell::new(Vec::new()),
        };
        let locator = config
            .selected_hosts
            .first()
            .ok_or_else(|| "private gang inventory has no selected authority host".to_owned())?;
        let machine_id = config.measured_machine_id(locator)?;
        let contents = std::fs::read_to_string(&config.path)
            .map_err(|error| format!("read private gang inventory for authority pin: {error}"))?;
        let contents = Self::with_run_authority(
            &contents,
            &config.selected_hosts,
            locator,
            &machine_id,
            gang,
        )?;
        std::fs::write(&config.path, contents)
            .map_err(|error| format!("write private gang run authority: {error}"))?;
        Ok(config)
    }

    fn command(&self, args: &[&str]) -> Result<Output, BoundedCommandError> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("SPACEDECK_CONFIG", &self.path)
            .arg("--config")
            .arg(&self.path)
            .args(args);
        for (name, value) in [
            ("HOME", std::env::var_os("HOME")),
            ("XDG_CONFIG_HOME", std::env::var_os("XDG_CONFIG_HOME")),
            ("XDG_CONFIG_DIRS", std::env::var_os("XDG_CONFIG_DIRS")),
            ("XDG_CACHE_HOME", std::env::var_os("XDG_CACHE_HOME")),
            ("XDG_DATA_HOME", std::env::var_os("XDG_DATA_HOME")),
            ("XDG_DATA_DIRS", std::env::var_os("XDG_DATA_DIRS")),
            ("XDG_STATE_HOME", std::env::var_os("XDG_STATE_HOME")),
            ("XDG_RUNTIME_DIR", std::env::var_os("XDG_RUNTIME_DIR")),
            ("TMPDIR", std::env::var_os("TMPDIR")),
            ("SSH_AUTH_SOCK", std::env::var_os("SSH_AUTH_SOCK")),
            ("LANG", std::env::var_os("LANG")),
            ("LC_ALL", std::env::var_os("LC_ALL")),
            ("TERM", std::env::var_os("TERM")),
        ] {
            if let Some(value) = value {
                command.env(name, value);
            }
        }
        run_bounded(command, CLI_TIMEOUT)
    }

    fn retain_for_recovery(&self) {
        self.directory.retain();
        eprintln!(
            "retained private gang config for recovery: {}; target root base: {} on {:?}",
            self.path.display(),
            self.target_root,
            self.selected_hosts
        );
    }

    fn acknowledge_submit(&self, jobs: Vec<AcknowledgedGangRank>) {
        *self.acknowledged_jobs.borrow_mut() = jobs;
        self.submit_acknowledged.set(true);
    }

    fn create_target_roots(&self) -> Result<(), String> {
        let selected_set = self.selected_hosts.join(",");
        let output = self
            .command(&[
                "--json",
                "run",
                "--no-fold",
                "--on",
                &selected_set,
                "--",
                "mkdir",
                "-m",
                "700",
                "--",
                &self.target_root,
            ])
            .map_err(|error| {
                self.retain_for_recovery();
                format!(
                    "target-root creation outcome uncertain; retain exact path {}: {error}",
                    self.target_root
                )
            })?;
        let (created, result) =
            inspect_run_hosts(&output, &self.selected_hosts, "target-root mkdir");
        *self.owned_roots.borrow_mut() = created;
        result.map_err(|error| {
            self.retain_for_recovery();
            format!(
                "target-root creation failed or was uncertain; retain exact path {}: {error}",
                self.target_root
            )
        })
    }

    fn remove_target_roots(&self) -> Result<(), String> {
        let hosts = self.owned_roots.borrow().clone();
        for host in &hosts {
            validate_run_hosts(
                &self
                    .command(&[
                        "--json",
                        "run",
                        "--no-fold",
                        "--on",
                        host,
                        "--",
                        "rm",
                        "-rf",
                        "--",
                        &self.target_root,
                    ])
                    .map_err(|error| {
                        format!(
                            "target-root removal uncertain; retained {} on {host}: {error}",
                            self.target_root
                        )
                    })?,
                std::slice::from_ref(host),
                "target-root removal",
            )?;
            validate_run_hosts(
                &self
                    .command(&[
                        "--json",
                        "run",
                        "--no-fold",
                        "--on",
                        host,
                        "--",
                        "test",
                        "!",
                        "-e",
                        &self.target_root,
                    ])
                    .map_err(|error| {
                        format!(
                            "target-root absence uncertain; retained {} on {host}: {error}",
                            self.target_root
                        )
                    })?,
                std::slice::from_ref(host),
                "target-root absence assertion",
            )?;
            self.owned_roots.borrow_mut().retain(|owned| owned != host);
        }
        Ok(())
    }
}

fn validate_run_hosts(
    output: &Output,
    expected_hosts: &[String],
    operation: &str,
) -> Result<Vec<String>, String> {
    let (successful, result) = inspect_run_hosts(output, expected_hosts, operation);
    result.map(|()| successful)
}

fn require_submit_acknowledged(
    acknowledged: bool,
    target_root: &str,
    hosts: &[String],
) -> Result<(), String> {
    if acknowledged {
        Ok(())
    } else {
        Err(format!(
            "submit acknowledgment is uncertain; retain target root base {target_root} on {hosts:?}"
        ))
    }
}

fn inspect_run_hosts(
    output: &Output,
    expected_hosts: &[String],
    operation: &str,
) -> (Vec<String>, Result<(), String>) {
    let body: serde_json::Value = match serde_json::from_slice(&output.stdout) {
        Ok(body) => body,
        Err(error) => {
            return (
                Vec::new(),
                Err(format!("decode {operation} result: {error}")),
            );
        }
    };
    if body["command"] != "run" {
        return (
            Vec::new(),
            Err(format!("{operation} did not complete successfully: {body}")),
        );
    }
    let Some(rows) = body["results"].as_array() else {
        return (
            Vec::new(),
            Err(format!("{operation} response has no results array: {body}")),
        );
    };
    let mut observed = Vec::new();
    let mut successful = Vec::new();
    let mut failures = Vec::new();
    for row in rows {
        let Some(host) = row["host"].as_str() else {
            failures.push(format!("result omitted host: {row}"));
            continue;
        };
        observed.push(host.to_owned());
        if row["status"] != "ok" || row["exit"] != 0 {
            failures.push(format!("failed or uncertain on {host}: {row}"));
            continue;
        }
        successful.push(host.to_owned());
    }
    successful.retain(|host| expected_hosts.contains(host));
    successful.sort();
    successful.dedup();
    let mut expected = expected_hosts.to_vec();
    observed.sort();
    expected.sort();
    if body["ok"] != true {
        failures.push(format!("response marked incomplete: {body}"));
    }
    if observed != expected {
        failures.push(format!(
            "host results differ: observed {observed:?}, expected {expected:?}"
        ));
    }
    if !output.status.success() {
        failures.push(format!(
            "CLI exited {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    if !failures.is_empty() {
        return (
            successful,
            Err(format!("{operation}: {}", failures.join("; "))),
        );
    }
    (successful, Ok(()))
}

#[test]
#[cfg(unix)]
fn target_root_ownership_requires_complete_host_results_and_tracks_only_successes() {
    use std::os::unix::process::ExitStatusExt;

    let complete = Output {
        status: ExitStatus::from_raw(0),
        stdout: br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":0},{"host":"b","status":"ok","exit":0}]}"#.to_vec(),
        stderr: Vec::new(),
    };
    let (owned, result) = inspect_run_hosts(
        &complete,
        &["a".to_owned(), "b".to_owned()],
        "target-root mkdir",
    );
    assert_eq!(owned, vec!["a".to_owned(), "b".to_owned()]);
    assert!(result.is_ok());

    let output = Output {
        status: ExitStatus::from_raw(0),
        stdout: br#"{"ok":false,"command":"run","results":[{"host":"a","status":"ok","exit":0},{"host":"b","status":"failed","exit":1}]}"#.to_vec(),
        stderr: Vec::new(),
    };
    let (owned, result) = inspect_run_hosts(
        &output,
        &["a".to_owned(), "b".to_owned()],
        "target-root mkdir",
    );
    assert_eq!(owned, vec!["a".to_owned()]);
    assert!(result.is_err());

    let unexpected = Output {
        status: ExitStatus::from_raw(0),
        stdout: br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":0},{"host":"unscoped","status":"ok","exit":0}]}"#.to_vec(),
        stderr: Vec::new(),
    };
    let (owned, result) = inspect_run_hosts(&unexpected, &["a".to_owned()], "target-root mkdir");
    assert_eq!(owned, vec!["a".to_owned()]);
    assert!(result.is_err());
}

#[test]
fn uncertain_submit_ack_never_authorizes_target_root_removal() {
    let hosts = vec!["a".to_owned(), "b".to_owned()];
    assert!(require_submit_acknowledged(false, "/tmp/spacedeck-live-gang-id", &hosts).is_err());
    assert!(require_submit_acknowledged(true, "/tmp/spacedeck-live-gang-id", &hosts).is_ok());
}

#[test]
fn private_gang_inventory_overrides_default_and_host_state_roots() {
    let source = r#"
[defaults]
state_root = "/fixture-user/default"
job_retention_days = 7

[hosts.a]
addr = "a.example"
state_root = "/fixture-user/a"

[hosts.b]
addr = "b.example"
"#;
    let manifest_source = std::fs::read_to_string(manifest())
        .unwrap()
        .replace("on = \"%queue!%ci\"", "on = \"a,b\"");
    let (isolated, selected, target_root) =
        OwnedConfig::isolated_contents(source, &manifest_source, "a,b", "owned-id").unwrap();
    let (config, inventory) = spacedeck::Inventory::from_toml(&isolated).unwrap();
    let expected = "/tmp/spacedeck-live-gang-owned-id";
    assert_eq!(selected, vec!["a".to_owned(), "b".to_owned()]);
    assert_eq!(target_root, expected);
    assert_eq!(inventory.hosts().len(), 2);
    assert!(config.groups.is_empty());
    assert_eq!(
        config.hosts.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(config.defaults.state_root.as_deref(), Some(expected));
    assert_eq!(config.defaults.job_retention_days, 0);
    assert_eq!(
        inventory.get("a").unwrap().state_root.as_deref(),
        Some(expected)
    );
    assert_eq!(
        inventory.get("b").unwrap().state_root.as_deref(),
        Some(expected)
    );
    assert!(config.token_authority.is_none());
    assert!(!config.usage.enabled);

    let pinned = OwnedConfig::with_run_authority(
        &isolated,
        &selected,
        "a",
        "measured-machine-a",
        "owned-id",
    )
    .unwrap();
    let (pinned_config, pinned_inventory) = spacedeck::Inventory::from_toml(&pinned).unwrap();
    let authority = pinned_config.token_authority.as_ref().unwrap();
    assert_eq!(authority.locator, "a");
    assert_eq!(authority.machine_id, "measured-machine-a");
    assert_eq!(authority.namespace, "live-gang-owned-id");
    assert_eq!(pinned_config.defaults.state_root.as_deref(), Some(expected));
    assert_eq!(
        pinned_inventory.get("a").unwrap().state_root.as_deref(),
        Some(expected)
    );
    assert!(
        OwnedConfig::with_run_authority(
            &isolated,
            &selected,
            "outside-scope",
            "measured-machine-a",
            "owned-id",
        )
        .is_err()
    );
    assert!(OwnedConfig::with_run_authority(&isolated, &selected, "a", "", "owned-id").is_err());
    assert_eq!(
        OwnedConfig::parse_measured_machine_id(
            br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":0,"stdout":"machine_id=measured-machine-a\n"}]}"#,
            "a",
        )
        .unwrap(),
        "measured-machine-a"
    );
    for evidence in [
        br#"{"ok":true,"command":"run","results":[{"host":"b","status":"ok","exit":0,"stdout":"machine_id=wrong-host"}]}"#.as_slice(),
        br#"{"ok":true,"command":"run","results":[{"host":"a","status":"failed","exit":0,"stdout":"machine_id=failed"}]}"#.as_slice(),
        br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":1,"stdout":"machine_id=failed"}]}"#.as_slice(),
        br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":0,"stdout":"machine_id="}]}"#.as_slice(),
        br#"{"ok":true,"command":"run","results":[{"host":"a","status":"ok","exit":0,"stdout":"unexpected"}]}"#.as_slice(),
    ] {
        assert!(OwnedConfig::parse_measured_machine_id(evidence, "a").is_err());
    }
}

impl Drop for OwnedManifest {
    fn drop(&mut self) {
        if self.remove_on_drop.get()
            && let Err(error) = std::fs::remove_file(&self.path)
        {
            eprintln!(
                "cannot remove owned gang manifest {}: {error}",
                self.path.display()
            );
        }
    }
}

fn create_owned_manifest() -> Result<(String, OwnedManifest), String> {
    let source = std::fs::read_to_string(manifest())
        .map_err(|error| format!("read gang manifest source: {error}"))?;
    let needle = "name = \"distributed-service\"";
    if source.matches(needle).count() != 1 {
        return Err("gang manifest must contain exactly one canonical name field".to_owned());
    }
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("read clock for owned gang identity: {error}"))?
        .as_nanos();
    let mut serial = MANIFEST_SERIAL.fetch_add(1, Ordering::Relaxed);
    let directory = OwnedPrivateDirectory::create()?;
    loop {
        let name = format!("sd-live-gang-{}-{timestamp}-{serial}", std::process::id());
        let path = directory.path().join(format!("{name}.toml"));
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                serial = MANIFEST_SERIAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            Err(error) => return Err(format!("create owned gang manifest: {error}")),
        };
        let guard = OwnedManifest {
            path: path.clone(),
            directory,
            remove_on_drop: Cell::new(true),
        };
        let contents = source.replace(needle, &format!("name = \"{name}\""));
        if let Err(error) = file.write_all(contents.as_bytes()) {
            guard.retain_for_recovery();
            return Err(format!("write owned gang manifest: {error}"));
        }
        drop(file);
        return Ok((name, guard));
    }
}

#[test]
fn owned_manifest_uses_a_private_identity_and_removes_only_its_file() {
    let original = std::fs::read_to_string(manifest()).unwrap();
    let (first_name, first) = create_owned_manifest().unwrap();
    let (second_name, second) = create_owned_manifest().unwrap();
    assert_ne!(first_name, second_name);
    let first_path = first.path.clone();
    let second_path = second.path.clone();
    let first_contents = std::fs::read_to_string(&first_path).unwrap();
    assert!(first_contents.contains(&format!("name = \"{first_name}\"")));
    assert!(!first_contents.contains("name = \"distributed-service\""));
    assert_eq!(
        first_contents.replace(
            &format!("name = \"{first_name}\""),
            "name = \"distributed-service\""
        ),
        original
    );
    first.remove().unwrap();
    assert!(!first_path.exists(), "owned manifest remains after removal");
    assert!(
        second_path.exists(),
        "removing one manifest removed another"
    );
    second.remove().unwrap();
    assert!(
        !second_path.exists(),
        "second owned manifest remains after removal"
    );
}

fn cancel_and_verify(config: &OwnedConfig, set: &str, gang: &str) -> Result<(), String> {
    let cancelled = config
        .command(&["--json", "cancel", "--on", set, "--gang", gang])
        .map_err(|error| format!("run gang cancellation: {error}"))?;
    validate_cancel_completion(&cancelled, gang)?;
    // The CLI owns cancellation. Typed all-jobs polls below only prove that
    // every record in these exclusive roots is terminal and no process remains.
    require_submit_acknowledged(
        config.submit_acknowledged.get(),
        &config.target_root,
        &config.selected_hosts,
    )?;
    let acknowledged = config.acknowledged_jobs.borrow().clone();
    verify_owned_target_roots(config, &acknowledged)?;
    config.remove_target_roots()
}

fn validate_cleanup_poll_reports(
    selected_hosts: &[String],
    acknowledged: &[AcknowledgedGangRank],
    reports: &[Result<(String, spacedeck::job::PollReport), String>],
) -> Result<(), String> {
    if selected_hosts.is_empty() || acknowledged.is_empty() {
        return Err("cleanup proof needs selected hosts and acknowledged gang ranks".to_owned());
    }
    let expected_hosts: std::collections::BTreeSet<_> =
        selected_hosts.iter().map(String::as_str).collect();
    if expected_hosts.len() != selected_hosts.len() || reports.len() != expected_hosts.len() {
        return Err(format!(
            "cleanup poll did not cover each selected host exactly once: selected={selected_hosts:?}, reports={}",
            reports.len()
        ));
    }
    let mut expected_jobs = std::collections::BTreeMap::new();
    for job in acknowledged {
        if expected_jobs.insert(job.id.to_string(), job).is_some() {
            return Err(format!("duplicate acknowledged job id {}", job.id));
        }
        if !expected_hosts.contains(job.host.as_str()) {
            return Err(format!(
                "acknowledged rank {} names unselected host {}",
                job.rank, job.host
            ));
        }
    }

    let mut seen_hosts = std::collections::BTreeSet::new();
    let mut seen_jobs = std::collections::BTreeSet::new();
    let mut seen_acknowledged = std::collections::BTreeSet::new();
    for report in reports {
        let (host, report) = report
            .as_ref()
            .map_err(|error| format!("complete all-jobs liveness poll failed: {error}"))?;
        if !expected_hosts.contains(host.as_str()) || !seen_hosts.insert(host.as_str()) {
            return Err(format!("unexpected or duplicate poll host {host:?}"));
        }
        for observation in &report.jobs {
            let id = observation.id.to_string();
            if !seen_jobs.insert(id.clone()) {
                return Err(format!("job {id} appeared more than once in private roots"));
            }
            if observation.liveness_error.is_some() {
                return Err(format!(
                    "job {id} on {host} has unknown liveness: {:?}",
                    observation.liveness_error
                ));
            }
            if observation.group_alive || observation.supervisor_alive {
                return Err(format!(
                    "job {id} on {host} still has a live process group or supervisor"
                ));
            }
            if !matches!(
                &observation.status,
                spacedeck::job::JobStatus::Exited(_)
                    | spacedeck::job::JobStatus::Killed
                    | spacedeck::job::JobStatus::Lost
            ) {
                return Err(format!(
                    "job {id} on {host} is not safely terminal: {:?}",
                    observation.status
                ));
            }
            if let Some(expected) = expected_jobs.get(&id) {
                if expected.host.as_str() != host.as_str() {
                    return Err(format!(
                        "acknowledged rank {} job {id} appeared on {}, expected {}",
                        expected.rank, host, expected.host
                    ));
                }
                seen_acknowledged.insert(id);
            }
        }
    }
    let missing: Vec<_> = expected_jobs
        .keys()
        .filter(|id| !seen_acknowledged.contains(*id))
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "acknowledged gang jobs are absent from complete all-jobs polls: {missing:?}"
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn verify_owned_target_roots(
    owned: &OwnedConfig,
    acknowledged: &[AcknowledgedGangRank],
) -> Result<(), String> {
    const PER_HOST_POLL_TIMEOUT: Duration = Duration::from_secs(10);
    const OVERALL_POLL_TIMEOUT: Duration = Duration::from_secs(30);

    let source = std::fs::read_to_string(&owned.path)
        .map_err(|error| format!("read copied private inventory for cleanup proof: {error}"))?;
    let (config, inventory) = spacedeck::Inventory::from_toml(&source)
        .map_err(|error| format!("parse copied private inventory for cleanup proof: {error}"))?;
    let hosts = owned
        .selected_hosts
        .iter()
        .map(|name| {
            inventory
                .get(name)
                .cloned()
                .ok_or_else(|| format!("copied private inventory lost selected host {name:?}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let user = config
        .defaults
        .user
        .clone()
        .unwrap_or_else(|| "root".to_owned());
    let transport = spacedeck::local::HostTransport::from_ssh(
        spacedeck::ssh::SshTransport::from_user_config(user)
            .with_host_key_policy(spacedeck::ssh::HostKeyPolicy::Strict)
            .with_connect_timeout(config.defaults.connect_timeout)
            .with_handshake_timeout(config.defaults.handshake_timeout),
    );
    let client = spacedeck::jobs::JobClient::new(&transport);
    let selected_hosts = owned.selected_hosts.clone();
    let acknowledged = acknowledged.to_vec();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("create bounded cleanup poll runtime: {error}"))?;

    runtime.block_on(async move {
        let deadline = tokio::time::Instant::now() + OVERALL_POLL_TIMEOUT;
        let mut last_error = "cleanup proof did not complete".to_owned();
        loop {
            let mut reports = Vec::with_capacity(hosts.len());
            for host in &hosts {
                let extra: Vec<_> = acknowledged
                    .iter()
                    .filter(|job| job.host == host.name)
                    .map(|job| job.id.clone())
                    .collect();
                let poll_deadline =
                    (tokio::time::Instant::now() + PER_HOST_POLL_TIMEOUT).min(deadline);
                if tokio::time::Instant::now() >= deadline {
                    return Err(last_error);
                }
                let result = match tokio::time::timeout_at(
                    poll_deadline,
                    client.poll_scoped(host, &extra, spacedeck::launch::PollScope::All),
                )
                .await
                {
                    Ok(Ok(report)) => Ok((host.name.clone(), report)),
                    Ok(Err(error)) => Err(format!("{}: {error}", host.name)),
                    Err(_) => Err(format!(
                        "{}: all-jobs poll exceeded its deadline",
                        host.name
                    )),
                };
                reports.push(result);
            }
            match validate_cleanup_poll_reports(&selected_hosts, &acknowledged, &reports) {
                Ok(()) => return Ok(()),
                Err(error) => last_error = error,
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "cleanup proof did not reach confirmed absence before deadline: {last_error}"
                ));
            }
            tokio::time::sleep(remaining.min(Duration::from_millis(500))).await;
        }
    })
}

fn validate_cancel_completion(output: &Output, gang: &str) -> Result<(), String> {
    validate_cancel_completion_fields(
        output.status.success(),
        output.status.code(),
        &String::from_utf8_lossy(&output.stdout),
        &String::from_utf8_lossy(&output.stderr),
        gang,
    )
}

fn validate_cancel_completion_fields(
    succeeded: bool,
    code: Option<i32>,
    stdout: &str,
    stderr: &str,
    gang: &str,
) -> Result<(), String> {
    if succeeded {
        return validate_cancel_rows(stdout);
    }
    let text = format!("{stdout}\n{stderr}");
    let no_running_gang = format!("nothing to cancel: gang {gang:?} matched no running job");
    if text.contains(&no_running_gang) {
        // A launch may have timed out before it created any target job. The
        // complete, reachable active-jobs query below proves absence.
        return Ok(());
    }
    Err(format!("gang cancellation exited {code:?}: {text}"))
}

fn validate_cancel_rows(stdout: &str) -> Result<(), String> {
    let rows: Result<Vec<serde_json::Value>, _> =
        stdout.lines().map(serde_json::from_str).collect();
    let rows = rows.map_err(|error| format!("decode cancel result: {error}"))?;
    if rows.iter().any(|row| {
        row["command"] != "cancel"
            || row["ok"] != true
            || row["job_id"].as_str().is_none()
            || !matches!(
                row["result"].as_str(),
                Some("terminated" | "killed" | "already-gone")
            )
    }) {
        return Err(format!(
            "gang cancellation was not fully confirmed: {rows:?}"
        ));
    }
    Ok(())
}

fn validate_submit_output(
    stdout: &str,
    gang: &str,
    planned_assignments: &[(u64, String)],
) -> Result<Vec<AcknowledgedGangRank>, String> {
    for line in stdout.lines() {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if record["schema"] == spacedeck::contract::SCHEMA
            && record["ok"] == true
            && record["command"] == "submit"
            && record["kind"] == "gang"
            && record["gang"].as_str() == Some(gang)
        {
            if record.get("plan").is_some_and(|plan| plan != false) {
                continue;
            }
            let Some(launched) = record["launched"].as_array() else {
                continue;
            };
            if planned_assignments.is_empty() || launched.len() != planned_assignments.len() {
                continue;
            }
            let expected: std::collections::BTreeMap<_, _> =
                planned_assignments.iter().cloned().collect();
            if expected.len() != planned_assignments.len() {
                continue;
            }
            let mut seen_ranks = std::collections::BTreeSet::new();
            let mut seen_hosts = std::collections::BTreeSet::new();
            let mut seen_job_ids = std::collections::BTreeSet::new();
            let mut acknowledged = Vec::with_capacity(launched.len());
            let all_launched_match = launched.iter().all(|launch| {
                let Some(rank) = launch["rank"].as_u64() else {
                    return false;
                };
                let Some(host) = launch["host"].as_str() else {
                    return false;
                };
                let Some(job_id) = launch["job_id"].as_str() else {
                    return false;
                };
                let Ok(id) = spacedeck::job::JobId::parse(job_id) else {
                    return false;
                };
                if expected.get(&rank).map(String::as_str) != Some(host)
                    || !seen_ranks.insert(rank)
                    || !seen_hosts.insert(host)
                    || !seen_job_ids.insert(job_id)
                {
                    return false;
                }
                acknowledged.push(AcknowledgedGangRank {
                    rank,
                    host: host.to_owned(),
                    id,
                });
                true
            });
            if all_launched_match && seen_ranks.len() == expected.len() {
                return Ok(acknowledged);
            }
        }
    }
    Err(format!(
        "submit output did not acknowledge successful submission of every planned rank in owned gang {gang:?}"
    ))
}

fn probe_response_is_ready(http_success: bool, body: &[u8]) -> bool {
    if !http_success {
        return false;
    }
    let Ok(response) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    let Some(models) = response["data"].as_array() else {
        return false;
    };
    !models.is_empty()
        && models
            .iter()
            .all(|model| model["id"].as_str().is_some_and(|id| !id.trim().is_empty()))
}

fn probe_is_ready(result: Result<Output, BoundedCommandError>) -> Result<bool, String> {
    match result {
        Ok(probe) => Ok(probe_response_is_ready(
            probe.status.success(),
            &probe.stdout,
        )),
        Err(
            BoundedCommandError::TimedOut { .. } | BoundedCommandError::OutputLimitExceeded { .. },
        ) => Ok(false),
        Err(BoundedCommandError::Failed(error)) => {
            Err(format!("could not run curl model probe: {error}"))
        }
    }
}

#[test]
fn bounded_process_child_fixture() {
    if std::env::var_os("SPACEDECK_BOUNDED_CHILD_SLEEP").is_some() {
        #[cfg(target_os = "linux")]
        if let Some(pid_path) = std::env::var_os("SPACEDECK_BOUNDED_CHILD_PID") {
            let mut shell = Command::new("/bin/sh");
            shell
                .args(["-c", "sleep 30 & echo $! > \"$1\"; wait", "sh"])
                .arg(pid_path);
            let _status = shell.status().expect("wait for local grandchild fixture");
        }
        thread::sleep(Duration::from_secs(30));
    }
}

#[test]
fn bounded_command_timeout_kills_and_reaps_the_child() {
    let started = Instant::now();
    let pid_path = spacedeck_test_support::scratch_root().join(format!(
        "bounded-child-grandchild-{}.pid",
        std::process::id()
    ));
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["bounded_process_child_fixture", "--exact", "--nocapture"])
        .env_clear()
        .envs(spacedeck_test_support::coverage_profile())
        .env("SPACEDECK_BOUNDED_CHILD_SLEEP", "1")
        .env("SPACEDECK_BOUNDED_CHILD_PID", &pid_path);
    let error = run_bounded(command, Duration::from_millis(300)).unwrap_err();
    assert!(
        matches!(error, BoundedCommandError::TimedOut { status, .. } if !status.success()),
        "bounded child did not time out and get reaped: {error:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(3));
    #[cfg(target_os = "linux")]
    {
        let pid: u32 = std::fs::read_to_string(&pid_path)
            .expect("grandchild fixture recorded its pid")
            .trim()
            .parse()
            .expect("grandchild pid is numeric");
        let _ = std::fs::remove_file(pid_path);
        let state = settled_process_state(pid);
        assert!(
            state.is_none() || state.as_deref() == Some("Z"),
            "timed-out child left live grandchild {pid} in state {state:?}"
        );
    }
}

/// The `/proc` state of `pid` once a delivered SIGKILL has had time to land.
///
/// A group kill is asynchronous: straight after `killpg` returns, a grandchild
/// the fixture parked in `sleep` can still read `R` while the kernel tears it
/// down, which made a single immediate sample fail about half the time on an
/// unchanged tree. Polling for up to two seconds keeps the check honest — a
/// grandchild the kill missed sleeps on in `S` for its full thirty seconds and
/// still fails — without racing the kernel's own exit path.
#[cfg(target_os = "linux")]
fn settled_process_state(pid: u32) -> Option<String> {
    let read = || {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| stat.split_whitespace().nth(2).map(str::to_owned))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let state = read();
        if state.is_none() || state.as_deref() == Some("Z") || std::time::Instant::now() >= deadline
        {
            return state;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn bounded_output_overflow_kills_and_reaps_the_owned_group() {
    let pid_path = spacedeck_test_support::scratch_root().join(format!(
        "bounded-output-grandchild-{}.pid",
        std::process::id()
    ));
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            "sleep 30 & echo $! > \"$1\"; head -c 1048577 /dev/zero; wait",
            "sh",
        ])
        .arg(&pid_path);
    let error = run_bounded_with_output_limit(
        command,
        Duration::from_secs(5),
        Some(CURL_MAX_RESPONSE_BYTES),
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            BoundedCommandError::OutputLimitExceeded {
                stream: "stdout",
                limit: CURL_MAX_RESPONSE_BYTES
            }
        ),
        "overflow was not reported after bounded group cleanup: {error:?}"
    );
    let pid: u32 = std::fs::read_to_string(&pid_path)
        .expect("overflow fixture recorded its grandchild pid")
        .trim()
        .parse()
        .expect("grandchild pid is numeric");
    let _ = std::fs::remove_file(pid_path);
    let state = settled_process_state(pid);
    assert!(
        state.is_none() || state.as_deref() == Some("Z"),
        "output overflow left live grandchild {pid} in state {state:?}"
    );
}

#[test]
fn curl_probe_retries_http_failure_but_surfaces_spawn_failure() {
    let unavailable = run_bounded(Command::new("/bin/false"), Duration::from_secs(1)).unwrap();
    assert_eq!(probe_is_ready(Ok(unavailable)), Ok(false));

    let missing = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-missing-curl-fixture-{}",
        std::process::id()
    ));
    let error = run_bounded(Command::new(missing), Duration::from_secs(1)).unwrap_err();
    assert!(
        matches!(&error, BoundedCommandError::Failed(message) if message.starts_with("spawn child:")),
        "missing curl executable did not produce a spawn error: {error}"
    );
    assert!(probe_is_ready(Err(error)).is_err());
}

#[test]
fn model_probe_requires_a_nonempty_valid_model_listing() {
    assert!(probe_response_is_ready(
        true,
        br#"{"object":"list","data":[{"id":"served-model","object":"model"}]}"#
    ));
    assert!(!probe_response_is_ready(
        true,
        br#"{"object":"list","data":[]}"#
    ));
    assert!(!probe_response_is_ready(
        true,
        br#"{"object":"list","data":[{}]}"#
    ));
    assert!(!probe_response_is_ready(true, b"not json"));
    assert!(!probe_response_is_ready(
        false,
        br#"{"object":"list","data":[{"id":"served-model"}]}"#
    ));
}

#[test]
fn submit_acceptance_requires_the_successful_gang_envelope() {
    let planned_assignments = vec![(0, "queue-a".to_owned()), (1, "queue-b".to_owned())];
    let plan_output = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","plan":true,"assignments":[{"rank":0,"host":"queue-a"},{"rank":1,"host":"queue-b"}]}"#;
    assert!(validate_submit_output(plan_output, "owned-gang", &planned_assignments).is_err());
    let successful = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[{"rank":0,"host":"queue-a","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3E"},{"rank":1,"host":"queue-b","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3F"}]}"#;
    assert_eq!(
        validate_submit_output(successful, "owned-gang", &planned_assignments).unwrap(),
        vec![
            AcknowledgedGangRank {
                rank: 0,
                host: "queue-a".to_owned(),
                id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3E").unwrap(),
            },
            AcknowledgedGangRank {
                rank: 1,
                host: "queue-b".to_owned(),
                id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
            },
        ]
    );
    let empty_launch = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[]}"#;
    assert!(validate_submit_output(empty_launch, "owned-gang", &planned_assignments).is_err());
    let mismatched_launch = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[{"rank":0,"host":"queue-a","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3E"},{"rank":1,"host":"other-host","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3F"}]}"#;
    assert!(validate_submit_output(mismatched_launch, "owned-gang", &planned_assignments).is_err());
    let duplicate_launch = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[{"rank":0,"host":"queue-a","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3E"},{"rank":0,"host":"queue-a","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3F"}]}"#;
    assert!(validate_submit_output(duplicate_launch, "owned-gang", &planned_assignments).is_err());
    let duplicate_job_id = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[{"rank":0,"host":"queue-a","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3E"},{"rank":1,"host":"queue-b","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3E"}]}"#;
    assert!(validate_submit_output(duplicate_job_id, "owned-gang", &planned_assignments).is_err());
    let invalid_job_id = r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"owned-gang","launched":[{"rank":0,"host":"queue-a","job_id":"not-a-job-id"},{"rank":1,"host":"queue-b","job_id":"sd-01M0Q9KG24AKFRJAP7M14T8P3F"}]}"#;
    assert!(validate_submit_output(invalid_job_id, "owned-gang", &planned_assignments).is_err());
    assert!(validate_submit_output(
        r#"{"schema":"spacedeck/v1","ok":true,"command":"plan","kind":"gang","gang":"owned-gang"}"#,
        "owned-gang",
        &planned_assignments
    )
    .is_err());
    assert!(validate_submit_output(
        r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"matrix","gang":"owned-gang"}"#,
        "owned-gang",
        &planned_assignments
    )
    .is_err());
    assert!(validate_submit_output(
        r#"{"schema":"spacedeck/v1","ok":false,"command":"submit","kind":"gang","gang":"owned-gang"}"#,
        "owned-gang",
        &planned_assignments
    )
    .is_err());
    assert!(validate_submit_output(
        r#"{"schema":"spacedeck/v1","ok":true,"command":"submit","kind":"gang","gang":"other-gang"}"#,
        "owned-gang",
        &planned_assignments
    )
    .is_err());
    assert!(validate_submit_output("", "owned-gang", &planned_assignments).is_err());
}

#[test]
fn gang_cleanup_requires_confirmed_cancel_and_typed_completion_proof() {
    assert!(validate_cancel_rows("").is_ok());
    assert!(validate_cancel_rows(r#"{"command":"cancel","ok":false,"job_id":"job"}"#).is_err());
    assert!(
        validate_cancel_rows(
            r#"{"command":"cancel","ok":true,"job_id":"job","result":"no-such-job"}"#
        )
        .is_err()
    );
    assert!(
        validate_cancel_rows(
            r#"{"command":"cancel","ok":true,"job_id":"job","result":"terminated"}"#
        )
        .is_ok()
    );
    assert!(
        validate_cancel_completion_fields(
            false,
            Some(3),
            "",
            "Error: nothing to cancel: gang \"owned-gang\" matched no running job on @test-hosts",
            "owned-gang"
        )
        .is_ok()
    );
    assert!(
        validate_cancel_completion_fields(
            false,
            Some(3),
            "",
            "Error: nothing to cancel: gang \"other-gang\" matched no running job on @test-hosts",
            "owned-gang"
        )
        .is_err()
    );
}

fn cleanup_fixture_observation(
    id: &str,
    status: spacedeck::job::JobStatus,
    group_alive: bool,
    supervisor_alive: bool,
    gang: Option<&str>,
    liveness_error: Option<&str>,
) -> spacedeck::job::JobObservation {
    spacedeck::job::JobObservation {
        id: spacedeck::job::JobId::parse(id).unwrap(),
        run_id: None,
        run_id_error: None,
        status,
        pgid: Some(1234),
        group_alive,
        supervisor_alive,
        start_key: None,
        tag: None,
        manifest: None,
        gang: gang.map(str::to_owned),
        tenant: false,
        liveness_error: liveness_error.map(str::to_owned),
    }
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "fixture models one successful result in the fallible poll collection"
)]
fn cleanup_fixture_poll(
    host: &str,
    jobs: Vec<spacedeck::job::JobObservation>,
) -> Result<(String, spacedeck::job::PollReport), String> {
    Ok((
        host.to_owned(),
        spacedeck::job::PollReport {
            boot_id: "fixture-boot".to_owned(),
            jobs,
        },
    ))
}

#[test]
#[allow(clippy::too_many_lines)]
fn cleanup_poll_requires_each_acknowledged_rank_terminal_and_liveness_absent() {
    use spacedeck::job::JobStatus;

    let hosts = vec!["a".to_owned(), "b".to_owned()];
    let acknowledged = vec![
        AcknowledgedGangRank {
            rank: 0,
            host: "a".to_owned(),
            id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3E").unwrap(),
        },
        AcknowledgedGangRank {
            rank: 1,
            host: "b".to_owned(),
            id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
        },
    ];
    let valid = vec![
        cleanup_fixture_poll(
            "a",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                JobStatus::Exited(0),
                false,
                false,
                None,
                None,
            )],
        ),
        cleanup_fixture_poll(
            "b",
            vec![
                cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3F",
                    JobStatus::Killed,
                    false,
                    false,
                    Some("different-gang"),
                    None,
                ),
                cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3G",
                    JobStatus::Lost,
                    false,
                    false,
                    None,
                    None,
                ),
            ],
        ),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &valid).is_ok());

    let extra_running_without_gang = vec![
        cleanup_fixture_poll(
            "a",
            vec![
                cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                    JobStatus::Exited(0),
                    false,
                    false,
                    Some("owned-gang"),
                    None,
                ),
                cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3G",
                    JobStatus::Running,
                    false,
                    false,
                    None,
                    None,
                ),
            ],
        ),
        cleanup_fixture_poll(
            "b",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3F",
                JobStatus::Killed,
                false,
                false,
                Some("owned-gang"),
                None,
            )],
        ),
    ];
    assert!(
        validate_cleanup_poll_reports(&hosts, &acknowledged, &extra_running_without_gang).is_err()
    );

    let running_without_gang = vec![
        cleanup_fixture_poll(
            "a",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                JobStatus::Running,
                false,
                false,
                None,
                None,
            )],
        ),
        cleanup_fixture_poll("b", Vec::new()),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &running_without_gang).is_err());

    let running_with_wrong_gang = vec![
        cleanup_fixture_poll("a", Vec::new()),
        cleanup_fixture_poll(
            "b",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3F",
                JobStatus::Running,
                false,
                false,
                Some("different-gang"),
                None,
            )],
        ),
    ];
    assert!(
        validate_cleanup_poll_reports(&hosts, &acknowledged, &running_with_wrong_gang).is_err()
    );

    let unkillable = vec![
        cleanup_fixture_poll(
            "a",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                JobStatus::Unkillable,
                false,
                false,
                Some("owned-gang"),
                None,
            )],
        ),
        cleanup_fixture_poll("b", Vec::new()),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &unkillable).is_err());

    for (group_alive, supervisor_alive) in [(true, false), (false, true)] {
        let live_terminal = vec![
            cleanup_fixture_poll(
                "a",
                vec![cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                    JobStatus::Exited(0),
                    group_alive,
                    supervisor_alive,
                    Some("owned-gang"),
                    None,
                )],
            ),
            cleanup_fixture_poll(
                "b",
                vec![cleanup_fixture_observation(
                    "sd-01M0Q9KG24AKFRJAP7M14T8P3F",
                    JobStatus::Exited(0),
                    false,
                    false,
                    Some("owned-gang"),
                    None,
                )],
            ),
        ];
        assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &live_terminal).is_err());
    }

    let missing_rank = vec![
        cleanup_fixture_poll(
            "a",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                JobStatus::Exited(0),
                false,
                false,
                Some("owned-gang"),
                None,
            )],
        ),
        cleanup_fixture_poll("b", Vec::new()),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &missing_rank).is_err());
    let no_observations = vec![
        cleanup_fixture_poll("a", Vec::new()),
        cleanup_fixture_poll("b", Vec::new()),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &no_observations).is_err());

    let liveness_unknown = vec![
        cleanup_fixture_poll(
            "a",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3E",
                JobStatus::Exited(0),
                false,
                false,
                Some("owned-gang"),
                Some("probe denied"),
            )],
        ),
        cleanup_fixture_poll(
            "b",
            vec![cleanup_fixture_observation(
                "sd-01M0Q9KG24AKFRJAP7M14T8P3F",
                JobStatus::Exited(0),
                false,
                false,
                Some("owned-gang"),
                None,
            )],
        ),
    ];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &liveness_unknown).is_err());
    let malformed_poll = spacedeck::job::PollReport::parse_complete("job\tbad")
        .map(|report| ("a".to_owned(), report))
        .map_err(|error| error.to_string());
    let malformed = vec![malformed_poll, cleanup_fixture_poll("b", Vec::new())];
    assert!(validate_cleanup_poll_reports(&hosts, &acknowledged, &malformed).is_err());
}

struct GangCleanup<F>
where
    F: Fn(&str, &str) -> Result<(), String>,
{
    set: String,
    gang: String,
    armed: bool,
    cleanup: F,
}

impl<F> GangCleanup<F>
where
    F: Fn(&str, &str) -> Result<(), String>,
{
    fn new(set: &str, gang: &str, cleanup: F) -> Self {
        Self {
            set: set.to_owned(),
            gang: gang.to_owned(),
            armed: true,
            cleanup,
        }
    }

    fn cancel_and_verify(&mut self) -> Result<(), String> {
        let result = (self.cleanup)(&self.set, &self.gang);
        if result.is_ok() {
            self.armed = false;
        }
        result
    }
}

impl<F> Drop for GangCleanup<F>
where
    F: Fn(&str, &str) -> Result<(), String>,
{
    fn drop(&mut self) {
        if self.armed
            && let Err(error) = (self.cleanup)(&self.set, &self.gang)
        {
            eprintln!("live gang cleanup failed for {}: {error}", self.gang);
        }
    }
}

fn submit_with_cleanup_guard<F, S>(
    set: &str,
    gang: &str,
    submit: S,
    cleanup: F,
) -> (Result<Output, BoundedCommandError>, GangCleanup<F>)
where
    F: Fn(&str, &str) -> Result<(), String>,
    S: FnOnce() -> Result<Output, BoundedCommandError>,
{
    let guard = GangCleanup::new(set, gang, cleanup);
    (submit(), guard)
}

#[test]
fn lost_submit_output_cleans_the_preselected_owned_gang() {
    let started = std::cell::Cell::new(false);
    let cancelled = std::cell::RefCell::new(None::<(String, String)>);
    let name = "sd-live-gang-private-test-42";
    let (submit_result, mut cleanup) = submit_with_cleanup_guard(
        "test-hosts",
        name,
        || {
            started.set(true);
            Err(BoundedCommandError::Failed(
                "submit timed out before returning output".to_owned(),
            ))
        },
        |set, gang| {
            *cancelled.borrow_mut() = Some((set.to_owned(), gang.to_owned()));
            Ok(())
        },
    );
    assert!(started.get(), "fake submit did not start");
    assert!(submit_result.is_err(), "fake submit output was not lost");
    cleanup.cancel_and_verify().unwrap();
    let actual = cancelled.borrow().clone();
    assert_eq!(actual, Some(("test-hosts".to_owned(), name.to_owned())));
}

#[test]
#[ignore = "needs two joined Queues; set SPACEDECK_LIVE_GANG"]
#[allow(clippy::too_many_lines)]
fn the_recipe_plans_two_ranks_on_distinct_queues_and_serves_a_model() {
    require_private_local_state()
        .unwrap_or_else(|error| panic!("private HOME/XDG/TMP prerequisite failed: {error}"));
    let set = std::env::var("SPACEDECK_LIVE_GANG")
        .expect("SPACEDECK_LIVE_GANG is required when this ignored test is selected");
    assert!(
        !set.trim().is_empty(),
        "SPACEDECK_LIVE_GANG must name the explicitly authorized host set"
    );
    let (gang, owned_manifest) = create_owned_manifest()
        .unwrap_or_else(|error| panic!("create private gang manifest: {error}"));
    let owned_config = OwnedConfig::create(&gang, &set)
        .unwrap_or_else(|error| panic!("create private gang inventory: {error}"));
    let set = owned_config.selected_hosts.join(",");
    let path = owned_manifest.path.clone();
    let plan = owned_config
        .command(&[
            "--json",
            "submit",
            "--plan",
            "--on",
            &set,
            path.to_str().unwrap(),
        ])
        .expect("run the gang plan command");
    assert_eq!(
        plan.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&plan.stdout).unwrap();
    assert_eq!(body["kind"], "gang", "{body}");
    assert_eq!(body["gang"], gang, "plan named another gang: {body}");
    let ranks = body["assignments"].as_array().cloned().unwrap_or_default();
    assert!(ranks.len() >= 2, "{body}");
    let planned_assignments: Vec<(u64, String)> = ranks
        .iter()
        .map(|rank| {
            (
                rank["rank"].as_u64().expect("planned rank number"),
                rank["host"].as_str().expect("planned host name").to_owned(),
            )
        })
        .collect();
    let hosts: std::collections::BTreeSet<&str> =
        ranks.iter().filter_map(|r| r["host"].as_str()).collect();
    assert_eq!(hosts.len(), ranks.len(), "one rank per Queue: {body}");
    let coord = body["coord"].as_str().unwrap_or_default();
    assert!(coord.ends_with(":6379"), "{body}");
    let peer_list = body["peers"].as_array().expect("planned peer list");
    assert!(!peer_list.is_empty(), "{body}");
    let rank_zero_peer = peer_list[0].as_str().expect("rank-zero peer address");
    assert_eq!(
        coord, rank_zero_peer,
        "rank-zero coordinator differs from peer list: {body}"
    );

    // For real: place, wait for the model server, cancel.
    if let Err(error) = owned_config.create_target_roots() {
        owned_manifest.retain_for_recovery();
        owned_config.retain_for_recovery();
        panic!("create owned private target roots: {error}");
    }

    let (submitted, mut cleanup) = submit_with_cleanup_guard(
        &set,
        &gang,
        || owned_config.command(&["--json", "submit", "--on", &set, path.to_str().unwrap()]),
        |set, gang| {
            let result = cancel_and_verify(&owned_config, set, gang);
            if result.is_err() {
                owned_manifest.retain_for_recovery();
                owned_config.retain_for_recovery();
            }
            result
        },
    );
    let exercise = (|| -> Result<(), String> {
        let submitted = submitted.map_err(|error| format!("submit owned gang: {error}"))?;
        if !submitted.status.success() {
            return Err(format!(
                "gang submit exited {:?}: {}",
                submitted.status.code(),
                String::from_utf8_lossy(&submitted.stderr)
            ));
        }
        let acknowledged = validate_submit_output(
            &String::from_utf8_lossy(&submitted.stdout),
            &gang,
            &planned_assignments,
        )?;
        owned_config.acknowledge_submit(acknowledged);
        let head = rank_zero_peer
            .strip_suffix(":6379")
            .ok_or_else(|| format!("invalid planned peer address {rank_zero_peer:?}: {body}"))?;
        let url = format!("http://{head}:8000/v1/models");
        let deadline = Instant::now() + Duration::from_secs(600);
        let mut answered = false;
        while Instant::now() < deadline {
            let mut command = Command::new("curl");
            command.args([
                "--connect-timeout",
                &CURL_CONNECT_TIMEOUT.as_secs().to_string(),
                "--max-time",
                &CURL_MAX_TIME.as_secs().to_string(),
                "--max-filesize",
                &CURL_MAX_RESPONSE_BYTES.to_string(),
                "-fsS",
                &url,
            ]);
            if probe_is_ready(run_bounded_with_output_limit(
                command,
                CURL_PROCESS_TIMEOUT,
                Some(CURL_MAX_RESPONSE_BYTES),
            ))? {
                answered = true;
                break;
            }
            thread::sleep(Duration::from_secs(10));
        }
        if answered {
            Ok(())
        } else {
            Err(format!("rank 0 never answered {url}"))
        }
    })();
    let cleanup_result = cleanup.cancel_and_verify();
    let manifest_result = if cleanup_result.is_ok() {
        owned_manifest.remove()
    } else {
        Ok(())
    };
    assert!(
        cleanup_result.is_ok(),
        "gang cancellation and absence verification failed: {cleanup_result:?}"
    );
    assert!(
        manifest_result.is_ok(),
        "owned manifest removal failed: {manifest_result:?}"
    );
    exercise.unwrap_or_else(|error| panic!("live gang exercise failed: {error}"));
}
