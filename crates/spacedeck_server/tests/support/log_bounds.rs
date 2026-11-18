#![allow(dead_code)]

use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt as _;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use spacedeck::job::{JobId, StateRoot};
use spacedeck::plan::PlanStore;
use spacedeck::transport::{LocalTransport, Transport};
use spacedeck::{Inventory, contract};
use spacedeck_server::Spacedeck;
use std::fs::{DirBuilder, OpenOptions};
use std::io::ErrorKind;
use std::process::Command;
use std::{fs, io, process};

const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
const STDOUT_BYTES: usize = 1_100_000;
const STDERR_BYTES: usize = 1_200_000;
const CORE_LOG_CEILING: usize = 256 * 1024;

static SERIAL: AtomicU64 = AtomicU64::new(0);

pub(crate) struct StoredLogJob {
    pub(crate) deck: Spacedeck,
    pub(crate) job: String,
    pub(crate) stdout_bytes: usize,
    pub(crate) stderr_bytes: usize,
    pub(crate) root: PathBuf,
}

impl StoredLogJob {
    pub(crate) fn cleanup(self) {
        let StoredLogJob { deck, root, .. } = self;
        {
            let _deck = deck;
        }
        fs::remove_dir_all(root).expect("remove private log bounds fixture");
    }
}

pub(crate) fn stored_log_job(name: &str) -> StoredLogJob {
    stored_log_job_over(name, Arc::new(LocalTransport::new()))
}

/// As [`stored_log_job`], with the deck over `transport`, which should reach
/// the fixture's local state root.
pub(crate) fn stored_log_job_over(name: &str, transport: Arc<dyn Transport>) -> StoredLogJob {
    stored_log_job_configured(name, transport, "")
}

/// As [`stored_log_job_over`], with `config` (TOML tables such as
/// `[defaults]`) placed before the fixture's host table.
pub(crate) fn stored_log_job_configured(
    name: &str,
    transport: Arc<dyn Transport>,
    config: &str,
) -> StoredLogJob {
    let root = loop {
        let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
        let candidate = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-log-bounds-{}-{name}-{serial}",
            process::id()
        ));
        match private_dir_builder().create(&candidate) {
            Ok(()) => break candidate,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create private log bounds fixture: {error}"),
        }
    };
    let target = root.join("target");
    private_dir_builder()
        .recursive(true)
        .create(&target)
        .unwrap();
    let inventory_text = format!(
        "{config}[hosts.target]\naddr = \"target\"\nstate_root = {:?}\n",
        target.display().to_string()
    );
    let (config, inventory) = Inventory::from_toml(&inventory_text).unwrap();
    let id = JobId::parse(JOB).unwrap();
    let state_root = StateRoot::under(&target.to_string_lossy(), &local_machine_id());
    let job_dir = PathBuf::from(state_root.job_dir(&id));
    private_dir_builder()
        .recursive(true)
        .create(&job_dir)
        .unwrap();

    let mut stdout = Vec::with_capacity(STDOUT_BYTES);
    stdout.extend_from_slice("é".as_bytes());
    stdout.extend_from_slice(b"utf8-next:");
    while stdout.len() < CORE_LOG_CEILING - b"CAP-".len() {
        stdout.push(b'q');
    }
    stdout.extend_from_slice(b"CAP-BOUNDARY-NEXT");
    while stdout.len() < STDOUT_BYTES {
        stdout.push(b'z');
    }
    let stderr = b"stderr\n".repeat(STDERR_BYTES / b"stderr\n".len());
    write_private(
        job_dir.join("meta.json"),
        serde_json::json!({
            "schema": contract::SCHEMA,
            "job_id": JOB,
            "host": "target",
            "owner": "log-bounds-test",
            "submitted_at": "2026-09-15T00:00:00Z",
            "log_cap_bytes": 0,
        })
        .to_string(),
    )
    .unwrap();
    write_private(job_dir.join("status"), b"exited:0\n").unwrap();
    write_private(job_dir.join("log_generation"), b"7\n").unwrap();
    write_private(job_dir.join("stdout.log"), &stdout).unwrap();
    write_private(job_dir.join("stderr.log"), &stderr).unwrap();

    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        transport,
        PlanStore::at(root.join("plans")),
        None,
        None,
        None,
    );
    StoredLogJob {
        deck,
        job: JOB.to_owned(),
        stdout_bytes: stdout.len(),
        stderr_bytes: stderr.len(),
        root,
    }
}

/// Set creation modes before any fixture data becomes visible.
fn private_dir_builder() -> DirBuilder {
    let builder = DirBuilder::new();
    #[cfg(unix)]
    {
        let mut builder = builder;
        builder.mode(0o700);
        builder
    }
    #[cfg(not(unix))]
    {
        builder
    }
}

fn write_private(path: PathBuf, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path)?.write_all(contents.as_ref())
}

fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    let output = Command::new("uname")
        .arg("-n")
        .output()
        .expect("uname target identity");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}
