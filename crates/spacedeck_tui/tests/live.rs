//! The cockpit, rendered against a real fleet.
//!
//! Ignored by default and env-gated, like every other live test here: the
//! canned tests prove the view logic, and this proves the wiring between it and
//! an actual host. It checks real telemetry and that the jobs view can read the
//! explicitly private target root. An empty private root is not positive job
//! coverage.

#![cfg(feature = "native")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use spacedeck::Inventory;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck_tui::{App, FleetOps, NativeOps, View};

#[cfg(unix)]
fn is_private_state_candidate(
    candidate: &std::path::Path,
    paths: &[(&str, std::path::PathBuf)],
    home_owner: u32,
) -> bool {
    use std::os::unix::fs::MetadataExt;

    let private_and_owned = std::fs::metadata(candidate)
        .is_ok_and(|metadata| metadata.uid() == home_owner && metadata.mode() & 0o777 == 0o700);
    private_and_owned && paths.iter().all(|(_, path)| path.starts_with(candidate))
}

#[cfg(unix)]
fn private_state_root(
    paths: &[(&str, std::path::PathBuf)],
    home_owner: u32,
) -> Result<std::path::PathBuf, String> {
    let tmp = paths
        .iter()
        .find(|(name, _)| *name == "TMPDIR")
        .map(|(_, path)| path)
        .ok_or_else(|| "TMPDIR is missing".to_owned())?;
    tmp.ancestors()
        .find(|candidate| is_private_state_candidate(candidate, paths, home_owner))
        .map(std::path::Path::to_path_buf)
        .ok_or_else(|| {
            format!(
                "TMPDIR {} and local stores need a common user-owned mode-0700 root",
                tmp.display()
            )
        })
}

#[cfg(unix)]
fn require_private_local_state() {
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
    let paths: Vec<_> = values
        .into_iter()
        .map(|(name, value)| {
            let value = value
                .unwrap_or_else(|_| panic!("{name} must point inside a private test state root"));
            let path = std::fs::canonicalize(&value)
                .unwrap_or_else(|error| panic!("cannot resolve {name}={value}: {error}"));
            assert!(
                path.is_dir(),
                "{name} is not a directory: {}",
                path.display()
            );
            (name, path)
        })
        .collect();
    let home = paths
        .iter()
        .find(|(name, _)| *name == "HOME")
        .unwrap()
        .1
        .clone();
    let home_owner = std::fs::metadata(&home).unwrap().uid();
    private_state_root(&paths, home_owner)
        .unwrap_or_else(|error| panic!("local stores need private test state roots: {error}"));
}

#[cfg(unix)]
#[test]
fn private_state_root_accepts_sibling_store_directories() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let root = std::env::temp_dir().join(format!(
        "spacedeck-live-state-check-{}",
        spacedeck::job::JobId::mint()
    ));
    std::fs::create_dir(&root).expect("create private state test root");
    let cleanup = PrivateStateFixture(root.clone());
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
        .expect("secure private state test root");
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
            std::fs::create_dir(&path).expect("create sibling local store directory");
            (
                *name,
                std::fs::canonicalize(path).expect("resolve local store directory"),
            )
        })
        .collect();
    let owner = std::fs::metadata(&paths[0].1).unwrap().uid();
    assert_eq!(
        private_state_root(&paths, owner).as_deref(),
        Ok(root.as_path())
    );

    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o710))
        .expect("make parent insufficiently private");
    assert!(!is_private_state_candidate(&root, &paths, owner));
    if let Ok(selected) = private_state_root(&paths, owner) {
        assert_ne!(selected, root);
        assert!(is_private_state_candidate(&selected, &paths, owner));
    }
    drop(cleanup);
}

#[cfg(unix)]
struct PrivateStateFixture(std::path::PathBuf);

#[cfg(unix)]
impl Drop for PrivateStateFixture {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "cannot remove private state fixture {}: {error}",
                self.0.display()
            );
        }
    }
}

#[cfg(not(unix))]
fn require_private_local_state() {
    panic!("live native fixtures require Unix private state roots");
}

fn live_target_state_root() -> String {
    format!("/tmp/spacedeck-live-tui-{}", spacedeck::job::JobId::mint())
}

fn live_config_text(addr: &str, state_root: &str) -> String {
    format!(
        "[hosts.live]\naddr = {addr:?}\nstate_root = {state_root:?}\ntags = [\"gpu\"]\n\n[defaults]\njob_retention_days = 0\n\n[sync.demo]\ndirection = \"push\"\nsources = [\"~/x\"]\nto = \"live:~/y\"\n"
    )
}

#[test]
fn live_fixture_config_uses_private_target_root_and_disables_retention() {
    let root = live_target_state_root();
    let id = root.strip_prefix("/tmp/spacedeck-live-tui-").unwrap();
    spacedeck::job::JobId::parse(id).expect("private target root contains a minted job id");
    let (config, inventory) = Inventory::from_toml(&live_config_text("host.example", &root))
        .expect("parse private live fixture config");
    assert_eq!(config.defaults.job_retention_days, 0);
    assert_eq!(
        inventory.get("live").unwrap().state_root.as_deref(),
        Some(root.as_str())
    );
}

fn screen(app: &App) -> String {
    let backend = TestBackend::new(110, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| spacedeck_tui::view::draw(frame, app))
        .unwrap();
    let buffer = terminal.backend().buffer().clone();
    (0..buffer.area.height)
        .map(|y| {
            (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn the_fleet_view_renders_a_real_host() {
    // NativeOps discovers local ring, usage, plan and audit stores. Keep all of
    // them inside the caller's private HOME/XDG/TMP roots before any host IO.
    require_private_local_state();
    let addr = std::env::var("SPACEDECK_LIVE_HOST")
        .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
    assert!(
        !addr.trim().is_empty(),
        "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
    );
    let state_root = live_target_state_root();
    let (mut config, inventory) =
        Inventory::from_toml(&live_config_text(&addr, &state_root)).unwrap();
    config.defaults.job_retention_days = 0;
    let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport =
        SshTransport::from_user_config(user).with_host_key_policy(HostKeyPolicy::Strict);
    let ops = NativeOps::new(config, inventory, transport).unwrap();

    let mut app = App::new(ops.sync_profiles());
    let hosts = ops.fleet().await.unwrap();
    assert_eq!(hosts.len(), 1);
    assert!(hosts[0].reachable, "the live host did not answer");
    app.absorb_fleet(hosts);

    let rendered = screen(&app);
    assert!(rendered.contains("live"), "{rendered}");
    assert!(rendered.contains("up"), "{rendered}");
    // The whole point of the grid: real numbers, not dashes where a probe
    // silently returned nothing.
    assert!(
        !rendered.contains("-              -"),
        "the fleet row is all dashes, so the probe answered nothing:\n{rendered}"
    );

    // Jobs are read from this run's fresh target root. An empty private root is
    // a valid observation, not positive coverage of the operator's jobs.
    app.view = View::Jobs;
    app.absorb_jobs(ops.jobs(false).await.unwrap().rows);
    let rendered = screen(&app);
    assert!(rendered.contains("Jobs"), "{rendered}");

    // And the sync view reads the same profiles the CLI would.
    app.view = View::Sync;
    let rendered = screen(&app);
    assert!(rendered.contains("demo"), "{rendered}");
    assert!(rendered.contains("push"), "{rendered}");
}
