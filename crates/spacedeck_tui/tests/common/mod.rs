#[cfg(unix)]
pub fn is_private_state_candidate(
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
pub fn private_state_root(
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
pub fn require_private_local_state() {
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

#[cfg(not(unix))]
pub fn require_private_local_state() {
    panic!("live native fixtures require Unix private state roots");
}

#[cfg(unix)]
#[test]
fn private_state_root_accepts_sibling_store_directories() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let root = spacedeck_test_support::scratch_root().join(format!(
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
