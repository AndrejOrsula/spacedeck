//! Test-only helpers shared by unit-test modules.

#![allow(clippy::panic, reason = "test fixtures fail loudly")]

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
pub(crate) fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}

/// Installs `bin/wc`, which runs the real `wc` and then, on its first call
/// only, appends `extra` to `log`: a job writing between a script's size
/// sample and its read. Prepend `bin` to `PATH` to use it.
pub(crate) fn install_wc_that_grows(bin: &std::path::Path, log: &std::path::Path, extra: &str) {
    install_then_once(
        bin,
        "wc",
        &format!(
            "printf %s {extra} >>{log}",
            extra = crate::render::sh_quote(extra),
            log = crate::render::sh_quote(&log.to_string_lossy()),
        ),
    );
}

/// Installs `bin/<tool>`, which runs the real `tool` and then, on its first
/// call only, runs the shell command `action`. Prepend `bin` to `PATH` to use
/// it.
pub(crate) fn install_then_once(bin: &std::path::Path, tool: &str, action: &str) {
    let real = std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .map(|directory| directory.join(tool))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| panic!("no {tool} on PATH"));
    let marker = bin.join(format!("{tool}.ran"));
    install_executable(
        bin.join(tool),
        format!(
            "#!/bin/sh\n{real} \"$@\"\nstatus=$?\nif [ ! -e {marker} ]; then : >{marker}; {action}; fi\nexit $status\n",
            real = crate::render::sh_quote(&real.to_string_lossy()),
            marker = crate::render::sh_quote(&marker.to_string_lossy()),
        ),
    );
}
