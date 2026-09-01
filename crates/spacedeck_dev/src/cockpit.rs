//! `cargo dev build-cockpit`: the browser bundle, built the same way twice.
//!
//! Two steps that have to agree — a `wasm32-unknown-unknown` release build and
//! a `wasm-bindgen` pass over its output — with a specific target flag and a
//! specific output name that `index.html` imports. Written down as a command so
//! nobody has to remember them, and so CI runs exactly what a person runs.

use std::path::PathBuf;
use std::process::Command;

use crate::error::{Error, Result};
use crate::generated_doc::repo_root;

/// This task's name, for fail-closed messages.
const TASK: &str = "build-cockpit";

/// Builds the cockpit into `out`.
///
/// # Errors
///
/// When either step fails, or when `wasm-bindgen` is not installed — which is
/// worth naming, because the alternative is a "no such file" that reads like a
/// bug in this code.
pub fn build(out: Option<PathBuf>) -> Result<()> {
    let root = repo_root();
    // The same `target_dir` the artifact is read from, for the same reason: a
    // `CARGO_TARGET_DIR` pointing elsewhere would otherwise have the bundle
    // land in the repository while everything else it is built from does not.
    let out = out.unwrap_or_else(|| target_dir(&root).join("cockpit"));

    run(
        "cargo",
        &[
            "build",
            "--release",
            "-p",
            "spacedeck_cockpit",
            "--target",
            "wasm32-unknown-unknown",
        ],
        &root,
    )?;

    // Cargo's target directory is configurable, so it is asked for rather than
    // assumed: a `CARGO_TARGET_DIR` pointing elsewhere is common and the
    // hardcoded path would silently bundle a stale artifact.
    let artifact = target_dir(&root)
        .join("wasm32-unknown-unknown")
        .join("release")
        .join("spacedeck_cockpit.wasm");
    if !artifact.exists() {
        return Err(Error::unclassifiable(
            TASK,
            format!("{} was not produced by the build", artifact.display()),
        ));
    }

    std::fs::create_dir_all(&out).map_err(|io| Error::io(out.display().to_string(), io))?;
    run(
        "wasm-bindgen",
        &[
            "--target",
            "web",
            "--no-typescript",
            "--out-dir",
            &out.display().to_string(),
            // `index.html` imports `./cockpit.js`; the name is a contract
            // between these two files rather than a default.
            "--out-name",
            "cockpit",
            &artifact.display().to_string(),
        ],
        &root,
    )?;

    println!("cockpit: bundled into {}", out.display());
    println!(
        "cockpit: serve it with `spacedeck serve --cockpit {}`",
        out.display()
    );
    Ok(())
}

/// Cargo's target directory, as cargo itself reports it.
fn target_dir(root: &std::path::Path) -> PathBuf {
    let output = Command::new("cargo")
        .args(["metadata", "--format-version", "1", "--no-deps"])
        .current_dir(root)
        .output();
    let fallback = root.join("target");
    let Ok(output) = output else {
        return fallback;
    };
    let text = String::from_utf8_lossy(&output.stdout);
    // A four-line hand parse rather than a serde_json dependency in the xtask
    // for one field.
    text.split("\"target_directory\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .map_or(fallback, PathBuf::from)
}

fn run(program: &str, args: &[&str], cwd: &std::path::Path) -> Result<()> {
    let status = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .status()
        .map_err(|io| {
            Error::unclassifiable(
                TASK,
                format!(
                    "could not run `{program}`: {io}. \
                     `wasm-bindgen` comes from `cargo install wasm-bindgen-cli`, \
                     and the target from `rustup target add wasm32-unknown-unknown`"
                ),
            )
        })?;
    if !status.success() {
        return Err(Error::unclassifiable(
            TASK,
            format!("`{program} {}` failed", args.join(" ")),
        ));
    }
    Ok(())
}
