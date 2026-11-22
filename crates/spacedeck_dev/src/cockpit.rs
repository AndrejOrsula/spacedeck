//! `cargo dev build-cockpit`: the browser bundle, built the same way twice.
//!
//! Two steps that have to agree — a `wasm32-unknown-unknown` release build and
//! a `wasm-bindgen` pass over its output — with a specific target flag and a
//! specific output name that `index.html` imports. Written down as a command so
//! nobody has to remember them, and so CI runs exactly what a person runs.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::error::{Error, Result};
use crate::generated_doc;
use std::io::ErrorKind;
use std::{env, fs};

/// This task's name, for fail-closed messages.
const TASK: &str = "build-cockpit";
/// What `wasm-bindgen --out-name cockpit` writes; `index.html` and release
/// packaging both need the pair.
const BUNDLE_OUTPUTS: [&str; 2] = ["cockpit.js", "cockpit_bg.wasm"];

#[derive(Debug, serde::Deserialize)]
struct CargoMetadata {
    target_directory: PathBuf,
}

/// Builds the cockpit into `out`.
///
/// # Errors
///
/// When either step fails, or when `wasm-bindgen` is not installed — which is
/// worth naming, because the alternative is a "no such file" that reads like a
/// bug in this code.
pub fn build(out: Option<PathBuf>) -> Result<()> {
    let root = generated_doc::repo_root();
    build_at(&root, out, Path::new("cargo"), Path::new("wasm-bindgen"))
}

/// Builds the cockpit with explicit command paths.
///
/// Keeping the command paths at this seam lets the production path use the
/// user's tools while subprocess fixtures exercise the same command and file
/// boundaries without changing the process environment.
fn build_at(root: &Path, out: Option<PathBuf>, cargo: &Path, wasm_bindgen: &Path) -> Result<()> {
    let out = absolute_out(out)?;

    // The same `target_dir` the artifact is read from, for the same reason: a
    // `CARGO_TARGET_DIR` pointing elsewhere would otherwise have the bundle
    // land in the repository while everything else it is built from does not.
    let target = target_dir(cargo, root)?;
    let out = out.unwrap_or_else(|| target.join("cockpit"));

    run(
        cargo,
        &[
            "build",
            "--locked",
            "--release",
            "-p",
            "spacedeck_cockpit",
            "--target",
            "wasm32-unknown-unknown",
        ],
        root,
    )?;

    let artifact = built_artifact(&target)?;
    clear_previous_bundle(&out)?;
    run_wasm_bindgen(wasm_bindgen, &out, &artifact, root)?;
    verify_bundle(&out)?;

    println!("cockpit: bundled into {}", out.display());
    println!(
        "cockpit: serve it with `spacedeck serve --cockpit {}`",
        out.display()
    );
    Ok(())
}

/// Resolves a relative explicit output directory against the working directory.
fn absolute_out(out: Option<PathBuf>) -> Result<Option<PathBuf>> {
    Ok(match out {
        Some(out) if out.is_relative() => Some(
            env::current_dir()
                .map_err(|io| Error::io("current working directory", io))?
                .join(out),
        ),
        out => out,
    })
}

/// The release wasm artifact under `target`, which the build must have produced.
fn built_artifact(target: &Path) -> Result<PathBuf> {
    // Cargo's target directory is configurable, so it is asked for rather than
    // assumed: a `CARGO_TARGET_DIR` pointing elsewhere is common and the
    // hardcoded path would silently bundle a stale artifact.
    let artifact = target
        .join("wasm32-unknown-unknown")
        .join("release")
        .join("spacedeck_cockpit.wasm");
    if !artifact.exists() {
        return Err(Error::unclassifiable(
            TASK,
            format!("{} was not produced by the build", artifact.display()),
        ));
    }
    Ok(artifact)
}

/// Creates `out` and removes the bundle files a previous run left in it.
fn clear_previous_bundle(out: &Path) -> Result<()> {
    fs::create_dir_all(out).map_err(|io| Error::io(out.display().to_string(), io))?;
    // A previous bundle's files would satisfy the output check below even if
    // this wasm-bindgen run wrote nothing, so they go first.
    for name in BUNDLE_OUTPUTS {
        let output = out.join(name);
        match fs::remove_file(&output) {
            Ok(()) => {}
            Err(io) if io.kind() == ErrorKind::NotFound => {}
            Err(io) => return Err(Error::io(output.display().to_string(), io)),
        }
    }
    Ok(())
}

/// Runs `wasm-bindgen` over `artifact`, writing the bundle into `out`.
fn run_wasm_bindgen(wasm_bindgen: &Path, out: &Path, artifact: &Path, root: &Path) -> Result<()> {
    let out_arg = out.display().to_string();
    let artifact_arg = artifact.display().to_string();
    run(
        wasm_bindgen,
        &[
            "--target",
            "web",
            "--no-typescript",
            "--out-dir",
            &out_arg,
            // `index.html` imports `./cockpit.js`; the name is a contract
            // between these two files rather than a default.
            "--out-name",
            "cockpit",
            &artifact_arg,
        ],
        root,
    )
}

/// Fails unless `wasm-bindgen` wrote every bundle file as a non-empty file.
fn verify_bundle(out: &Path) -> Result<()> {
    for name in BUNDLE_OUTPUTS {
        let output = out.join(name);
        let metadata = fs::metadata(&output).map_err(|_| {
            Error::unclassifiable(
                TASK,
                format!("{} was not produced by wasm-bindgen", output.display()),
            )
        })?;
        if !metadata.is_file() || metadata.len() == 0 {
            return Err(Error::unclassifiable(
                TASK,
                format!("{} was not produced as a non-empty file", output.display()),
            ));
        }
    }
    Ok(())
}

/// Cargo's target directory, as cargo itself reports it.
fn target_dir(cargo: &Path, root: &Path) -> Result<PathBuf> {
    let output = Command::new(cargo)
        .args(["metadata", "--locked", "--format-version", "1", "--no-deps"])
        .current_dir(root)
        .output()
        .map_err(|io| {
            Error::unclassifiable(TASK, format!("could not run `{}`: {io}", cargo.display()))
        })?;
    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr);
        let detail = detail.trim();
        return Err(Error::unclassifiable(
            TASK,
            if detail.is_empty() {
                format!("`{} metadata --locked` failed", cargo.display())
            } else {
                format!("`{} metadata --locked` failed: {detail}", cargo.display())
            },
        ));
    }

    let metadata: CargoMetadata = serde_json::from_slice(&output.stdout).map_err(|error| {
        Error::unclassifiable(
            TASK,
            format!("cargo metadata returned malformed JSON: {error}"),
        )
    })?;
    if metadata.target_directory.as_os_str().is_empty() {
        return Err(Error::unclassifiable(
            TASK,
            "cargo metadata returned an empty target directory",
        ));
    }
    if !metadata.target_directory.is_absolute() {
        return Err(Error::unclassifiable(
            TASK,
            format!(
                "cargo metadata returned a non-absolute target directory: {}",
                metadata.target_directory.display()
            ),
        ));
    }
    Ok(metadata.target_directory)
}

fn run(program: &Path, args: &[&str], cwd: &Path) -> Result<()> {
    let status = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .status()
        .map_err(|io| {
            Error::unclassifiable(
                TASK,
                format!(
                    "could not run `{}`: {io}. \
                     `wasm-bindgen` comes from `cargo install wasm-bindgen-cli`, \
                     and the target from `rustup target add wasm32-unknown-unknown`",
                    program.display()
                ),
            )
        })?;
    if !status.success() {
        return Err(Error::unclassifiable(
            TASK,
            format!("`{} {}` failed", program.display(), args.join(" ")),
        ));
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#[path = "cockpit_tests.rs"]
mod tests;
