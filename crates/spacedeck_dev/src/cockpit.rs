//! `cargo dev build-cockpit`: the browser bundle, built the same way twice.
//!
//! Two steps that have to agree — a `wasm32-unknown-unknown` release build and
//! a `wasm-bindgen` pass over its output — with a specific target flag and a
//! specific output name that `index.html` imports. Written down as a command so
//! nobody has to remember them, and so CI runs exactly what a person runs.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::error::{Error, Result};
use crate::generated_doc::repo_root;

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
    let root = repo_root();
    build_at(&root, out, Path::new("cargo"), Path::new("wasm-bindgen"))
}

/// Builds the cockpit with explicit command paths.
///
/// Keeping the command paths at this seam lets the production path use the
/// user's tools while subprocess fixtures exercise the same command and file
/// boundaries without changing the process environment.
fn build_at(root: &Path, out: Option<PathBuf>, cargo: &Path, wasm_bindgen: &Path) -> Result<()> {
    let out = match out {
        Some(out) if out.is_relative() => Some(
            std::env::current_dir()
                .map_err(|io| Error::io("current working directory", io))?
                .join(out),
        ),
        out => out,
    };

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

    std::fs::create_dir_all(&out).map_err(|io| Error::io(out.display().to_string(), io))?;
    // A previous bundle's files would satisfy the output check below even if
    // this wasm-bindgen run wrote nothing, so they go first.
    for name in BUNDLE_OUTPUTS {
        let output = out.join(name);
        match std::fs::remove_file(&output) {
            Ok(()) => {}
            Err(io) if io.kind() == std::io::ErrorKind::NotFound => {}
            Err(io) => return Err(Error::io(output.display().to_string(), io)),
        }
    }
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
    )?;

    for name in BUNDLE_OUTPUTS {
        let output = out.join(name);
        let metadata = std::fs::metadata(&output).map_err(|_| {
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

    println!("cockpit: bundled into {}", out.display());
    println!(
        "cockpit: serve it with `spacedeck serve --cockpit {}`",
        out.display()
    );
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
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

    #[derive(Clone, Copy)]
    enum BuildMode {
        RefuseLocked,
        CreateArtifact,
        SucceedWithoutArtifact,
    }

    #[derive(Clone, Copy)]
    enum WasmOutputMode {
        Both,
        MissingJavaScript,
        EmptyJavaScript,
        MissingWasm,
        EmptyWasm,
    }

    impl WasmOutputMode {
        fn as_str(self) -> &'static str {
            match self {
                Self::MissingJavaScript => "missing-js",
                Self::EmptyJavaScript => "empty-js",
                Self::MissingWasm => "missing-wasm",
                Self::EmptyWasm => "empty-wasm",
                Self::Both => "both",
            }
        }
    }

    fn wasm_bindgen_script(log: &Path, marker: &Path, mode: WasmOutputMode) -> String {
        format!(
            "#!/bin/sh\nset -eu\nlog={}\nmarker={}\nprintf '%s\\n' \"$*\" >> \"$log\"\nout=\nartifact=\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    --out-dir) out=\"$2\"; shift 2 ;;\n    --target|--out-name) shift 2 ;;\n    --no-typescript) shift ;;\n    *) artifact=\"$1\"; shift ;;\n  esac\ndone\nmkdir -p \"$out\"\ncase {} in\n  missing-js) ;;\n  empty-js) : > \"$out/cockpit.js\" ;;\n  *) printf '%s' \"$artifact\" > \"$out/cockpit.js\" ;;\nesac\ncase {} in\n  missing-wasm) ;;\n  empty-wasm) : > \"$out/cockpit_bg.wasm\" ;;\n  *) printf '%s' wasm > \"$out/cockpit_bg.wasm\" ;;\nesac\nprintf '%s' invoked > {}\n",
            sh_quote(log.to_string_lossy()),
            sh_quote(marker.to_string_lossy()),
            mode.as_str(),
            mode.as_str(),
            sh_quote(marker.to_string_lossy()),
        )
    }

    struct Fixture {
        root: PathBuf,
        cargo: PathBuf,
        wasm_bindgen: PathBuf,
        target: PathBuf,
        fallback_artifact: PathBuf,
        wasm_invoked: PathBuf,
        source: PathBuf,
        lock: PathBuf,
        log: PathBuf,
    }

    impl Fixture {
        fn new(metadata: &str, metadata_status: u8, build_mode: BuildMode, stale: bool) -> Self {
            Self::new_with_wasm_output(
                metadata,
                metadata_status,
                build_mode,
                stale,
                WasmOutputMode::Both,
            )
        }

        fn new_with_wasm_output(
            metadata: &str,
            metadata_status: u8,
            build_mode: BuildMode,
            stale: bool,
            wasm_output_mode: WasmOutputMode,
        ) -> Self {
            let root = new_fixture_root();
            let target = root.join("target path \\ with spaces");
            let artifact = target
                .join("wasm32-unknown-unknown")
                .join("release")
                .join("spacedeck_cockpit.wasm");
            let fallback_artifact = root
                .join("target")
                .join("wasm32-unknown-unknown")
                .join("release")
                .join("spacedeck_cockpit.wasm");
            let cargo = root.join("fake-cargo");
            let wasm_bindgen = root.join("fake-wasm-bindgen");
            let wasm_invoked = root.join("wasm-bindgen.invoked");
            let source = root.join("source.txt");
            let lock = root.join("Cargo.lock");
            let log = root.join("commands.log");

            fs::write(&source, "source before\n").expect("write source fixture");
            fs::write(&lock, "lock before\n").expect("write lock fixture");
            if stale {
                fs::create_dir_all(
                    fallback_artifact
                        .parent()
                        .expect("fallback artifact has a parent"),
                )
                .expect("create fallback artifact directory");
                fs::write(&fallback_artifact, "stale artifact\n").expect("write stale artifact");
            }

            let build_body = match build_mode {
                BuildMode::RefuseLocked => format!(
                    "if [ \"$locked\" = no ]; then\n  printf '%s' changed > {}\n  mkdir -p {}\n  printf '%s' fallback > {}\n  exit 0\nfi\nexit 42",
                    sh_quote(lock.to_string_lossy()),
                    sh_quote(
                        fallback_artifact
                            .parent()
                            .expect("fallback artifact has a parent")
                            .to_string_lossy(),
                    ),
                    sh_quote(fallback_artifact.to_string_lossy()),
                ),
                BuildMode::CreateArtifact => format!(
                    "if [ \"$locked\" = no ]; then exit 91; fi\nmkdir -p {}\nprintf '%s' built > {}\nexit 0",
                    sh_quote(
                        artifact
                            .parent()
                            .expect("artifact has a parent")
                            .to_string_lossy()
                    ),
                    sh_quote(artifact.to_string_lossy()),
                ),
                BuildMode::SucceedWithoutArtifact => {
                    "if [ \"$locked\" = no ]; then exit 91; fi\nexit 0".to_owned()
                }
            };
            let metadata = if metadata == "__VALID_METADATA__" {
                format!(
                    "{{\"target_directory\":{}}}",
                    serde_json::to_string(&target.to_string_lossy().to_string())
                        .expect("serialize target directory")
                )
            } else {
                metadata.to_owned()
            };
            let cargo_script = format!(
                "#!/bin/sh\nset -eu\nlog={}\nmetadata={}\nprintf '%s\\n' \"$*\" >> \"$log\"\nif [ \"$1\" = metadata ]; then\n  printf '%s' \"$metadata\"\n  exit {}\nfi\nif [ \"$1\" = build ]; then\n  case \" $* \" in\n    *\" --locked \"*) locked=yes ;;\n    *) locked=no ;;\n  esac\n  {}\nfi\nexit 92\n",
                sh_quote(log.to_string_lossy()),
                sh_quote(metadata),
                metadata_status,
                build_body,
            );
            write_executable(&cargo, &cargo_script);

            let wasm_script = wasm_bindgen_script(&log, &wasm_invoked, wasm_output_mode);
            write_executable(&wasm_bindgen, &wasm_script);

            Self {
                root,
                cargo,
                wasm_bindgen,
                target,
                fallback_artifact,
                wasm_invoked,
                source,
                lock,
                log,
            }
        }

        fn commands(&self) -> String {
            fs::read_to_string(&self.log).expect("read command log")
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn new_fixture_root() -> PathBuf {
        loop {
            let id = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
            let root = spacedeck_test_support::scratch_root()
                .join(format!("spacedeck-cockpit-{}-{id}", std::process::id()));
            match fs::create_dir(&root) {
                Ok(()) => return root,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create cockpit fixture root {}: {error}", root.display()),
            }
        }
    }

    /// Installed by a child process so this process never holds a writable
    /// descriptor on the executable: another thread's `fork` could inherit it,
    /// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
    /// the real tool instead.
    fn write_executable(path: &Path, text: &str) {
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

    fn sh_quote(value: impl AsRef<str>) -> String {
        format!("'{}'", value.as_ref().replace('\'', "'\\''"))
    }

    #[test]
    fn locked_child_refusal_does_not_touch_inputs_or_invoke_wasm_bindgen() {
        let fixture = Fixture::new("__VALID_METADATA__", 0, BuildMode::RefuseLocked, false);
        let source_before = fs::read(&fixture.source).expect("read source before build");
        let lock_before = fs::read(&fixture.lock).expect("read lock before build");

        let error = build_at(&fixture.root, None, &fixture.cargo, &fixture.wasm_bindgen)
            .expect_err("locked child refusal must fail the bundle");

        assert!(matches!(error, Error::Unclassifiable { .. }));
        assert_eq!(
            fs::read(&fixture.source).expect("read source after build"),
            source_before
        );
        assert_eq!(
            fs::read(&fixture.lock).expect("read lock after build"),
            lock_before
        );
        assert!(!fixture.wasm_invoked.exists());
        assert!(!fixture.fallback_artifact.exists());
        let commands = fixture.commands();
        assert!(commands.contains("metadata --locked"), "{commands}");
        assert!(commands.contains("build --locked"), "{commands}");
    }

    #[test]
    fn decoded_target_directory_controls_explicit_and_default_outputs() {
        for explicit in [true, false] {
            let fixture = Fixture::new("__VALID_METADATA__", 0, BuildMode::CreateArtifact, false);
            let out = explicit.then(|| fixture.root.join("bundle path \\ with spaces"));
            let expected_out = out
                .clone()
                .unwrap_or_else(|| fixture.target.join("cockpit"));

            build_at(&fixture.root, out, &fixture.cargo, &fixture.wasm_bindgen)
                .expect("valid metadata and locked build should bundle");

            for name in ["cockpit.js", "cockpit_bg.wasm"] {
                let output = expected_out.join(name);
                assert!(output.is_file(), "{} is missing", output.display());
                assert!(
                    fs::metadata(&output)
                        .expect("read bundle output metadata")
                        .len()
                        > 0,
                    "{} is empty",
                    output.display()
                );
            }
            let bundled_artifact =
                fs::read_to_string(expected_out.join("cockpit.js")).expect("read bundle");
            let expected_artifact = fixture
                .target
                .join("wasm32-unknown-unknown")
                .join("release")
                .join("spacedeck_cockpit.wasm");
            assert_eq!(bundled_artifact, expected_artifact.to_string_lossy());
            assert!(fixture.wasm_invoked.exists());
            let commands = fixture.commands();
            assert!(commands.contains("metadata --locked"), "{commands}");
            assert!(commands.contains("build --locked"), "{commands}");
        }
    }

    #[test]
    fn missing_or_empty_wasm_bindgen_outputs_fail_the_bundle() {
        for (mode, output_name) in [
            (WasmOutputMode::MissingJavaScript, "cockpit.js"),
            (WasmOutputMode::EmptyJavaScript, "cockpit.js"),
            (WasmOutputMode::MissingWasm, "cockpit_bg.wasm"),
            (WasmOutputMode::EmptyWasm, "cockpit_bg.wasm"),
        ] {
            let fixture = Fixture::new_with_wasm_output(
                "__VALID_METADATA__",
                0,
                BuildMode::CreateArtifact,
                false,
                mode,
            );
            let out = fixture.root.join("requested bundle");
            fs::create_dir_all(&out).expect("create stale bundle directory");
            for name in BUNDLE_OUTPUTS {
                fs::write(out.join(name), "stale").expect("plant a stale bundle output");
            }
            let error = build_at(
                &fixture.root,
                Some(out.clone()),
                &fixture.cargo,
                &fixture.wasm_bindgen,
            )
            .expect_err("incomplete wasm-bindgen output must fail the bundle");
            // The stale copies planted below were removed before wasm-bindgen
            // ran, so they cannot stand in for the missing output.

            assert!(
                matches!(&error, Error::Unclassifiable { .. }),
                "{output_name}: {error}"
            );
            assert!(
                error.to_string().contains(output_name),
                "{output_name}: {error}"
            );
            assert!(fixture.wasm_invoked.exists());
        }
    }

    #[test]
    fn relative_explicit_output_is_resolved_from_the_callers_working_directory() {
        const CHILD_CWD: &str = "SPACDECK_COCKPIT_RELATIVE_OUT_TEST_CWD";
        let relative_out = PathBuf::from("bundle output with spaces");
        if let Some(caller_cwd) = std::env::var_os(CHILD_CWD) {
            let fixture = Fixture::new("__VALID_METADATA__", 0, BuildMode::CreateArtifact, false);
            let caller_out = PathBuf::from(caller_cwd).join(&relative_out);
            let repo_out = fixture.root.join(&relative_out);

            build_at(
                &fixture.root,
                Some(relative_out),
                &fixture.cargo,
                &fixture.wasm_bindgen,
            )
            .expect("valid metadata and locked build should bundle");

            assert!(caller_out.join("cockpit.js").exists());
            assert!(
                !repo_out.exists(),
                "relative output was also created under repository root"
            );
            return;
        }

        let owner = Fixture::new(
            "__VALID_METADATA__",
            0,
            BuildMode::SucceedWithoutArtifact,
            false,
        );
        let caller_cwd = owner.root.join("outside caller cwd");
        fs::create_dir(&caller_cwd).expect("create private caller working directory");
        let caller_out = caller_cwd.join(&relative_out).join("cockpit.js");
        let output = Command::new(std::env::current_exe().expect("locate current test binary"))
            .args([
                "--exact",
                "cockpit::tests::relative_explicit_output_is_resolved_from_the_callers_working_directory",
                "--nocapture",
            ])
            .env(CHILD_CWD, &caller_cwd)
            .current_dir(&caller_cwd)
            .output()
            .expect("run child test from private caller working directory");

        assert!(
            output.status.success(),
            "child test failed\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            caller_out.is_file(),
            "child output is missing from caller cwd"
        );
    }

    #[test]
    fn failed_or_malformed_metadata_cannot_bundle_a_stale_default_artifact() {
        for (name, metadata, status) in [
            ("failed", "{}", 23),
            ("malformed", "not-json", 0),
            ("relative", r#"{"target_directory":"target"}"#, 0),
            ("empty", r#"{"target_directory":""}"#, 0),
            ("missing", r#"{"packages":[]}"#, 0),
        ] {
            let fixture = Fixture::new(metadata, status, BuildMode::SucceedWithoutArtifact, true);
            let out = fixture.root.join("requested bundle");
            let error = build_at(
                &fixture.root,
                Some(out.clone()),
                &fixture.cargo,
                &fixture.wasm_bindgen,
            )
            .expect_err("metadata failure must refuse before the build");

            assert!(
                matches!(error, Error::Unclassifiable { .. }),
                "{name}: {error}"
            );
            assert!(!out.exists(), "{name}: output directory was created");
            assert!(!fixture.wasm_invoked.exists(), "{name}: wasm-bindgen ran");
            assert!(
                fixture.fallback_artifact.exists(),
                "{name}: stale fixture changed"
            );
            let commands = fixture.commands();
            assert!(
                commands.starts_with("metadata --locked"),
                "{name}: {commands}"
            );
            assert!(!commands.lines().any(|line| line.starts_with("build ")));
        }
    }
}
