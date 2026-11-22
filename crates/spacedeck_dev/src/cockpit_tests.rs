use super::BUNDLE_OUTPUTS;
use crate::error::Error;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{env, fs, process};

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
            .join(format!("spacedeck-cockpit-{}-{id}", process::id()));
        match fs::create_dir(&root) {
            Ok(()) => return root,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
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
    let staging = PathBuf::from(staging);
    fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = Command::new("/usr/bin/install")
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
    fs::remove_file(&staging)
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

    let error = super::build_at(&fixture.root, None, &fixture.cargo, &fixture.wasm_bindgen)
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

        super::build_at(&fixture.root, out, &fixture.cargo, &fixture.wasm_bindgen)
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
        let error = super::build_at(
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
    if let Some(caller_cwd) = env::var_os(CHILD_CWD) {
        let fixture = Fixture::new("__VALID_METADATA__", 0, BuildMode::CreateArtifact, false);
        let caller_out = PathBuf::from(caller_cwd).join(&relative_out);
        let repo_out = fixture.root.join(&relative_out);

        super::build_at(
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
    let output = Command::new(env::current_exe().expect("locate current test binary"))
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

/// An absolute `--out` is used as given, so a build started from a directory
/// that has since been removed still bundles.
#[test]
fn absolute_output_does_not_need_a_working_directory() {
    const MARKER: &str = "absolute-out-child.marker";
    let child_cwd = env::current_dir().expect("read the test's working directory");
    if child_cwd.join(MARKER).is_file() {
        let fixture = Fixture::new("__VALID_METADATA__", 0, BuildMode::CreateArtifact, false);
        let out = fixture.root.join("absolute bundle");
        fs::remove_file(child_cwd.join(MARKER)).expect("remove child marker");
        fs::remove_dir(&child_cwd).expect("remove the child's working directory");
        super::build_at(
            &fixture.root,
            Some(out.clone()),
            &fixture.cargo,
            &fixture.wasm_bindgen,
        )
        .expect("an absolute output needs no working directory");
        assert!(out.join("cockpit.js").is_file(), "bundle missing");
        return;
    }

    let owner = Fixture::new("__VALID_METADATA__", 0, BuildMode::CreateArtifact, false);
    let cwd = owner.root.join("removed cwd");
    fs::create_dir(&cwd).expect("create child cwd");
    fs::write(cwd.join(MARKER), b"").expect("mark the child's working directory");
    let output = Command::new(env::current_exe().expect("locate current test binary"))
        .args([
            "--exact",
            "cockpit::tests::absolute_output_does_not_need_a_working_directory",
            "--nocapture",
        ])
        .current_dir(&cwd)
        .output()
        .expect("run child with removable cwd");
    assert!(
        output.status.success(),
        "child test failed\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !cwd.exists(),
        "the child did not remove its working directory"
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
        let error = super::build_at(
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
