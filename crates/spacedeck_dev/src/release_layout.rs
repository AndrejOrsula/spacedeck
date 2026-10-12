//! Regression checks for the release archive layout and cargo-binstall metadata.
//!
//! The package metadata and the release workflow are separate source files. A
//! fixed render of both catches a renamed archive, staging directory, or binary
//! without copying either side's expected string into the test.

#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
mod tests {
    const CLI_MANIFEST: &str = include_str!("../../spacedeck_cli/Cargo.toml");
    const GATE_SCRIPT: &str = include_str!("../../../.github/scripts/ci-gates.sh");
    const RELEASE_WORKFLOW: &str = include_str!("../../../.github/workflows/release.yml");
    const RUST_WORKFLOW: &str = include_str!("../../../.github/workflows/rust.yml");

    const VERSION: &str = "17.23.42";
    const TARGET: &str = "aarch64-unknown-linux-musl";

    #[test]
    fn release_preparation_checks_version_and_renders_revision_links() {
        let guard = RELEASE_WORKFLOW
            .find("python3 .github/scripts/check-release-version.py")
            .expect("release version must be checked before the shared gate");
        let gate = RELEASE_WORKFLOW
            .find("bash .github/scripts/ci-gates.sh all")
            .expect("release uses the shared gate");
        assert!(
            guard < gate,
            "a mismatched release must refuse before building"
        );
        assert!(RELEASE_WORKFLOW.contains("needs: gate"));

        let render = RELEASE_WORKFLOW
            .find("python3 .github/scripts/package-docs.py")
            .expect("packaged documentation must render revision-bound links");
        let archive = RELEASE_WORKFLOW
            .find("tar czf")
            .expect("release creates an archive");
        assert!(render < archive);
        assert!(RELEASE_WORKFLOW.contains("git rev-parse HEAD"));
        assert!(RELEASE_WORKFLOW.contains("--revision \"$revision\""));
        assert!(RELEASE_WORKFLOW.contains("--destination \"$staging\""));
        assert!(
            !RELEASE_WORKFLOW.contains("cp README.md CHANGELOG.md"),
            "raw source documentation must not overwrite rendered copies"
        );
    }

    #[test]
    fn shared_native_gate_runs_release_fixtures_and_exposes_skip_diagnostics() {
        assert!(GATE_SCRIPT.contains("python3 -B -m unittest discover -s .github/scripts/tests"));
        assert!(
            GATE_SCRIPT.contains("cargo test --workspace --all-features --locked -- --show-output")
        );
    }

    #[test]
    fn binstall_templates_match_the_workflow_archive_layout() {
        let manifest: toml::Value = toml::from_str(CLI_MANIFEST).expect("valid CLI manifest");
        let package = manifest
            .get("package")
            .and_then(toml::Value::as_table)
            .expect("CLI manifest has a package table");
        let metadata = package
            .get("metadata")
            .and_then(toml::Value::as_table)
            .expect("CLI manifest has package metadata");
        let binstall = metadata
            .get("binstall")
            .and_then(toml::Value::as_table)
            .expect("CLI manifest has binstall metadata");
        let pkg_url = value_string(binstall, "pkg-url");
        let bin_dir = value_string(binstall, "bin-dir");
        let pkg_fmt = value_string(binstall, "pkg-fmt");

        let staging_template = shell_assignment(RELEASE_WORKFLOW, "staging");
        let archive_template = shell_assignment(RELEASE_WORKFLOW, "archive");
        let (binary_name, destination_template) = workflow_binary_copy(RELEASE_WORKFLOW);
        let staging = render_workflow(staging_template, VERSION, TARGET, "");
        let archive = render_workflow(archive_template, VERSION, TARGET, &staging);
        let destination = render_workflow(destination_template, VERSION, TARGET, &staging);
        let archive_member = if destination.ends_with('/') {
            format!("{destination}{binary_name}")
        } else {
            destination
        };

        let manifest_binary = manifest
            .get("bin")
            .and_then(toml::Value::as_array)
            .and_then(|bins| {
                bins.iter().find_map(|bin| {
                    let table = bin.as_table()?;
                    let name = table.get("name")?.as_str()?;
                    (name == binary_name).then_some(name)
                })
            })
            .expect("workflow binary is declared by the CLI manifest");

        let rendered_url = render_binstall(pkg_url, VERSION, TARGET, manifest_binary);
        let archive_from_url = rendered_url
            .rsplit('/')
            .next()
            .expect("binstall URL has an archive filename");
        assert_eq!(
            archive_from_url, archive,
            "pkg-url and release archive differ"
        );

        let rendered_bin_dir = render_binstall(bin_dir, VERSION, TARGET, manifest_binary);
        assert_eq!(
            rendered_bin_dir, archive_member,
            "bin-dir misses the packaged binary"
        );

        assert_eq!(pkg_fmt, format_for_archive(&archive));
    }

    #[test]
    fn release_archive_carries_the_root_data_license() {
        assert!(
            RELEASE_WORKFLOW.contains("p[\"name\"] == \"webpki-root-certs\""),
            "release workflow must locate the locked root-data package"
        );
        assert!(
            RELEASE_WORKFLOW
                .contains("cp \"$webpki_license\" \"$staging/LICENSE-CDLA-Permissive-2.0\""),
            "release workflow must copy the root-data license into the archive"
        );
        assert_eq!(
            RELEASE_WORKFLOW
                .matches("\"$staging/LICENSE-CDLA-Permissive-2.0\"")
                .count(),
            2,
            "root-data license must be copied and verified in the archive"
        );
    }

    #[test]
    fn release_workflow_checksums_and_scopes_publication() {
        assert!(
            RELEASE_WORKFLOW.contains("sha256sum \"$archive\" > \"${archive}.sha256\""),
            "each build must emit a checksum beside its archive"
        );
        let verification = RELEASE_WORKFLOW
            .find("python3 -B .github/scripts/verify-release.py")
            .expect("each build must inspect its exact archive before upload");
        let upload = RELEASE_WORKFLOW
            .find("uses: actions/upload-artifact@")
            .expect("verified archives are retained as workflow artifacts");
        assert!(verification < upload);
        assert!(RELEASE_WORKFLOW.contains("--checksum \"${archive}.sha256\""));
        assert!(RELEASE_WORKFLOW.contains("--target \"$TARGET\""));
        assert!(RELEASE_WORKFLOW.contains("--revision \"$revision\""));
        assert!(RELEASE_WORKFLOW.contains("test \"$revision\" = \"$GITHUB_SHA\""));
        assert!(RELEASE_WORKFLOW.contains("native=(--run-native)"));
        assert!(RELEASE_WORKFLOW.contains("spacedeck-*.verification.json"));
        assert!(
            RELEASE_WORKFLOW.contains("verify downloaded archives before release creation"),
            "the publish job must verify downloaded artifacts too"
        );
        assert!(
            RELEASE_WORKFLOW.contains(
                "if: github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')"
            ),
            "only a version-tag push may reach publication"
        );
        assert!(
            RELEASE_WORKFLOW.contains("permissions:\n  contents: read"),
            "the workflow default must be read-only"
        );
        assert!(
            RELEASE_WORKFLOW.contains("permissions:\n      contents: write"),
            "write permission must be scoped to the publish job"
        );
        assert_eq!(
            RELEASE_WORKFLOW
                .matches("persist-credentials: false")
                .count(),
            3,
            "all checkout steps must avoid persisting credentials"
        );
    }

    #[test]
    fn release_workflow_actions_are_immutable_refs() {
        for (workflow_name, workflow) in [
            ("release.yml", RELEASE_WORKFLOW),
            ("rust.yml", RUST_WORKFLOW),
        ] {
            let mut action_count = 0;
            let mut local_isolation_action_count = 0;
            for line in workflow.lines() {
                let Some(action) = line.trim().strip_prefix("- uses: ") else {
                    continue;
                };
                if action.starts_with("./") {
                    assert_eq!(
                        action, "./.github/actions/ci-environment",
                        "{workflow_name}: only the repository-owned isolation action may be local"
                    );
                    local_isolation_action_count += 1;
                    continue;
                }
                let (name, reference) = action
                    .split_once('@')
                    .unwrap_or_else(|| panic!("{workflow_name}: each action must have a ref"));
                let sha = reference.split_whitespace().next().unwrap_or_else(|| {
                    panic!("{workflow_name}: action {name} ref must not be empty")
                });
                assert!(
                    !name.is_empty(),
                    "{workflow_name}: action name must not be empty"
                );
                assert_eq!(
                    sha.len(),
                    40,
                    "{workflow_name}: action {name} ref must be a commit SHA"
                );
                assert!(
                    sha.bytes().all(|byte| byte.is_ascii_hexdigit()),
                    "{workflow_name}: action {name} ref must contain only hexadecimal digits"
                );
                action_count += 1;
            }
            assert!(
                action_count >= 1,
                "{workflow_name}: workflow must use at least one remotely pinned action"
            );
            assert!(
                local_isolation_action_count >= 1,
                "{workflow_name}: workflow must use the private path bootstrap"
            );
        }
    }

    #[test]
    fn workflow_checkouts_do_not_persist_credentials() {
        for (workflow_name, workflow) in [
            ("release.yml", RELEASE_WORKFLOW),
            ("rust.yml", RUST_WORKFLOW),
        ] {
            assert_eq!(
                workflow.matches("actions/checkout@").count(),
                workflow.matches("persist-credentials: false").count(),
                "{workflow_name}: every checkout must disable credential persistence"
            );
        }
    }

    #[test]
    fn tool_installs_use_job_local_roots() {
        for (source_name, source) in [
            ("ci-gates.sh", GATE_SCRIPT),
            ("release.yml", RELEASE_WORKFLOW),
            ("rust.yml", RUST_WORKFLOW),
        ] {
            for line in source.lines().filter(|line| line.contains("cargo install")) {
                assert!(
                    line.contains("--root"),
                    "{source_name}: tool install must use a local --root: {line}"
                );
            }
        }
    }

    #[test]
    fn cross_build_overrides_runner_only_host_settings() {
        assert!(
            RELEASE_WORKFLOW.contains("--config 'build.rustc-wrapper=\"\"'"),
            "cross builds must not require a host-only rustc wrapper"
        );
        assert!(
            RELEASE_WORKFLOW.contains("--config 'target.x86_64-unknown-linux-gnu.linker=\"cc\"'"),
            "cross host build scripts must use the image compiler"
        );
        assert!(
            RELEASE_WORKFLOW.contains("--config 'target.x86_64-unknown-linux-gnu.rustflags=[]'"),
            "cross host build scripts must not inherit host-only flags"
        );
        let release_build_target_dir =
            "--target-dir \"$SPACEDECK_CI_ROOT/cross/${{ matrix.target }}\"";
        assert_eq!(
            RELEASE_WORKFLOW.matches(release_build_target_dir).count(),
            1,
            "release cross output must live under its private job root"
        );
        assert_eq!(
            RELEASE_WORKFLOW
                .matches("CROSS_TARGET_DIR=\"$SPACEDECK_CI_ROOT/cross/$TARGET\"")
                .count(),
            1,
            "release packaging must resolve the matching private cross output"
        );
        assert!(
            !job_header(RELEASE_WORKFLOW, "build").contains("CROSS_TARGET_DIR:"),
            "release target directory must be step-scoped"
        );
        assert!(
            RELEASE_WORKFLOW.contains("test -x \"$CROSS_TARGET_DIR/${TARGET}/release/spacedeck\"")
                && RELEASE_WORKFLOW
                    .contains("cp \"$CROSS_TARGET_DIR/${TARGET}/release/spacedeck\""),
            "release cross build and packaging must use the isolated target directory"
        );
        let termux_target_dir =
            "--target-dir \"$SPACEDECK_CI_ROOT/cross/aarch64-unknown-linux-musl\"";
        assert_eq!(
            RUST_WORKFLOW.matches(termux_target_dir).count(),
            1,
            "Termux cross output must live under its private job root"
        );
        assert!(
            !job_header(RUST_WORKFLOW, "termux").contains("CROSS_TARGET_DIR:"),
            "Termux target directory must be step-scoped"
        );
    }

    fn value_string<'a>(table: &'a toml::map::Map<String, toml::Value>, key: &str) -> &'a str {
        table
            .get(key)
            .and_then(toml::Value::as_str)
            .unwrap_or_else(|| panic!("package.metadata.binstall.{key} must be a string"))
    }

    fn shell_assignment<'a>(workflow: &'a str, name: &str) -> &'a str {
        let prefix = format!("{name}=\"");
        let matches: Vec<&str> = workflow
            .lines()
            .filter_map(|line| {
                let line = line.trim();
                let value = line.strip_prefix(&prefix)?.strip_suffix('"')?;
                Some(value)
            })
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "release workflow must define {name}=\"...\" exactly once"
        );
        matches[0]
    }

    fn job_header<'a>(workflow: &'a str, job: &str) -> &'a str {
        let marker = format!("\n  {job}:\n");
        let (_, job_body) = workflow
            .split_once(&marker)
            .unwrap_or_else(|| panic!("workflow must define the {job} job"));
        job_body.split_once("\n    steps:\n").map_or_else(
            || panic!("{job} job must define steps"),
            |(header, _)| header,
        )
    }

    fn workflow_binary_copy(workflow: &str) -> (&str, &str) {
        let prefix = "cp \"$CROSS_TARGET_DIR/${TARGET}/release/";
        let suffix = r#"" ""#;
        let matches: Vec<(&str, &str)> = workflow
            .lines()
            .filter_map(|line| {
                let line = line.trim();
                let rest = line.strip_prefix(prefix)?;
                let (binary, destination) = rest
                    .strip_suffix('"')
                    .and_then(|rest| rest.split_once(suffix))?;
                Some((binary, destination))
            })
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "release workflow must copy one target binary into the staging directory"
        );
        matches[0]
    }

    fn render_workflow(template: &str, version: &str, target: &str, staging: &str) -> String {
        template
            .replace(concat!("$", "{version}"), version)
            .replace(concat!("$", "{TARGET}"), target)
            .replace(concat!("$", "{staging}"), staging)
            .replace(concat!("$", "staging"), staging)
    }

    fn render_binstall(template: &str, version: &str, target: &str, binary: &str) -> String {
        template
            .replace("{ repo }", "https://example.invalid/example/spacedeck")
            .replace("{ version }", version)
            .replace("{ target }", target)
            .replace("{ bin }", binary)
            .replace("{ binary-ext }", "")
    }

    fn format_for_archive(archive: &str) -> &str {
        [
            (".tar.gz", "tgz"),
            (".tar.xz", "txz"),
            (".tar.bz2", "tbz2"),
            (".zip", "zip"),
        ]
        .into_iter()
        .find_map(|(suffix, format)| archive.ends_with(suffix).then_some(format))
        .unwrap_or_else(|| panic!("unsupported release archive format: {archive}"))
    }
}
