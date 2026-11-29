//! Regression checks for the release archive layout and cargo-binstall metadata.
//!
//! The package metadata and the release workflow are separate source files. A
//! fixed render of both catches a renamed archive, staging directory, or binary
//! without copying either side's expected string into the test.

#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
mod tests {
    use toml::map::Map;

    const CLI_MANIFEST: &str = include_str!("../../spacedeck_cli/Cargo.toml");
    const GATE_SCRIPT: &str = include_str!("../../../.github/scripts/ci-gates.sh");
    const RELEASE_WORKFLOW: &str = include_str!("../../../.github/workflows/release.yml");
    const RUST_WORKFLOW: &str = include_str!("../../../.github/workflows/rust.yml");
    const ARTIFACT_CHECK: &str =
        include_str!("../../../.github/scripts/check-release-artifacts.py");
    const ARCHIVE_VERIFIER: &str = include_str!("../../../.github/scripts/verify-release.py");
    const NOTICES: &str = include_str!("../../../.github/scripts/package-notices.py");
    const INSTALLER: &str = include_str!("../../../install.sh");

    const RELEASE_TARGETS: [&str; 4] = [
        "x86_64-unknown-linux-musl",
        "aarch64-unknown-linux-musl",
        "x86_64-apple-darwin",
        "aarch64-apple-darwin",
    ];

    const VERSION: &str = "17.23.42";
    const TARGET: &str = "aarch64-unknown-linux-musl";

    #[test]
    fn release_preparation_checks_version_and_renders_revision_links() {
        let preflight = "python3 .github/scripts/check-release-version.py --version \"$version\"";
        let guards: Vec<usize> = RELEASE_WORKFLOW
            .match_indices(preflight)
            .map(|(index, _)| index)
            .collect();
        let [gate_preflight, build_preflight] = guards.as_slice() else {
            panic!("release validation and build must each check the package version");
        };
        let native_or_wasm_gate = RELEASE_WORKFLOW
            .find("run: bash .github/scripts/ci-gates.sh ${{ matrix.suite }}")
            .expect("release validation must run the selected native or wasm checks");
        let cockpit_build = RELEASE_WORKFLOW
            .find("cargo run --locked -p spacedeck_dev -- build-cockpit")
            .expect("release build must generate the cockpit");
        assert!(*gate_preflight < native_or_wasm_gate);
        assert!(*build_preflight < cockpit_build);
        assert!(RELEASE_WORKFLOW.contains("needs: gate"));

        let render = RELEASE_WORKFLOW
            .lines()
            .position(|line| line.contains("python3 .github/scripts/package-docs.py"))
            .expect("packaged documentation must render revision-bound links");
        let archive = RELEASE_WORKFLOW
            .lines()
            .position(|line| {
                let command = line.trim();
                command.starts_with("tar ") && command.ends_with(r#"czf "$archive" "$staging""#)
            })
            .expect("release archives the staging directory");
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
        let binary_name = workflow_binary_copy(RELEASE_WORKFLOW);
        let staging = render_workflow(staging_template, VERSION, TARGET, "");
        let archive = render_workflow(archive_template, VERSION, TARGET, &staging);
        let archive_member = format!("{staging}/{binary_name}");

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
        assert!(RELEASE_WORKFLOW.contains("spacedeck-*.verification.json"));
        let downloaded_verification = RELEASE_WORKFLOW
            .find("python3 -B .github/scripts/check-release-artifacts.py artifacts")
            .expect("downloaded archives must be checked before publication");
        let create_release = RELEASE_WORKFLOW
            .find("gh release create \"$GITHUB_REF_NAME\"")
            .expect("the publish job must create the release");
        assert!(downloaded_verification < create_release);
        assert!(
            !RELEASE_WORKFLOW.contains("--draft"),
            "a version tag publishes its release"
        );
        let publish_crates = RELEASE_WORKFLOW
            .find("cargo publish --locked")
            .expect("the crates job must publish to crates.io");
        assert!(
            create_release < publish_crates,
            "crates follow the release that hosts their binaries"
        );
        assert!(RELEASE_WORKFLOW.contains("environment: crates-io"));
        assert!(
            RELEASE_WORKFLOW.contains("CARGO_REGISTRY_TOKEN: ${{ secrets.CARGO_REGISTRY_TOKEN }}")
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
            4,
            "all checkout steps must avoid persisting credentials"
        );
    }

    #[test]
    fn release_workflow_actions_are_immutable_refs() {
        for (source_name, source) in [
            ("release.yml", RELEASE_WORKFLOW),
            ("rust.yml", RUST_WORKFLOW),
        ] {
            let mut action_count = 0;
            let mut local_action_count = 0;
            for line in source.lines() {
                let Some(action) = line.trim().strip_prefix("- uses: ") else {
                    continue;
                };
                if action.starts_with("./") {
                    let allowed = matches!(
                        action,
                        "./.github/actions/setup-rust" | "./.github/actions/ci-environment"
                    );
                    assert!(allowed, "{source_name}: unexpected local action {action}");
                    local_action_count += 1;
                    continue;
                }
                let (name, reference) = action
                    .split_once('@')
                    .unwrap_or_else(|| panic!("{source_name}: each action must have a ref"));
                let sha = reference.split_whitespace().next().unwrap_or_else(|| {
                    panic!("{source_name}: action {name} ref must not be empty")
                });
                assert!(
                    !name.is_empty(),
                    "{source_name}: action name must not be empty"
                );
                assert_eq!(
                    sha.len(),
                    40,
                    "{source_name}: action {name} ref must be a commit SHA"
                );
                assert!(
                    sha.bytes().all(|byte| byte.is_ascii_hexdigit()),
                    "{source_name}: action {name} ref must contain only hexadecimal digits"
                );
                action_count += 1;
            }
            assert!(
                action_count >= 1,
                "{source_name}: source must use pinned actions"
            );
            assert!(
                local_action_count >= 1,
                "{source_name}: workflow must use local setup"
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
    fn release_native_build_and_archive_verification_match() {
        assert!(
            RELEASE_WORKFLOW
                .contains("cargo build --release --locked -p spacedeck_cli --target \"$TARGET\"")
        );
        assert_eq!(
            RELEASE_WORKFLOW.matches("--target \"$TARGET\"").count(),
            2,
            "build and archive verifier must use the same selected target"
        );
        assert!(RELEASE_WORKFLOW.contains("--target-dir \"$SPACEDECK_CI_ROOT/release/$TARGET\""));
        assert!(
            RELEASE_WORKFLOW.contains("--evidence \"${staging}.verification.json\" --run-native"),
            "every native release runner must execute the archive binary during verification"
        );
        assert!(
            RELEASE_WORKFLOW.contains("$SPACEDECK_CI_ROOT/release/$TARGET")
                && RELEASE_WORKFLOW.contains("$RELEASE_TARGET_DIR/${TARGET}/release/spacedeck"),
            "packaging must consume the matching private native target output"
        );

        assert!(RUST_WORKFLOW.contains(
            "cargo build --release --locked -p spacedeck_cli --target aarch64-unknown-linux-musl"
        ));
    }

    #[test]
    fn every_release_target_is_built_checked_and_installable() {
        for target in RELEASE_TARGETS {
            assert_eq!(
                RELEASE_WORKFLOW
                    .matches(&format!("- target: {target}\n"))
                    .count(),
                1,
                "release.yml must build {target} once"
            );
            let quoted = format!("\"{target}\"");
            assert!(
                ARTIFACT_CHECK.contains(&quoted),
                "publication must require {target}"
            );
            assert!(
                ARCHIVE_VERIFIER.contains(&quoted),
                "the verifier must know {target}"
            );
            assert!(NOTICES.contains(&quoted), "notices must cover {target}");
        }
        assert_eq!(
            RELEASE_WORKFLOW.matches("- target: ").count(),
            RELEASE_TARGETS.len(),
            "release.yml builds a target this test does not know"
        );
        for suffix in ["unknown-linux-musl", "apple-darwin"] {
            assert!(
                INSTALLER.contains(suffix),
                "install.sh must select {suffix} archives"
            );
        }
    }

    fn value_string<'a>(table: &'a Map<String, toml::Value>, key: &str) -> &'a str {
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
        let [value] = matches.as_slice() else {
            panic!("release workflow must define {name}=\"...\" exactly once");
        };
        value
    }

    fn workflow_binary_copy(workflow: &str) -> &str {
        let matches: Vec<&str> = workflow
            .lines()
            .filter_map(|line| {
                let line = line.trim();
                if !line.starts_with("cp \"") || !line.contains("/release/") {
                    return None;
                }
                let (source, destination) = line.rsplit_once(' ')?;
                if destination != "\"$staging/\"" {
                    return None;
                }
                source
                    .rsplit_once("/release/")
                    .and_then(|(_, binary)| binary.strip_suffix('"'))
            })
            .collect();
        let [binary] = matches.as_slice() else {
            panic!("release workflow must copy one target binary into the staging directory");
        };
        binary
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
