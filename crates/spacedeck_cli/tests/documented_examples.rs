//! Every `$ spacedeck …` console line, and every inline `` `spacedeck …` ``
//! span, in the pages listed in [`PAGES`] is parsed by the real CLI.
//!
//! Inline spans count too because prose examples can sit outside console
//! blocks. Every page must yield at least one example, so a page that stops
//! matching fails rather than passing empty.
//!
//! The examples are what a reader types first, and a flag that was renamed
//! leaves them looking right and failing — the shape `docs/reference/cli.md` is
//! generated to prevent for the reference pages, applied to the prose ones that
//! cannot be generated because their value is the commentary around them.
//!
//! Parsing only. Nothing here contacts a host, no manifest has to exist, and a
//! placeholder like `<id>` is a perfectly good value as far as `clap` is
//! concerned. What this catches is a flag that no longer exists, a required
//! argument that was added, and a subcommand that was renamed.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

/// The pages whose examples are promises to a reader.
const PAGES: [&str; 2] = ["docs/automation.md", "README.md"];

fn repo_root() -> std::path::PathBuf {
    // `CARGO_MANIFEST_DIR` is `<root>/crates/spacedeck_cli`.
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the crate lives two levels below the repository root")
        .to_path_buf()
}

/// Splits a command line the way a shell would, for the quoting the docs use.
fn split(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut started = false;

    for ch in line.chars() {
        if let Some(open) = quote {
            if ch == open {
                quote = None;
            } else {
                current.push(ch);
            }
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            started = true;
        } else if ch.is_whitespace() {
            if started || !current.is_empty() {
                out.push(std::mem::take(&mut current));
                started = false;
            }
        } else {
            current.push(ch);
        }
    }
    if started || !current.is_empty() {
        out.push(current);
    }
    out
}

/// Refuses a documented `run` the binary would refuse or misread.
///
/// The line goes through [`spacedeck_cli::parse_from`], which lifts `run`'s
/// flags written between the set and the command, so an
/// example is judged by the rule the binary applies rather than a copy of it.
/// Two things fail: a line `run` refuses (a dash command without `--`), and a
/// `--plan`, `--json` or `--stream` after the command word, which is sent to
/// the hosts — an example that looks like a plan and runs is the worst kind.
fn validate_intent(cli: &spacedeck_cli::Cli) -> Result<(), String> {
    let Some(payload) = spacedeck_cli::run_payload(cli) else {
        return Ok(());
    };
    let payload = payload?;
    if let Some(word) = payload
        .iter()
        .skip(1)
        .find(|word| matches!(word.as_str(), "--plan" | "--json" | "--stream"))
    {
        return Err(format!(
            "{word} after the command word is sent to the hosts; put it before the command"
        ));
    }
    Ok(())
}

/// Every `$ spacedeck …` line in the documentation, with trailing comments cut.
fn documented_lines() -> Vec<(String, String)> {
    let root = repo_root();
    let mut out = Vec::new();
    for page in PAGES {
        let text =
            std::fs::read_to_string(root.join(page)).unwrap_or_else(|e| panic!("{page}: {e}"));
        for raw in text.lines() {
            let line = raw.trim();
            let Some(rest) = line.strip_prefix("$ spacedeck") else {
                continue;
            };
            // A trailing `# …` is prose, and `| …` or `> …` is the reader's
            // own shell rather than an argument; `--` guards a payload whose
            // arguments may contain any of them. Redirection is cut for the
            // same reason a pipe is: `completions fish > somewhere` is the
            // honest way to document a command whose whole purpose is to be
            // captured, and the part after the `>` is not spacedeck's to parse.
            let trim_shell = |text: &str| {
                text.split('#')
                    .next()
                    .unwrap_or(text)
                    .split('|')
                    .next()
                    .unwrap_or(text)
                    .split('>')
                    .next()
                    .unwrap_or(text)
                    .to_owned()
            };
            let command = match rest.split_once(" -- ") {
                Some((before, after)) => format!("{} -- {}", trim_shell(before), trim_shell(after)),
                None => trim_shell(rest),
            };
            let command = command.trim().to_owned();
            if command.is_empty() {
                continue;
            }
            out.push((page.to_owned(), command));
        }
        // Inline spans, whole: a span is a complete command or it is prose
        // (`spacedeck <verb> --help`), and the placeholder check skips prose.
        // Per line and outside fences, so a ``` fence cannot shift which
        // segments are inside backticks.
        let mut fenced = false;
        for line in text.lines() {
            if line.trim_start().starts_with("```") {
                fenced = !fenced;
                continue;
            }
            if fenced {
                continue;
            }
            let segments: Vec<&str> = line.split('`').collect();
            // With an odd number of backticks the last span runs onto the next
            // line and is not whole; `take` drops it.
            let whole = segments.len() - usize::from(segments.len().is_multiple_of(2));
            for span in segments[..whole].iter().skip(1).step_by(2) {
                let Some(rest) = span.strip_prefix("spacedeck ") else {
                    continue;
                };
                if rest.contains("<verb>") || rest.contains('…') {
                    continue;
                }
                out.push((page.to_owned(), rest.trim().to_owned()));
            }
        }
    }
    for page in PAGES {
        assert!(
            out.iter().any(|(p, _)| p == page),
            "{page} yielded no example, so it would be checked vacuously"
        );
    }
    out
}

#[test]
fn every_documented_command_line_parses() {
    let lines = documented_lines();
    assert!(
        lines
            .iter()
            .any(|(page, command)| page.ends_with("automation.md")
                && command == "submit ppo-sweep.toml --plan"),
        "the inline-span extractor missed the automation guide's submit example"
    );
    assert!(
        lines.len() >= 10,
        "the extractor found {} lines, which means it stopped matching the docs \
         rather than that the docs stopped having examples",
        lines.len()
    );

    let mut broken = Vec::new();
    for (page, command) in &lines {
        let mut argv = vec!["spacedeck".to_owned()];
        argv.extend(split(command));
        match spacedeck_cli::parse_from(&argv) {
            Ok(cli) => {
                if let Err(error) = validate_intent(&cli) {
                    broken.push(format!("{page}: `spacedeck {command}` — {error}"));
                }
            }
            // `DisplayHelp` and friends are clap answering, not refusing.
            Err(error)
                if matches!(
                    error.kind(),
                    clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
                ) => {}
            Err(error) => broken.push(format!(
                "{page}: `spacedeck {command}` — {}",
                first_line(&error)
            )),
        }
    }

    assert!(
        broken.is_empty(),
        "documented commands the CLI rejects:\n{}",
        broken.join("\n")
    );
}

#[test]
fn documented_examples_are_judged_by_the_lifting_parser() {
    let parse = |words: &[&str]| {
        spacedeck_cli::parse_from(std::iter::once("spacedeck").chain(words.iter().copied()))
            .expect("parses")
    };
    // `--script` after the set belongs to spacedeck, not the remote command.
    let lifted = parse(&["run", "@host", "--script", "-"]);
    assert_eq!(spacedeck_cli::run_payload(&lifted), Some(Ok(Vec::new())));
    assert!(validate_intent(&lifted).is_ok());

    assert!(validate_intent(&parse(&["run", "--script", "-", "--on", "@host"])).is_ok());
    assert!(validate_intent(&parse(&["run", "@host", "echo", "--script"])).is_ok());
    assert!(validate_intent(&parse(&["run", "@host", "--", "--script", "-"])).is_ok());

    // A dash command without `--` is refused, with or without `--on`.
    assert!(validate_intent(&parse(&["run", "@host", "--dif", "x"])).is_err());
    assert!(validate_intent(&parse(&["run", "--on", "@host", "--dif", "x"])).is_err());
    // A plan flag after the command word would run for real.
    assert!(validate_intent(&parse(&["run", "@host", "uptime", "--plan"])).is_err());
}

fn first_line(error: &clap::Error) -> String {
    error
        .to_string()
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// The prose examples above are intentionally parse-only. This second check
/// executes one bounded disposition for every schema leaf against a local
/// target fixture. Keeping it here makes the two promises visibly separate:
/// prose parsing can use placeholders, while runtime examples must use real
/// ids and private paths.
#[cfg(all(unix, target_os = "linux"))]
#[allow(
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::unwrap_used
)]
mod runtime_examples {
    use std::collections::BTreeSet;
    use std::io::{Read as _, Write as _};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Output, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    use std::os::unix::fs::PermissionsExt as _;

    use spacedeck_cli::schema::{HumanStreamRole, Schema, Verb};

    const COMMAND_TIMEOUT: Duration = Duration::from_secs(45);
    const PROTOCOL_TIMEOUT: Duration = Duration::from_secs(8);
    const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);
    const CLEANUP_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
    const MAX_CHILD_OUTPUT: usize = 8 * 1024 * 1024;

    struct Sentinel {
        path: PathBuf,
        present: bool,
        bytes: Vec<u8>,
    }

    struct Fixture {
        root: PathBuf,
        bin: PathBuf,
        config: PathBuf,
        home: PathBuf,
        state: PathBuf,
        source: PathBuf,
        target_root: PathBuf,
        target_copy: PathBuf,
        pulled: PathBuf,
        manifest: PathBuf,
        cancel_manifest: PathBuf,
        init_config: PathBuf,
        init_ssh: PathBuf,
        workflow_request: PathBuf,
        workflow_lease: PathBuf,
        operator_sentinels: Vec<Sentinel>,
    }

    struct Spawned {
        child: Child,
        stdout_path: PathBuf,
        stderr_path: PathBuf,
    }

    impl Drop for Spawned {
        fn drop(&mut self) {
            if !matches!(self.child.try_wait(), Ok(Some(_))) {
                let _ = self.child.kill();
                let _ = self.child.wait();
            }
            let _ = std::fs::remove_file(&self.stdout_path);
            let _ = std::fs::remove_file(&self.stderr_path);
        }
    }

    impl Fixture {
        fn new() -> Self {
            let root = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-z3b-examples-{}-{}",
                std::process::id(),
                unique_suffix()
            ));
            let bin = root.join("bin");
            let home = root.join("home");
            let state = root.join("state");
            let source_dir = root.join("source");
            let target_root = root.join("target-state");
            let target_copy = root.join("target-copy");
            let target_sync = root.join("target-sync");
            let pulled = root.join("pulled");
            let config = root.join("config.toml");
            let manifest = root.join("runtime-example.toml");
            let cancel_manifest = root.join("runtime-cancel.toml");
            let init_config = root.join("init-config.toml");
            let init_ssh = root.join("init-ssh-config");
            let workflow_request = root.join("workflow-request.json");
            let workflow_lease = root.join("workflow-lease.json");
            std::fs::create_dir_all(&root).expect("private runtime fixture root");
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
                .expect("private runtime fixture root permissions");
            for path in [
                &home,
                &bin,
                &state,
                &source_dir,
                &target_root,
                &target_copy,
                &target_sync,
                &pulled,
                &home.join(".ssh"),
                &root.join("config-home"),
                &root.join("cache"),
                &root.join("data"),
                &root.join("tmp"),
            ] {
                std::fs::create_dir_all(path).expect("private runtime fixture directory");
                // The coordinated-run sidecar refuses a group-writable state
                // component, so the fixture must not inherit a umask like 002.
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
                    .expect("private runtime fixture directory permissions");
            }
            let source = source_dir.join("payload.txt");
            std::fs::write(&source, "z3b local payload\n").expect("runtime source");
            for (name, script) in [
                ("ssh", "#!/bin/sh\nexit 97\n"),
                ("tmux", "#!/bin/sh\nexit 0\n"),
                ("zellij", "#!/bin/sh\nexit 0\n"),
                ("nvidia-smi", "#!/bin/sh\nexit 0\n"),
                ("rocm-smi", "#!/bin/sh\nexit 0\n"),
                ("xpu-smi", "#!/bin/sh\nexit 0\n"),
            ] {
                let guard = bin.join(name);
                super::install_executable(&guard, script);
            }
            std::fs::write(&init_ssh, "Host z3b-ssh-example\n    HostName 127.0.0.1\n")
                .expect("private ssh config");
            let machine_id = std::fs::read_to_string("/etc/machine-id")
                .expect("local runtime fixture machine id")
                .trim()
                .to_owned();

            let quote = |path: &Path| format!("{:?}", path.display().to_string());
            let config_text = format!(
                "[defaults]\nmax_concurrent = 2\nconnect_timeout = \"1s\"\nhandshake_timeout = \"1s\"\ncommand_timeout = \"10s\"\ntelemetry_timeout = \"2s\"\nsampler_ttl = \"1s\"\nring_samples = 8\njob_retention_days = 7\n\n[limits]\nmax_hosts_per_op = 4\nmax_jobs_per_manifest = 8\nmax_running_per_manifest = 8\nmax_tenants = 2\nautoconfirm_max_hosts = 2\nmax_watch_operations = 2\n\n[hosts.target]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {}\nslots = 1\n\n[groups]\nwork = [\"target\"]\n\n[sync.push-fixture]\ndirection = \"push\"\nsources = [{}]\nto = \"target:{}\"\nmkpath = true\n\n[sync.pull-fixture]\ndirection = \"pull\"\nfrom = \"target:{}/payload.txt\"\ninto = {}\n\n[usage]\nenabled = true\n",
                quote(&target_root),
                quote(&source),
                target_sync.display(),
                target_sync.display(),
                quote(&pulled.join("{host}")),
            );
            let config_text = format!(
                "{config_text}[token_authority]\nlocator = \"target\"\nmachine_id = {}\nnamespace = \"z3b\"\n",
                quote(Path::new(&machine_id))
            );
            std::fs::write(&config, config_text).expect("private runtime config");
            std::fs::write(
                &manifest,
                "[manifest]\nname = \"runtime-example\"\non = \"target\"\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf runtime-job\\\\n\"]\n",
            )
            .expect("runtime manifest");
            std::fs::write(
                &cancel_manifest,
                "[manifest]\nname = \"runtime-cancel\"\non = \"target\"\n\n[job]\ncommand = [\"sleep\", \"5\"]\n",
            )
            .expect("cancel manifest");
            Self {
                root,
                bin,
                config,
                home,
                state,
                source,
                target_root,
                target_copy,
                pulled,
                manifest,
                cancel_manifest,
                init_config,
                init_ssh,
                workflow_request,
                workflow_lease,
                operator_sentinels: operator_sentinels(),
            }
        }

        fn command(&self, args: &[String]) -> Output {
            let mut spawned = self.spawn(args);
            // Ordinary examples never consume stdin. Closing it is essential
            // for `run --script -`-shaped future leaves: a child must not wait
            // forever for a pipe this harness owns.
            spawned.child.stdin.take();
            wait_bounded(
                spawned,
                COMMAND_TIMEOUT,
                &format!("documented example {args:?}"),
            )
        }

        fn spawn(&self, args: &[String]) -> Spawned {
            let path = std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
            let feature_bin = Path::new("/tmp/spacedeck-features-btnzcb8y/bin");
            let path = if feature_bin.is_dir() {
                format!(
                    "{}:{}:{}",
                    feature_bin.display(),
                    self.bin.display(),
                    path.to_string_lossy()
                )
            } else {
                format!("{}:{}", self.bin.display(), path.to_string_lossy())
            };
            let output_id = unique_suffix();
            let stdout_path = self.root.join(format!("child-{output_id}.stdout"));
            let stderr_path = self.root.join(format!("child-{output_id}.stderr"));
            let stdout = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&stdout_path)
                .expect("create bounded child stdout file");
            let stderr = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&stderr_path)
                .expect("create bounded child stderr file");
            // Regular files keep stdout and stderr separate without a reader
            // thread that can outlive a detached target process. The wait
            // loop checks their sizes and kills a noisy child before the
            // fixture can accumulate unbounded output.
            let child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
                .env_clear()
                .env("HOME", &self.home)
                .env(
                    "USER",
                    std::env::var("USER").unwrap_or_else(|_| "fixture".to_owned()),
                )
                .env("LANG", "C")
                .env("PATH", path)
                .env("SPACEDECK_CONFIG", &self.config)
                .env("XDG_CONFIG_HOME", self.root.join("config-home"))
                .env("XDG_CACHE_HOME", self.root.join("cache"))
                .env("XDG_DATA_HOME", self.root.join("data"))
                .env("XDG_STATE_HOME", &self.state)
                .env("TMPDIR", self.root.join("tmp"))
                .env("SPACEDECK_SERVE_TOKEN", "z3b-private-serve-token")
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::from(stdout))
                .stderr(Stdio::from(stderr))
                .spawn()
                .expect("spawn documented example");
            Spawned {
                child,
                stdout_path,
                stderr_path,
            }
        }

        fn path_string(path: &Path) -> String {
            path.display().to_string()
        }

        fn assert_operator_untouched(&self) {
            for sentinel in &self.operator_sentinels {
                assert_eq!(
                    sentinel.present,
                    sentinel.path.exists(),
                    "operator sentinel presence changed: {}",
                    sentinel.path.display()
                );
                if sentinel.present {
                    assert_eq!(
                        sentinel.bytes,
                        std::fs::read(&sentinel.path).expect("read operator sentinel"),
                        "operator sentinel changed: {}",
                        sentinel.path.display()
                    );
                }
            }
        }

        fn active_jobs(&self) -> Vec<String> {
            fn visit(path: &Path, jobs: &mut Vec<String>) {
                let Ok(entries) = std::fs::read_dir(path) else {
                    return;
                };
                for entry in entries.flatten() {
                    let entry_path = entry.path();
                    let Ok(file_type) = entry.file_type() else {
                        continue;
                    };
                    if file_type.is_dir() {
                        if entry.file_name() == "active" {
                            if let Ok(active) = std::fs::read_dir(&entry_path) {
                                jobs.extend(active.flatten().filter_map(|entry| {
                                    entry
                                        .file_type()
                                        .ok()
                                        .filter(std::fs::FileType::is_file)
                                        .map(|_| entry.file_name().to_string_lossy().into_owned())
                                }));
                            }
                        } else {
                            visit(&entry_path, jobs);
                        }
                    }
                }
            }

            let mut jobs = Vec::new();
            visit(&self.target_root, &mut jobs);
            jobs.sort();
            jobs.dedup();
            jobs
        }

        fn cleanup_active_jobs(&self) -> bool {
            let deadline = Instant::now() + CLEANUP_TIMEOUT;
            while Instant::now() < deadline {
                let jobs = self.active_jobs();
                if jobs.is_empty() {
                    return true;
                }
                for job in jobs {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    let args = vec![
                        "--json".to_owned(),
                        "cancel".to_owned(),
                        job,
                        "--on".to_owned(),
                        "target".to_owned(),
                        "--grace".to_owned(),
                        "1s".to_owned(),
                    ];
                    let mut spawned = self.spawn(&args);
                    spawned.child.stdin.take();
                    let _ = try_wait_bounded(spawned, CLEANUP_COMMAND_TIMEOUT, "fixture cleanup");
                }
                thread::sleep(Duration::from_millis(50));
            }
            self.active_jobs().is_empty()
        }

        fn wait_for_no_active_jobs(&self) {
            let deadline = Instant::now() + CLEANUP_TIMEOUT;
            while Instant::now() < deadline {
                if self.active_jobs().is_empty() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
            panic!(
                "private target jobs remained active after bounded cancellation: {:?}",
                self.active_jobs()
            );
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            // A panic can leave a submitted target job in the active index.
            // Cancel those private jobs before removing their marker root;
            // every cleanup command and poll has its own finite deadline.
            let clean = self.cleanup_active_jobs();
            if std::thread::panicking() || !clean {
                eprintln!(
                    "retained failed documented-example fixture: {}",
                    self.root.display()
                );
            } else {
                let _ = std::fs::remove_dir_all(&self.root);
            }
        }
    }

    fn unique_suffix() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos()
    }

    fn operator_sentinels() -> Vec<Sentinel> {
        let mut bases = Vec::new();
        if let Some(path) = std::env::var_os("XDG_STATE_HOME") {
            bases.push(PathBuf::from(path));
        }
        if let Some(home) = std::env::var_os("HOME") {
            bases.push(PathBuf::from(home).join(".local/state"));
        }
        bases.sort();
        bases.dedup();
        bases
            .into_iter()
            .flat_map(|base| {
                [
                    base.join("spacedeck/audit.jsonl"),
                    base.join("spacedeck/usage.tsv"),
                    base.join("spacedeck/ledger.jsonl"),
                ]
            })
            .map(|path| {
                let bytes = std::fs::read(&path).unwrap_or_default();
                Sentinel {
                    present: path.is_file(),
                    path,
                    bytes,
                }
            })
            .collect()
    }

    fn read_child_file(path: &Path) -> Vec<u8> {
        let file = std::fs::File::open(path).expect("read child output file");
        let mut bounded = file.take((MAX_CHILD_OUTPUT + 1) as u64);
        let mut bytes = Vec::new();
        bounded.read_to_end(&mut bytes).expect("read child output");
        bytes
    }

    fn finish_child(status: std::process::ExitStatus, spawned: Spawned, _label: &str) -> Output {
        let stdout = read_child_file(&spawned.stdout_path);
        let stderr = read_child_file(&spawned.stderr_path);
        let _ = std::fs::remove_file(&spawned.stdout_path);
        let _ = std::fs::remove_file(&spawned.stderr_path);
        drop(spawned);
        Output {
            status,
            stdout,
            stderr,
        }
    }

    #[derive(Clone, Copy)]
    enum WaitFailure {
        Timeout,
        Output,
    }

    fn output_exceeded(spawned: &Spawned) -> bool {
        [&spawned.stdout_path, &spawned.stderr_path]
            .into_iter()
            .filter_map(|path| std::fs::metadata(path).ok())
            .any(|metadata| metadata.len() > MAX_CHILD_OUTPUT as u64)
    }

    fn checked_child_output(
        status: std::process::ExitStatus,
        spawned: Spawned,
        label: &str,
    ) -> Result<Output, WaitFailure> {
        let output = finish_child(status, spawned, label);
        if output.stdout.len() > MAX_CHILD_OUTPUT || output.stderr.len() > MAX_CHILD_OUTPUT {
            Err(WaitFailure::Output)
        } else {
            Ok(output)
        }
    }

    fn try_wait_bounded(
        mut spawned: Spawned,
        timeout: Duration,
        label: &str,
    ) -> Result<Output, WaitFailure> {
        let deadline = Instant::now() + timeout;
        let status = loop {
            if output_exceeded(&spawned) {
                let _ = spawned.child.kill();
                let status = spawned.child.wait().expect("reap noisy child");
                let _ = finish_child(status, spawned, label);
                return Err(WaitFailure::Output);
            }
            match spawned.child.try_wait().expect("poll bounded child") {
                Some(status) => break status,
                None if Instant::now() >= deadline => {
                    let _ = spawned.child.kill();
                    let status = spawned.child.wait().expect("reap timed-out child");
                    let _ = finish_child(status, spawned, label);
                    return Err(WaitFailure::Timeout);
                }
                None => thread::sleep(Duration::from_millis(20)),
            }
        };
        checked_child_output(status, spawned, label)
    }

    fn wait_bounded(spawned: Spawned, timeout: Duration, label: &str) -> Output {
        try_wait_bounded(spawned, timeout, label).unwrap_or_else(|failure| match failure {
            WaitFailure::Timeout => panic!("{label} exceeded {timeout:?}"),
            WaitFailure::Output => panic!("{label} exceeded {MAX_CHILD_OUTPUT} bytes"),
        })
    }

    fn json_lines(bytes: &[u8]) -> Vec<serde_json::Value> {
        let text = String::from_utf8(bytes.to_vec()).expect("documented example UTF-8 stdout");
        if let Ok(value) = serde_json::from_str(text.trim()) {
            return vec![value];
        }
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str(line).unwrap_or_else(|error| {
                    panic!("stdout line is not JSON: {error}; line={line:?}")
                })
            })
            .collect()
    }

    fn leaf<'a>(schema: &'a Schema, name: &str) -> &'a Verb {
        schema
            .leaves()
            .into_iter()
            .find(|verb| verb.name == name)
            .unwrap_or_else(|| panic!("schema has no leaf {name:?}"))
    }

    fn assert_stream(
        schema: &Schema,
        name: &str,
        args: &[String],
        output: &Output,
        success: bool,
    ) -> Vec<serde_json::Value> {
        let verb = leaf(schema, name);
        let metadata = verb.output.as_ref().expect("leaf output metadata");
        let human = metadata.human.expect("leaf stream metadata");
        let machine = args.iter().any(|arg| arg == "--json");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if success {
            let code = output.status.code();
            let warning_ok = matches!(name, "doctor" | "config check");
            // The cancel command reports a successfully terminated process
            // group with its established terminal status, while its machine
            // answer remains `ok: true`.
            let cancel_ok = name == "cancel" && machine && code == Some(4);
            assert!(
                code == Some(0) || (warning_ok && code == Some(1)) || cancel_ok,
                "{name} failed: status={code:?} stdout={stdout:?} stderr={stderr:?}"
            );
            if name == "schema" {
                let value: serde_json::Value =
                    serde_json::from_slice(&output.stdout).expect("raw schema JSON");
                assert_eq!(value["schema"], "spacedeck/v1");
                return vec![value];
            }
            if machine {
                let values = json_lines(&output.stdout);
                assert!(!values.is_empty(), "{name} emitted no machine answer");
                for value in &values {
                    assert_eq!(value["schema"], "spacedeck/v1", "{name}: {value}");
                }
                assert!(
                    matches!(
                        human.stdout,
                        HumanStreamRole::Answer | HumanStreamRole::Protocol
                    ),
                    "{name} machine answer has non-answer stdout metadata: {:?}",
                    human.stdout
                );
                assert_eq!(human.stderr, HumanStreamRole::Narration, "{name}");
                return values;
            }
            assert!(
                !output.stdout.is_empty(),
                "{name} answer must be on stdout; stderr={stderr:?}"
            );
            assert_eq!(human.stdout, HumanStreamRole::Answer, "{name}");
            assert_eq!(human.stderr, HumanStreamRole::Narration, "{name}");
            return Vec::new();
        }

        assert!(!output.status.success(), "{name} unexpectedly succeeded");
        if machine {
            let values = json_lines(&output.stdout);
            assert_eq!(values.len(), 1, "{name} refusal must be one JSON answer");
            assert_eq!(values[0]["ok"], false, "{name}: {values:?}");
            assert_eq!(values[0]["command"], name, "{name}: {values:?}");
            assert!(
                output.stderr.is_empty(),
                "{name} leaked diagnostics: {stderr:?}"
            );
            values
        } else {
            assert!(
                output.stdout.is_empty(),
                "{name} refusal leaked stdout: {stdout:?}"
            );
            assert!(!output.stderr.is_empty(), "{name} refusal has no stderr");
            assert!(
                matches!(
                    human.stderr,
                    HumanStreamRole::Narration | HumanStreamRole::Terminal
                ),
                "{name}: refusal must narrate on stderr"
            );
            Vec::new()
        }
    }

    fn json_success(
        fixture: &Fixture,
        schema: &Schema,
        name: &str,
        args: impl AsRef<[String]>,
    ) -> Vec<serde_json::Value> {
        let args = args.as_ref();
        let output = fixture.command(args);
        assert_stream(schema, name, args, &output, true)
    }

    fn refusal(
        fixture: &Fixture,
        schema: &Schema,
        name: &str,
        args: impl AsRef<[String]>,
    ) -> Vec<serde_json::Value> {
        let args = args.as_ref();
        let output = fixture.command(args);
        assert_stream(schema, name, args, &output, false)
    }

    fn job_id(values: &[serde_json::Value]) -> String {
        values
            .iter()
            .find_map(|value| value["job_id"].as_str())
            .unwrap_or_else(|| panic!("submission omitted job_id: {values:?}"))
            .to_owned()
    }

    fn run_id(values: &[serde_json::Value]) -> String {
        values
            .iter()
            .find_map(|value| value["run_id"].as_str())
            .unwrap_or_else(|| panic!("coordinated submission omitted run_id: {values:?}"))
            .to_owned()
    }

    fn plan_token(values: &[serde_json::Value]) -> String {
        values
            .iter()
            .find_map(|value| value["plan_token"].as_str())
            .unwrap_or_else(|| panic!("workflow plan omitted plan_token: {values:?}"))
            .to_owned()
    }

    fn write_workflow_inputs(fixture: &Fixture, query: &serde_json::Value) {
        let workflow = &query["workflow"];
        let machine_id = workflow["machine_id"]
            .as_str()
            .expect("workflow query machine id");
        let boot_id = workflow["boot_id"]
            .as_str()
            .expect("workflow query boot id");
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        std::fs::write(
            &fixture.workflow_request,
            serde_json::json!({
                "machine_id": machine_id,
                "boot_id": boot_id,
                "owner": "z3b-owner",
                "operation_id": "z3b-operation",
                "attempt_id": "z3b-attempt",
                "source_digest": digest,
                "parameters_digest": digest,
                "token_digest": digest,
                "ttl_seconds": 30,
            })
            .to_string(),
        )
        .expect("workflow request");
        std::fs::write(
            &fixture.workflow_lease,
            serde_json::json!({
                "host": "target",
                "state_base": fixture.target_root,
                "machine_id": machine_id,
                "boot_id": boot_id,
                "lease_id": "z3b-lease",
                "owner": "z3b-owner",
                "operation_id": "z3b-operation",
                "attempt_id": "z3b-attempt",
                "source_digest": digest,
                "parameters_digest": digest,
                "generation": 1,
            })
            .to_string(),
        )
        .expect("workflow lease");
    }

    fn run_mcp(fixture: &Fixture) -> Output {
        let args = vec!["mcp".to_owned(), "--stdio".to_owned()];
        let mut spawned = fixture.spawn(&args);
        {
            let stdin = spawned.child.stdin.as_mut().expect("MCP stdin");
            writeln!(
                stdin,
                r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2025-06-18","capabilities":{{}},"clientInfo":{{"name":"z3b","version":"0"}}}}}}"#
            )
            .expect("MCP initialize");
            writeln!(
                stdin,
                r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
            )
            .expect("MCP initialized");
            writeln!(
                stdin,
                r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{{}}}}"#
            )
            .expect("MCP tools/list");
        }
        spawned.child.stdin.take();
        wait_bounded(spawned, PROTOCOL_TIMEOUT, "MCP protocol child")
    }

    fn run_serve(fixture: &Fixture) -> Output {
        let args = vec![
            "serve".to_owned(),
            "--addr".to_owned(),
            "127.0.0.1:0".to_owned(),
        ];
        let mut spawned = fixture.spawn(&args);
        let started = Instant::now();
        let deadline = Instant::now() + PROTOCOL_TIMEOUT;
        loop {
            if let Some(status) = spawned.child.try_wait().expect("poll serve child") {
                let output = finish_child(status, spawned, "serve");
                panic!(
                    "serve exited before bounded shutdown: status={:?} stdout={:?} stderr={:?}",
                    output.status.code(),
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            if Instant::now() >= deadline {
                let _ = spawned.child.kill();
                let _ = wait_bounded(spawned, Duration::from_secs(1), "serve shutdown");
                panic!("serve did not start within {PROTOCOL_TIMEOUT:?}");
            }
            thread::sleep(Duration::from_millis(20));
            if started.elapsed() > Duration::from_secs(2) {
                let _ = spawned.child.kill();
                return wait_bounded(spawned, Duration::from_secs(1), "serve shutdown");
            }
        }
    }

    #[test]
    fn documented_examples_execute_with_declared_streams_on_private_local_fixture() {
        let fixture = Fixture::new();
        let schema = spacedeck_cli::schema::current();
        let mut seen = BTreeSet::new();

        let mark = |seen: &mut BTreeSet<String>, name: &str| {
            assert!(seen.insert(name.to_owned()), "{name} invoked twice");
        };
        let arguments = |parts: &[&str]| {
            parts
                .iter()
                .map(|part| (*part).to_owned())
                .collect::<Vec<_>>()
        };

        mark(&mut seen, "status");
        json_success(
            &fixture,
            &schema,
            "status",
            arguments(&["--json", "status", "target"]),
        );
        mark(&mut seen, "gpus");
        json_success(
            &fixture,
            &schema,
            "gpus",
            arguments(&["--json", "gpus", "--on", "target", "--free"]),
        );
        mark(&mut seen, "run");
        json_success(
            &fixture,
            &schema,
            "run",
            arguments(&[
                "--json",
                "run",
                "--on",
                "target",
                "--",
                "printf",
                "runtime-run\\n",
            ]),
        );
        mark(&mut seen, "ping");
        json_success(
            &fixture,
            &schema,
            "ping",
            arguments(&["--json", "ping", "target", "--accept-new"]),
        );

        mark(&mut seen, "submit");
        let submit_args = vec![
            "--json".to_owned(),
            "submit".to_owned(),
            Fixture::path_string(&fixture.manifest),
            "--drain".to_owned(),
        ];
        let submit_values = json_success(&fixture, &schema, "submit", submit_args);
        let finished_job = job_id(&submit_values);
        let submitted_run = run_id(&submit_values);
        assert!(
            submit_values
                .iter()
                .all(|value| value["run_id"] == submitted_run),
            "submit output did not retain one coordinated run identity: {submit_values:?}"
        );

        mark(&mut seen, "jobs");
        json_success(
            &fixture,
            &schema,
            "jobs",
            arguments(&["--json", "jobs", "target", "--all"]),
        );
        mark(&mut seen, "job");
        json_success(
            &fixture,
            &schema,
            "job",
            vec![
                "--json".to_owned(),
                "job".to_owned(),
                finished_job.clone(),
                "--on".to_owned(),
                "target".to_owned(),
            ],
        );
        mark(&mut seen, "logs");
        json_success(
            &fixture,
            &schema,
            "logs",
            vec![
                "--json".to_owned(),
                "logs".to_owned(),
                finished_job.clone(),
                "--on".to_owned(),
                "target".to_owned(),
                "--offset".to_owned(),
                "0".to_owned(),
            ],
        );
        mark(&mut seen, "tail");
        let tail_args = vec![
            "tail".to_owned(),
            finished_job.clone(),
            "--on".to_owned(),
            "target".to_owned(),
        ];
        let tail_output = fixture.command(&tail_args);
        assert_stream(&schema, "tail", &tail_args, &tail_output, true);

        mark(&mut seen, "cancel");
        let cancel_values = json_success(
            &fixture,
            &schema,
            "submit",
            vec![
                "--json".to_owned(),
                "submit".to_owned(),
                Fixture::path_string(&fixture.cancel_manifest),
            ],
        );
        let cancel_job = job_id(&cancel_values);
        json_success(
            &fixture,
            &schema,
            "cancel",
            vec![
                "--json".to_owned(),
                "cancel".to_owned(),
                cancel_job,
                "--on".to_owned(),
                "target".to_owned(),
                "--grace".to_owned(),
                "1s".to_owned(),
            ],
        );
        fixture.wait_for_no_active_jobs();

        mark(&mut seen, "sync");
        let sync_args = vec!["sync".to_owned(), "push-fixture".to_owned()];
        let sync_output = fixture.command(&sync_args);
        assert_stream(&schema, "sync", &sync_args, &sync_output, true);
        mark(&mut seen, "copy");
        let copy_args = vec![
            "copy".to_owned(),
            "--on".to_owned(),
            "target".to_owned(),
            "--mkpath".to_owned(),
            Fixture::path_string(&fixture.source),
            Fixture::path_string(&fixture.target_copy),
        ];
        let copy_output = fixture.command(&copy_args);
        assert_stream(&schema, "copy", &copy_args, &copy_output, true);
        mark(&mut seen, "fetch");
        let fetch_args = vec![
            "fetch".to_owned(),
            "--on".to_owned(),
            "target".to_owned(),
            format!("{}/payload.txt", fixture.target_copy.display()),
            Fixture::path_string(&fixture.pulled),
        ];
        let fetch_output = fixture.command(&fetch_args);
        assert_stream(&schema, "fetch", &fetch_args, &fetch_output, true);
        assert_eq!(
            std::fs::read_to_string(fixture.pulled.join("payload.txt")).expect("fetched payload"),
            "z3b local payload\n"
        );

        mark(&mut seen, "resume");
        let resumed = json_success(
            &fixture,
            &schema,
            "resume",
            vec![
                "--json".to_owned(),
                "resume".to_owned(),
                "runtime-example".to_owned(),
                "--run-id".to_owned(),
                submitted_run.clone(),
                "--on".to_owned(),
                "target".to_owned(),
                "--plan".to_owned(),
            ],
        );
        assert_eq!(
            resumed.first().and_then(|value| value["run_id"].as_str()),
            Some(submitted_run.as_str()),
            "resume plan must report the explicitly selected run"
        );

        mark(&mut seen, "sessions");
        json_success(
            &fixture,
            &schema,
            "sessions",
            arguments(&["--json", "sessions", "target"]),
        );
        mark(&mut seen, "peek");
        refusal(
            &fixture,
            &schema,
            "peek",
            arguments(&["--json", "peek", "target/missing"]),
        );
        mark(&mut seen, "watch-session");
        refusal(
            &fixture,
            &schema,
            "watch-session",
            arguments(&["--json", "watch-session", "target/missing"]),
        );
        mark(&mut seen, "attach");
        refusal(
            &fixture,
            &schema,
            "attach",
            arguments(&["--json", "attach", "target"]),
        );
        mark(&mut seen, "shell");
        refusal(&fixture, &schema, "shell", arguments(&["shell", "target"]));

        mark(&mut seen, "doctor");
        json_success(
            &fixture,
            &schema,
            "doctor",
            arguments(&["--json", "doctor", "--no-probe"]),
        );
        mark(&mut seen, "config check");
        json_success(
            &fixture,
            &schema,
            "config check",
            arguments(&["--json", "config", "check", "--no-probe"]),
        );
        mark(&mut seen, "config sets");
        json_success(
            &fixture,
            &schema,
            "config sets",
            arguments(&["--json", "config", "sets"]),
        );
        mark(&mut seen, "config profiles");
        json_success(
            &fixture,
            &schema,
            "config profiles",
            arguments(&["--json", "config", "profiles"]),
        );
        mark(&mut seen, "config hosts");
        json_success(
            &fixture,
            &schema,
            "config hosts",
            arguments(&["--json", "config", "hosts", "target"]),
        );
        mark(&mut seen, "config print");
        json_success(
            &fixture,
            &schema,
            "config print",
            arguments(&["--json", "config", "print"]),
        );
        mark(&mut seen, "config init");
        json_success(
            &fixture,
            &schema,
            "config init",
            vec![
                "--json".to_owned(),
                "--config".to_owned(),
                Fixture::path_string(&fixture.init_config),
                "config".to_owned(),
                "init".to_owned(),
                "--ssh-config".to_owned(),
                Fixture::path_string(&fixture.init_ssh),
                "--write".to_owned(),
            ],
        );
        mark(&mut seen, "config token-migration-plan");
        refusal(
            &fixture,
            &schema,
            "config token-migration-plan",
            arguments(&[
                "--json",
                "config",
                "token-migration-plan",
                "--legacy-authority",
                "old-a",
                "--namespace",
                "z3b",
                "--writers-fenced",
            ]),
        );

        mark(&mut seen, "history");
        json_success(
            &fixture,
            &schema,
            "history",
            arguments(&["--json", "history", "--limit", "10"]),
        );
        mark(&mut seen, "usage");
        json_success(
            &fixture,
            &schema,
            "usage",
            arguments(&["--json", "usage", "--days", "30"]),
        );
        mark(&mut seen, "ledger");
        json_success(
            &fixture,
            &schema,
            "ledger",
            arguments(&["--json", "ledger", "--by", "host"]),
        );
        mark(&mut seen, "wake");
        refusal(
            &fixture,
            &schema,
            "wake",
            arguments(&["--json", "wake", "target"]),
        );
        mark(&mut seen, "schema");
        json_success(&fixture, &schema, "schema", arguments(&["schema"]));
        mark(&mut seen, "completions");
        let completion_args = arguments(&["completions", "fish"]);
        let completion_output = fixture.command(&completion_args);
        assert_stream(
            &schema,
            "completions",
            &completion_args,
            &completion_output,
            true,
        );

        mark(&mut seen, "plans list");
        json_success(
            &fixture,
            &schema,
            "plans list",
            arguments(&["--json", "plans", "list"]),
        );

        mark(&mut seen, "workflow query");
        let workflow_query = json_success(
            &fixture,
            &schema,
            "workflow query",
            arguments(&["--json", "workflow", "query", "--on", "target"]),
        );
        write_workflow_inputs(&fixture, &workflow_query[0]);
        mark(&mut seen, "workflow acquire");
        let acquire_values = json_success(
            &fixture,
            &schema,
            "workflow acquire",
            vec![
                "--json".to_owned(),
                "workflow".to_owned(),
                "acquire".to_owned(),
                "--on".to_owned(),
                "target".to_owned(),
                "--request".to_owned(),
                Fixture::path_string(&fixture.workflow_request),
                "--plan".to_owned(),
            ],
        );
        let revoke_token = plan_token(&acquire_values);
        for (name, subcommand, extra) in [
            ("workflow renew", "renew", vec!["--ttl-seconds", "30"]),
            ("workflow fence", "fence", vec![]),
            ("workflow release", "release", vec![]),
        ] {
            mark(&mut seen, name);
            let mut argv = vec![
                "--json".to_owned(),
                "workflow".to_owned(),
                subcommand.to_owned(),
                "--on".to_owned(),
                "target".to_owned(),
                "--lease".to_owned(),
                Fixture::path_string(&fixture.workflow_lease),
                "--plan".to_owned(),
            ];
            argv.extend(extra.into_iter().map(str::to_owned));
            json_success(&fixture, &schema, name, argv);
        }
        mark(&mut seen, "workflow submit");
        json_success(
            &fixture,
            &schema,
            "workflow submit",
            vec![
                "--json".to_owned(),
                "workflow".to_owned(),
                "submit".to_owned(),
                "--on".to_owned(),
                "target".to_owned(),
                "--lease".to_owned(),
                Fixture::path_string(&fixture.workflow_lease),
                "--stage".to_owned(),
                "verify".to_owned(),
                "--plan".to_owned(),
                "--".to_owned(),
                "true".to_owned(),
            ],
        );
        mark(&mut seen, "workflow copy");
        json_success(
            &fixture,
            &schema,
            "workflow copy",
            vec![
                "--json".to_owned(),
                "workflow".to_owned(),
                "copy".to_owned(),
                "--on".to_owned(),
                "target".to_owned(),
                "--lease".to_owned(),
                Fixture::path_string(&fixture.workflow_lease),
                "--stage".to_owned(),
                "source".to_owned(),
                "--source".to_owned(),
                Fixture::path_string(&fixture.root.join("source")),
                "--destination".to_owned(),
                Fixture::path_string(&fixture.root.join("workflow-destination")),
                "--plan".to_owned(),
            ],
        );
        mark(&mut seen, "plans revoke");
        json_success(
            &fixture,
            &schema,
            "plans revoke",
            vec![
                "--json".to_owned(),
                "plans".to_owned(),
                "revoke".to_owned(),
                revoke_token,
            ],
        );

        mark(&mut seen, "watch");
        refusal(
            &fixture,
            &schema,
            "watch",
            arguments(&[
                "--json",
                "watch",
                "missing-gang",
                "--on",
                "target",
                "--interval",
                "1",
            ]),
        );

        mark(&mut seen, "mcp");
        let mcp_streams = leaf(&schema, "mcp").output.as_ref().unwrap().human.unwrap();
        assert_eq!(mcp_streams.stdout, HumanStreamRole::Protocol);
        assert_eq!(mcp_streams.stderr, HumanStreamRole::Narration);
        let mcp = run_mcp(&fixture);
        assert_eq!(mcp.status.code(), Some(0), "MCP stderr={:?}", mcp.stderr);
        let mcp_stdout = String::from_utf8_lossy(&mcp.stdout);
        assert!(!mcp.stdout.is_empty(), "MCP protocol stdout is empty");
        for line in mcp_stdout.lines().filter(|line| !line.trim().is_empty()) {
            let value: serde_json::Value =
                serde_json::from_str(line).unwrap_or_else(|error| panic!("MCP line: {error}"));
            assert_eq!(value["jsonrpc"], "2.0", "MCP stdout contamination: {line}");
        }

        mark(&mut seen, "serve");
        let serve_streams = leaf(&schema, "serve")
            .output
            .as_ref()
            .unwrap()
            .human
            .unwrap();
        assert_eq!(serve_streams.stdout, HumanStreamRole::None);
        assert_eq!(serve_streams.stderr, HumanStreamRole::Narration);
        let serve = run_serve(&fixture);
        assert!(
            serve.stdout.is_empty(),
            "serve leaked stdout: {:?}",
            serve.stdout
        );
        assert!(
            !serve.stderr.is_empty(),
            "serve emitted no startup narration"
        );
        let serve_stderr = String::from_utf8_lossy(&serve.stderr);
        assert!(
            serve_stderr.contains("127.0.0.1") || serve_stderr.contains("listening"),
            "serve startup narration missing: {serve_stderr:?}"
        );

        mark(&mut seen, "tui");
        let tui_streams = leaf(&schema, "tui").output.as_ref().unwrap().human.unwrap();
        assert_eq!(tui_streams.stdout, HumanStreamRole::Terminal);
        assert_eq!(tui_streams.stderr, HumanStreamRole::Terminal);
        refusal(&fixture, &schema, "tui", arguments(&["tui"]));
        fixture.assert_operator_untouched();

        let expected: BTreeSet<&str> = schema
            .leaves()
            .into_iter()
            .map(|verb| verb.name.as_str())
            .collect();
        let actual: BTreeSet<&str> = seen.iter().map(String::as_str).collect();
        let missing: Vec<_> = expected
            .iter()
            .filter(|name| !actual.contains(*name))
            .collect();
        let extra: Vec<_> = actual
            .iter()
            .filter(|name| !expected.contains(*name))
            .collect();
        assert!(
            missing.is_empty(),
            "schema leaves without runtime disposition: {missing:?}"
        );
        assert!(
            extra.is_empty(),
            "runtime dispositions without schema leaves: {extra:?}"
        );
    }
}

#[cfg(all(unix, target_os = "linux"))]
/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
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
