#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::{
    Backend, SessionError, attach_command, attach_display, check_name, list_script, parse_age,
    parse_list, parse_peek, peek_script, split_target,
};

/// Synthetic `tmux` and `zellij` listings exercise both parser formats.
const REAL_LISTING: &str = "now\t1700000000\ntmux\t1699999900\t0\t1\tsample-tmux-one\ntmux\t1699999800\t1\t3\tsample-tmux-two\nzellij\tsample-zellij-active [Created 27days 20h 48m 49s ago] (current)\nzellij\tsample-zellij-idle [Created 2s ago] \n";

#[test]
fn a_synthetic_listing_from_both_backends_parses() {
    let sessions = parse_list(REAL_LISTING, 0);
    assert_eq!(sessions.len(), 4);

    // Sorted by backend then name, so two runs of `sessions` on an
    // unchanged host print the same thing in the same order.
    assert_eq!(sessions[0].backend, Backend::Zellij);
    assert_eq!(sessions[0].name, "sample-zellij-active");
    assert!(sessions[0].attached, "(current) is an attachment");
    assert!(!sessions[0].exited);
    // Synthetic relative age exercises every Zellij duration unit.
    let age = 27 * 86_400 + 20 * 3_600 + 48 * 60 + 49;
    assert_eq!(sessions[0].created_unix, Some(1_700_000_000 - age));

    assert_eq!(sessions[1].name, "sample-zellij-idle");
    assert_eq!(sessions[1].created_unix, Some(1_700_000_000 - 2));
    assert!(!sessions[1].attached);

    assert_eq!(sessions[2].backend, Backend::Tmux);
    assert_eq!(sessions[2].name, "sample-tmux-one");
    assert_eq!(sessions[2].created_unix, Some(1_699_999_900));
    assert!(!sessions[2].attached);
    assert_eq!(sessions[2].windows, Some(1));

    assert!(sessions[3].attached, "session_attached=1 is attached");
    assert_eq!(sessions[3].windows, Some(3));
}

#[test]
fn a_zellij_session_is_attached_when_a_client_is_on_it() {
    // `list-sessions` cannot answer this: its `(current)` marks the session
    // the command is running inside, which over SSH is none of them. Every
    // zellij session therefore reported `attached: false` — the wrong
    // answer in the one direction that matters, since the question
    // `list_sessions` exists for is "is somebody already on that machine".
    let stdout = "now\t100\n\
                      zellij\tbusy [Created 5s ago]\n\
                      zellij\tidle [Created 6s ago]\n\
                      zellij-clients\t1\tbusy\n\
                      zellij-clients\t0\tidle\n";
    let sessions = parse_list(stdout, 0);
    let busy = sessions.iter().find(|s| s.name == "busy").unwrap();
    let idle = sessions.iter().find(|s| s.name == "idle").unwrap();
    assert!(busy.attached, "one client is an attachment");
    assert!(!idle.attached);
}

#[test]
fn a_session_with_no_client_line_keeps_what_the_listing_said() {
    // An older target, or one where `action list-clients` failed. The
    // listing's own signal is the floor rather than a reason to invent a
    // count nobody produced.
    let stdout = "now\t100\nzellij\there [Created 5s ago] (current)\n";
    let sessions = parse_list(stdout, 0);
    assert!(sessions[0].attached);
}

#[cfg(unix)]
#[test]
fn a_failed_client_query_keeps_what_the_zellij_listing_said() {
    // A zellij without `action list-clients`, or one that refused it,
    // printed nothing; `wc -l` still counted that as zero clients, which
    // overrode the listing's `(current)` and reported the session detached.
    let bin = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-zellij-clients-fail-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&bin).unwrap();
    crate::test_exec::install_executable(bin.join("tmux"), "#!/bin/sh\nexit 0\n");
    crate::test_exec::install_executable(
        bin.join("zellij"),
        "#!/bin/sh\n\
             if [ \"$1\" = list-sessions ]; then\n\
               printf '%s\\n' 'here [Created 5s ago] (current)'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
    );
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out = std::process::Command::new("sh")
        .args(["-c", &list_script()])
        .env("PATH", path)
        .output()
        .unwrap();
    std::fs::remove_dir_all(&bin).unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(out.status.success(), "listing: {stdout:?}");
    let sessions = parse_list(&stdout, 0);
    assert_eq!(sessions.len(), 1, "listing: {stdout:?}");
    assert!(sessions[0].attached, "listing: {stdout:?}");
}

#[test]
fn an_exited_zellij_session_is_not_a_running_one() {
    // zellij keeps exited sessions listed so they can be resurrected. A
    // fleet view that cannot tell the difference reports idle machines as
    // busy, which is the opposite of what a scheduler wants to hear.
    let sessions = parse_list(
        "now\t100\nzellij\told [Created 5s ago] (EXITED - attach to resurrect)\n",
        0,
    );
    assert_eq!(sessions.len(), 1);
    assert!(sessions[0].exited);
    assert!(!sessions[0].attached);
}

#[test]
fn a_host_with_no_multiplexer_answers_rather_than_failing() {
    // "No sessions" and "no zellij installed" are the same answer to the
    // question being asked, and neither is an error.
    assert!(parse_list("now\t100\n", 0).is_empty());
    assert!(parse_list("", 0).is_empty());
}

#[test]
fn the_targets_clock_is_used_and_never_this_machines() {
    // A zellij age is relative to the target's present. Mixing in the
    // client's clock gives sessions creation times in the future, which is
    // the sort of wrong that looks like a bug in the multiplexer.
    let sessions = parse_list("now\t5000\nzellij\ta [Created 1000s ago] \n", 99);
    assert_eq!(sessions[0].created_unix, Some(4_000));
    // Only with no answer from the target does the fallback apply.
    let sessions = parse_list("zellij\ta [Created 10s ago] \n", 99);
    assert_eq!(sessions[0].created_unix, Some(89));
}

#[test]
fn a_session_name_containing_a_tab_cannot_shift_the_other_fields() {
    // Which is why the name is last. It is a hostile case rather than a
    // likely one, but the cost of being right about it is field ordering.
    let sessions = parse_list("now\t100\ntmux\t50\t0\t2\tone\ttwo\n", 0);
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].name, "one\ttwo");
    assert_eq!(sessions[0].created_unix, Some(50));
    assert_eq!(sessions[0].windows, Some(2));
}

#[test]
fn ages_parse_in_every_shape_zellij_writes_them() {
    assert_eq!(parse_age("2s"), Some(2));
    assert_eq!(parse_age("47m 3s"), Some(47 * 60 + 3));
    assert_eq!(parse_age("20h 47m 3s"), Some(20 * 3_600 + 47 * 60 + 3));
    assert_eq!(parse_age("1day 1h"), Some(86_400 + 3_600));
    assert_eq!(parse_age("27days 20h"), Some(27 * 86_400 + 20 * 3_600));
    // Nothing numeric is not an age of zero; it is not an age.
    assert_eq!(parse_age(""), None);
    assert_eq!(parse_age("just now"), None);
}

#[test]
fn malformed_age_units_and_overflow_have_no_timestamp() {
    assert_eq!(parse_age("2ms"), None);
    assert_eq!(parse_age("2fortnights"), None);
    assert_eq!(
        parse_age("18446744073709551616s"),
        None,
        "an integer beyond u64 is not a zero-second age"
    );

    let sessions = parse_list(
        "now\t100\nzellij\tbad [Created 2ms ago] \nzellij\toverflow [Created 18446744073709551616s ago] \n",
        0,
    );
    assert_eq!(sessions.len(), 2);
    assert!(
        sessions
            .iter()
            .all(|session| session.created_unix.is_none())
    );
}

#[test]
fn an_age_past_a_month_keeps_its_months_and_years() {
    // zellij writes the age with `humantime::format_duration`, which spends
    // whole 30.44-day months and 365.25-day years before it reaches days. A
    // 40-day-old session reads `1month 9days 13h 26m 24s`; dropping the month
    // made it look 30 days younger than it is.
    assert_eq!(parse_age("1month 9days 13h 26m 24s"), Some(40 * 86_400));
    assert_eq!(
        parse_age("2years 3months 1day"),
        Some(2 * 31_557_600 + 3 * 2_630_016 + 86_400)
    );
    let sessions = parse_list(
        "now\t5000000\nzellij\told [Created 1month 9days 13h 26m 24s ago] \n",
        0,
    );
    assert_eq!(sessions[0].created_unix, Some(5_000_000 - 40 * 86_400));
}

#[test]
fn ages_in_spelt_out_or_unseparated_units_still_parse() {
    // Not zellij's spelling today, but read the same way rather than as
    // seconds or nothing.
    assert_eq!(parse_age("1d 1hour 1min 1sec"), Some(86_400 + 3_600 + 61));
    assert_eq!(parse_age("2minutes 3seconds"), Some(123));
    // A digit after a unit starts the next term even with no space between.
    assert_eq!(parse_age("1h2m3"), Some(3_600 + 120 + 3));
    // One unsupported unit invalidates the whole age instead of producing a
    // plausible but too-small timestamp.
    assert_eq!(parse_age("1h 5fortnights 2s"), None);
}

#[test]
fn an_age_ending_in_a_separator_is_still_an_age() {
    // `[Created 5s  ago]`, with the space doubled, hands over `5s `: the
    // space closes the last term, and nothing after it may forget it.
    assert_eq!(parse_age("5s "), Some(5));
    let sessions = parse_list("now\t100\nzellij\ta [Created 1m 5s  ago] \n", 0);
    assert_eq!(sessions[0].created_unix, Some(35));
}

#[test]
fn an_age_beyond_the_clock_saturates_rather_than_wrapping() {
    // A hostile or corrupt listing must not make the poll panic on overflow,
    // nor wrap into a session created in the future.
    assert_eq!(parse_age("213503982334602days"), Some(u64::MAX));
    assert_eq!(parse_age("213503982334601days 99999h"), Some(u64::MAX));
    let sessions = parse_list(
        "now\t100\nzellij\tancient [Created 213503982334602days ago] \n",
        0,
    );
    assert_eq!(sessions[0].created_unix, Some(0));
}

#[test]
fn a_target_that_could_not_read_its_clock_falls_back_to_the_callers() {
    // The script prints `now\t0` when `date +%s` fails, and a `date` that
    // does not know `%s` prints it literally. Neither is a present to count
    // ages back from.
    for clock in ["now\t0\n", "now\t%s\n", "now\t\n"] {
        let stdout = format!("{clock}zellij\ta [Created 10s ago] \n");
        let sessions = parse_list(&stdout, 99);
        assert_eq!(sessions[0].created_unix, Some(89), "clock line {clock:?}");
    }
    // A clock of 1 is still the target's clock.
    let sessions = parse_list("now\t1\nzellij\ta [Created 10s ago] \n", 99);
    assert_eq!(sessions[0].created_unix, Some(0));
}

#[test]
fn a_client_count_padded_by_wc_still_counts() {
    // BSD and macOS `wc -l` right-align the count in a padded field.
    let stdout = "now\t100\n\
                  zellij\tbusy [Created 5s ago] \n\
                  zellij-clients\t       2\tbusy\n";
    let sessions = parse_list(stdout, 0);
    assert!(sessions[0].attached);
}

#[test]
fn malformed_lines_are_skipped_without_losing_the_good_ones() {
    let stdout = "now\t100\n\
                  tmux\t50\t0\n\
                  tmux\t50\t0\t1\t\n\
                  tmux\t60\t1\t2\tgood\n\
                  zellij\tNo active zellij sessions found.\n\
                  zellij\t [Created 5s ago] \n\
                  zellij\there [Created 5s ago] (current)\n\
                  zellij\tquiet [Created 5s ago] \n\
                  zellij-clients\t1\n\
                  zellij-clients\t1\tquiet\textra\n\
                  zellij-clients\tmany\there\n\
                  zellij-clients\t3\tnobody-listed\n\
                  garbage\n";
    let sessions = parse_list(stdout, 0);
    let names: Vec<_> = sessions.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["here", "quiet", "good"]);
    // An unreadable count is not a count of zero: `(current)` stands.
    assert!(sessions[0].attached);
    // The client line's name is the rest of the line, not its first field, so
    // it names no listed session here.
    assert!(!sessions[1].attached);
    assert!(sessions[2].attached);
    assert_eq!(sessions[2].windows, Some(2));
}

#[test]
fn a_peek_never_attaches_and_never_moves_anybody_s_focus() {
    // The whole reason this verb is safe for an agent to call. `-p` prints;
    // `dump-screen` writes a file. Neither joins the session, and neither
    // sends it a key.
    let tmux = peek_script(Backend::Tmux, "work", 50);
    assert!(tmux.contains("capture-pane -p"), "{tmux}");
    assert!(!tmux.contains("attach"), "{tmux}");
    assert!(!tmux.contains("send-keys"), "{tmux}");

    let zellij = peek_script(Backend::Zellij, "work", 50);
    assert!(zellij.contains("action dump-screen"), "{zellij}");
    assert!(!zellij.contains("attach"), "{zellij}");
    assert!(!zellij.contains("write-chars"), "{zellij}");
    // The private scratch files hold whatever the person was looking at.
    assert!(zellij.contains("umask 077"), "{zellij}");
    assert!(zellij.contains("rm -f"), "{zellij}");
    assert!(zellij.contains("rmdir"), "{zellij}");
}

#[test]
fn a_peek_speaks_both_zellij_spellings_of_dump_screen() {
    // 0.45 takes `--path`, 0.42 takes the positional, and each rejects the
    // other's. A fleet has both versions on it, so the script carries both
    // and lets the older one answer only when the newer one is not there.
    let zellij = peek_script(Backend::Zellij, "work", 50);
    assert!(zellij.contains("dump-screen --path \"$SD_T\""), "{zellij}");
    assert!(zellij.contains("dump-screen \"$SD_T\""), "{zellij}");
    // Newest first: the positional is the spelling on its way out.
    let new = zellij.find("--path \"$SD_T\"").expect("the 0.45 spelling");
    let old = zellij
        .find("dump-screen \"$SD_T\"")
        .expect("the 0.42 spelling");
    assert!(new < old, "the 0.45 spelling is tried first:\n{zellij}");
}

#[test]
fn a_dash_led_zellij_name_is_bound_to_its_option_in_a_peek() {
    // Attach refuses such a name, since zellij reads a bare `-work` as an
    // option. A peek can still read the session, because every use of the
    // name is joined to `--session=` and so can only be that option's value.
    let script = peek_script(Backend::Zellij, "-work", 10);
    let uses = script.matches("'-work'").count();
    assert!(uses > 0, "{script}");
    assert_eq!(
        script.matches("--session='-work'").count(),
        uses,
        "{script}"
    );
}

#[test]
fn a_session_name_is_quoted_and_never_interpolated() {
    // Names reach here from agents and from HTTP requests.
    let script = peek_script(Backend::Tmux, "work; rm -rf ~", 10);
    assert!(script.contains(r"-t '=work; rm -rf ~:'"), "{script}");
    let script = peek_script(Backend::Zellij, "it's", 10);
    assert!(script.contains(r"'it'\''s'"), "{script}");
}

#[test]
fn every_generated_script_parses_as_posix_sh() {
    use std::io::Write as _;
    use std::process::{Command, Stdio};

    let parses = |script: &str| {
        let mut child = Command::new("sh")
            .arg("-n")
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        if !out.status.success() {
            eprintln!(
                "{}\n--- script ---\n{script}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        out.status.success()
    };
    assert!(parses(&list_script()));
    assert!(parses(&peek_script(Backend::Tmux, "a", 10)));
    assert!(parses(&peek_script(Backend::Tmux, "$0", 10)));
    assert!(parses(&peek_script(Backend::Zellij, "a", 10)));
}

#[test]
fn a_target_needs_both_halves() {
    assert_eq!(split_target("edge/work").unwrap(), ("edge", "work"));
    // First slash: a host name has none, a session name might.
    assert_eq!(split_target("edge/a/b").unwrap(), ("edge", "a/b"));
    assert!(split_target("edge").is_err());
    assert!(split_target("/work").is_err());
    assert!(split_target("edge/").is_err());
}

#[test]
fn the_attach_line_is_the_one_a_person_would_have_typed() {
    // The remote command is one argv element: ssh joins every word after
    // the address with spaces and the login shell splits them again, so
    // only a single pre-quoted word says exactly what was meant.
    assert_eq!(
        attach_command(Backend::Zellij, "edge", "work", None).unwrap(),
        vec!["ssh", "-t", "--", "edge", "zellij attach 'work'"]
    );
    // tmux spells its target with a flag; getting this wrong prints a line
    // that looks right and does not work. The `=` asks tmux for an exact
    // session name rather than a prefix or a pattern.
    assert_eq!(
        attach_command(Backend::Tmux, "queue1", "run", None).unwrap(),
        vec!["ssh", "-t", "--", "queue1", "tmux attach -t '=run'"]
    );
}

#[test]
fn a_login_name_reaches_the_printed_command() {
    // spacedeck connects as `defaults.user` when ssh_config names none. A
    // printed `ssh -t <addr>` logs in as whoever runs it, which on a fleet
    // where those differ is a different account — and the sessions just
    // listed live in the first one's $HOME.
    assert_eq!(
        attach_command(Backend::Tmux, "queue1", "run", Some("alice")).unwrap(),
        vec![
            "ssh",
            "-t",
            "-l",
            "alice",
            "--",
            "queue1",
            "tmux attach -t '=run'"
        ]
    );
}

/// Session names that each break a naive join in at least one shell.
///
/// The first six are the cases. The backslash variants are the ones
/// that separate fish from POSIX: fish honours `\\` and `\'` inside single
/// quotes, so `'a\\b'` is `a\b` there and a trailing backslash would
/// escape the closing quote.
const HOSTILE_NAMES: &[&str] = &[
    "plain",
    "my run",
    "x;echo INJECTED",
    "a'b",
    "$HOME",
    r"back\slash",
    r"trail\",
    r"a\\b",
    r"a\'b",
    "'",
    "q\"uote",
    "$(echo INJECTED)",
    "`echo INJECTED`",
    "~root",
    "*",
    "{a,b}",
    "x|echo INJECTED&",
    "%self",
    "!!",
    "-c",
    "--help",
    "=ls",
];

/// Shells present on this machine that an attach line must survive, each
/// with the flags that make it run one string without reading rc files.
fn shells_under_test() -> Vec<(&'static str, &'static [&'static str])> {
    let candidates: &[(&str, &[&str])] = &[
        ("sh", &["-c"]),
        ("dash", &["-c"]),
        ("bash", &["--norc", "--noprofile", "-c"]),
        ("zsh", &["-f", "-c"]),
        ("fish", &["--no-config", "-c"]),
    ];
    let found: Vec<_> = candidates
        .iter()
        .copied()
        .filter(|(shell, _)| {
            std::process::Command::new("sh")
                .args(["-c", &format!("command -v {shell}")])
                .output()
                .is_ok_and(|out| out.status.success())
        })
        .collect();
    assert!(
        found.iter().any(|(shell, _)| *shell == "sh"),
        "sh is required to test the attach line"
    );
    eprintln!(
        "attach quoting verified under: {:?}",
        found.iter().map(|(shell, _)| *shell).collect::<Vec<_>>()
    );
    found
}

/// A private directory holding stub `tmux`, `zellij` and `ssh` programs
/// that print their argv NUL-separated and nothing else.
fn stub_bin() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-attach-stub-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir(&dir).unwrap();
    for program in ["tmux", "zellij", "ssh"] {
        let path = dir.join(program);
        crate::test_exec::install_executable(&path, "#!/bin/sh\nprintf '%s\\0' \"$@\"\n");
    }
    dir
}

/// Runs `line` the way `shell -c` would and returns the stub's stdout.
fn run_through(shell: &str, flags: &[&str], line: &str, bin: &std::path::Path) -> Vec<u8> {
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out = std::process::Command::new(shell)
        .args(flags)
        .arg(line)
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{shell} failed on {line:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

fn nul_joined<S: AsRef<str>>(words: &[S]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for word in words {
        bytes.extend_from_slice(word.as_ref().as_bytes());
        bytes.push(0);
    }
    bytes
}

/// A private tmux server and all of the state directories its process can
/// consult. Dropping it kills the scratch server before removing its root,
/// including when an assertion aborts the test early.
struct TmuxScratch {
    dir: std::path::PathBuf,
    home: std::path::PathBuf,
    xdg_config: std::path::PathBuf,
    xdg_cache: std::path::PathBuf,
    xdg_state: std::path::PathBuf,
    tmp: std::path::PathBuf,
    socket: std::path::PathBuf,
    tmux: String,
}

impl TmuxScratch {
    fn new(tmux: &str) -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-session-tmux-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let home = dir.join("home");
        let xdg_config = dir.join("xdg-config");
        let xdg_cache = dir.join("xdg-cache");
        let xdg_state = dir.join("xdg-state");
        let tmp = dir.join("tmp");
        for path in [&home, &xdg_config, &xdg_cache, &xdg_state, &tmp] {
            std::fs::create_dir(path).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        Self {
            socket: dir.join("sock"),
            dir,
            home,
            xdg_config,
            xdg_cache,
            xdg_state,
            tmp,
            tmux: tmux.to_owned(),
        }
    }

    fn command(&self) -> std::process::Command {
        let mut command = std::process::Command::new(&self.tmux);
        command
            .arg("-f")
            .arg("/dev/null")
            .arg("-S")
            .arg(&self.socket)
            .env_remove("TMUX")
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.xdg_config)
            .env("XDG_CACHE_HOME", &self.xdg_cache)
            .env("XDG_STATE_HOME", &self.xdg_state)
            .env("TMPDIR", &self.tmp);
        command
    }

    fn private_env(&self, command: &mut std::process::Command) {
        command
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.xdg_config)
            .env("XDG_CACHE_HOME", &self.xdg_cache)
            .env("XDG_STATE_HOME", &self.xdg_state)
            .env("TMPDIR", &self.tmp)
            .env_remove("TMUX");
    }

    fn run(&self, args: &[&str]) -> std::process::Output {
        self.command().args(args).output().unwrap()
    }
}

impl Drop for TmuxScratch {
    fn drop(&mut self) {
        let _ = self.command().arg("kill-server").output();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn the_remote_multiplexer_receives_the_session_name_and_nothing_else() {
    // What ssh does with the words after the address: join them with
    // spaces and hand the string to the login shell's `-c`.
    let bin = stub_bin();
    for (shell, flags) in shells_under_test() {
        for &name in HOSTILE_NAMES {
            for backend in [Backend::Tmux, Backend::Zellij] {
                if backend == Backend::Zellij && name.starts_with('-') {
                    continue;
                }
                let argv = attach_command(backend, "edge", name, Some("alice")).unwrap();
                let address = argv.iter().position(|word| word == "--").unwrap() + 1;
                assert_eq!(argv[address], "edge");
                let remote = argv[address + 1..].join(" ");
                let target = format!("={name}");
                let expected: Vec<&str> = match backend {
                    Backend::Tmux => vec!["attach", "-t", &target],
                    Backend::Zellij => vec!["attach", name],
                };
                assert_eq!(
                    run_through(shell, flags, &remote, &bin),
                    nul_joined(&expected),
                    "{shell} -c {remote:?} did not attach to exactly {name:?}"
                );
            }
        }
    }
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn a_numeric_tmux_name_lookup_survives_supported_shells() {
    // The lookup is itself part of the remote command, so it must survive
    // the same login-shell reparse as an ordinary quoted name. The stub
    // gives `$0` the unrelated ID `$9`; the command must hand that ID to
    // tmux after matching the literal name.
    let bin = stub_bin();
    let tmux = bin.join("tmux");
    crate::test_exec::install_executable(
        &tmux,
        "#!/bin/sh\nif [ \"$1\" = list-sessions ]; then printf '%s\\n' '$9|$0'; exit 0; fi\nif [ \"$1\" = attach ]; then printf '%s\\0' \"$@\"; exit 0; fi\nexit 97\n",
    );

    for (shell, flags) in shells_under_test() {
        let argv = attach_command(Backend::Tmux, "edge", "$0", Some("alice")).unwrap();
        let address = argv.iter().position(|word| word == "--").unwrap() + 1;
        let remote = argv[address + 1..].join(" ");
        assert_eq!(
            run_through(shell, flags, &remote, &bin),
            nul_joined(&["attach", "-t", "=$9"]),
            "{shell} -c {remote:?} did not resolve the literal $0 name"
        );
        let line = attach_display(&argv);
        assert_eq!(
            run_through(shell, flags, &line, &bin),
            nul_joined(&argv[1..]),
            "{shell} -c {line:?} did not preserve the dynamic remote command"
        );
    }
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn a_numeric_tmux_attach_uses_one_lookup_before_handoff() {
    // A rename between two independent lookups must not turn the final
    // target into an empty or current-session target. The stub exposes the
    // literal name once, then exposes no sessions; one captured ID still
    // reaches attach exactly.
    use std::os::unix::fs::PermissionsExt as _;

    let bin = stub_bin();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
    let state = bin.join("lookup-used");
    let tmux = bin.join("tmux");
    let state = crate::render::sh_quote(&state.display().to_string());
    crate::test_exec::install_executable(
        &tmux,
        format!(
            "#!/bin/sh\nif [ \"$1\" = list-sessions ]; then if [ -e {state} ]; then exit 0; fi; : > {state}; printf '%s\\n' '$9|$0'; exit 0; fi\nif [ \"$1\" = attach ]; then printf '%s\\0' \"$@\"; exit 0; fi\nexit 97\n"
        ),
    );

    let argv = attach_command(Backend::Tmux, "edge", "$0", None).unwrap();
    let address = argv.iter().position(|word| word == "--").unwrap() + 1;
    let remote = argv[address + 1..].join(" ");
    assert_eq!(
        run_through("sh", &["-c"], &remote, &bin),
        nul_joined(&["attach", "-t", "=$9"])
    );
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn the_printed_attach_line_pastes_as_the_same_argv() {
    // The text face prints the argv for a person to paste into whatever
    // shell they are sitting in, which is not necessarily sh.
    let bin = stub_bin();
    for (shell, flags) in shells_under_test() {
        for &name in HOSTILE_NAMES {
            let argv = attach_command(Backend::Tmux, "edge", name, Some("alice")).unwrap();
            let line = attach_display(&argv);
            assert_eq!(
                run_through(shell, flags, &line, &bin),
                nul_joined(&argv[1..]),
                "{shell} -c {line:?} did not reproduce {argv:?}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn a_tmux_attach_target_names_exactly_one_session() {
    // A bare `-t my` is a prefix match in tmux, `-t =foo` strips the `=`
    // and asks for `foo`, and a pattern character is a pattern: the target
    // the attach line hands tmux has to be the exact-match form. Checked
    // against the real tmux on this machine, on a private socket in a
    // scratch directory so no server the operator runs is ever touched.
    let Ok(found) = std::process::Command::new("sh")
        .args(["-c", "command -v tmux"])
        .output()
    else {
        return;
    };
    let tmux = String::from_utf8_lossy(&found.stdout).trim().to_owned();
    if !found.status.success() || tmux.is_empty() {
        eprintln!("tmux is not installed; exact-target check skipped");
        return;
    }
    let scratch = TmuxScratch::new(&tmux);
    let socket = &scratch.socket;
    let server = |args: &[&str]| scratch.run(args);
    // `mysession` is the prefix trap; `=foo` is the name tmux would read
    // as an exact match for `foo`; `fo*` would be a pattern for `foo`.
    // The literal `$0` is created after the first session, so it cannot be
    // the server's `$0` session id. `$999` is absent but must not fall
    // back to the session whose id is `$0`.
    for name in ["mysession", "=foo", "foo", "a run", "$0"] {
        let made = server(&["new-session", "-d", "-s", name]);
        assert!(
            made.status.success(),
            "tmux new-session {name:?}: {}",
            String::from_utf8_lossy(&made.stderr)
        );
    }

    // A stub `tmux` that turns `attach -t <target>` into a read of which
    // session that target resolves to, on the private socket only.
    let bin = scratch.dir.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let stub = bin.join("tmux");
    crate::test_exec::install_executable(
        &stub,
        format!(
            "#!/bin/sh\nif [ \"$1\" = attach ]; then shift; exec {} -S {} list-windows \"$@\" -F '#{{session_name}}'; fi\nexec {} -S {} \"$@\"\n",
            crate::render::sh_quote(&tmux),
            crate::render::sh_quote(&socket.display().to_string()),
            crate::render::sh_quote(&tmux),
            crate::render::sh_quote(&socket.display().to_string()),
        ),
    );
    let resolve = |name: &str| {
        let argv = attach_command(Backend::Tmux, "edge", name, None).unwrap();
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut command = std::process::Command::new("sh");
        command.args(["-c", argv.last().unwrap()]).env("PATH", path);
        scratch.private_env(&mut command);
        let out = command.output().unwrap();
        if name == "$999" {
            assert!(!out.status.success());
            assert!(
                String::from_utf8_lossy(&out.stderr).contains(name),
                "missing attach target error omitted {name:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };

    let outcomes = [
        ("my", resolve("my")),
        ("mysession", resolve("mysession")),
        ("=foo", resolve("=foo")),
        ("foo", resolve("foo")),
        ("fo*", resolve("fo*")),
        ("a run", resolve("a run")),
        ("$0", resolve("$0")),
        ("$999", resolve("$999")),
    ];
    assert_eq!(
        outcomes,
        [
            ("my", None),
            ("mysession", Some("mysession".to_owned())),
            ("=foo", Some("=foo".to_owned())),
            ("foo", Some("foo".to_owned())),
            ("fo*", None),
            ("a run", Some("a run".to_owned())),
            ("$0", Some("$0".to_owned())),
            ("$999", None),
        ]
    );
}

#[test]
fn a_tmux_peek_reads_exactly_the_named_session() {
    // `capture-pane -t my` is a prefix match that reads `mysession`'s
    // pane, and a bare `=name` is not accepted as a pane target at all
    // (`can't find pane`) — only `=name:` asks for exactly that session's
    // active pane. Checked against the real tmux on a private socket in a
    // scratch directory, with no config file, so no server or setting the
    // operator has is touched.
    let Ok(found) = std::process::Command::new("sh")
        .args(["-c", "command -v tmux && command -v base64"])
        .output()
    else {
        return;
    };
    let tmux = String::from_utf8_lossy(&found.stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .to_owned();
    if !found.status.success() || tmux.is_empty() {
        eprintln!("tmux or base64 is not installed; exact peek target check skipped");
        return;
    }
    let scratch = TmuxScratch::new(&tmux);
    let socket = &scratch.socket;
    let server = |args: &[&str]| {
        let mut command = scratch.command();
        command.env("SHELL", "/bin/sh");
        command.args(args).output().unwrap()
    };
    // `mysession` is the prefix trap for `my`, and `other` has a window
    // named `my` for a target that falls back to window names.
    for (name, window, mark) in [
        ("mysession", "w", "MYSESSION"),
        ("other", "my", "OTHERWINDOW"),
        ("=foo", "w", "EQFOO"),
        ("foo", "w", "FOO"),
        ("a run", "w", "ARUN"),
        ("$0", "w", "DOLLAR0"),
    ] {
        let command = format!("printf {mark}; exec sleep 600");
        let made = server(&["new-session", "-d", "-s", name, "-n", window, &command]);
        assert!(
            made.status.success(),
            "tmux new-session {name:?}: {}",
            String::from_utf8_lossy(&made.stderr)
        );
    }

    let bin = scratch.dir.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let stub = bin.join("tmux");
    crate::test_exec::install_executable(
        &stub,
        format!(
            "#!/bin/sh\nexec {} -f /dev/null -S {} \"$@\"\n",
            crate::render::sh_quote(&tmux),
            crate::render::sh_quote(&socket.display().to_string()),
        ),
    );
    let peek = |name: &str| {
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut command = std::process::Command::new("sh");
        command
            .args(["-c", &peek_script(Backend::Tmux, name, 1000)])
            .env("PATH", path);
        scratch.private_env(&mut command);
        let out = command.output().unwrap();
        if !out.status.success() {
            if name == "$999" || name == "my" {
                assert!(
                    String::from_utf8_lossy(&out.stderr).contains(name),
                    "missing peek target error omitted {name:?}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            return None;
        }
        let pane = parse_peek(&String::from_utf8_lossy(&out.stdout), "here").unwrap();
        Some(String::from_utf8_lossy(&pane).trim().to_owned())
    };
    // The panes print asynchronously; wait until the last one has.
    for _ in 0..50 {
        if peek("a run") == Some("ARUN".to_owned()) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    let outcomes =
        ["my", "mysession", "=foo", "foo", "a run", "$0", "$999"].map(|name| (name, peek(name)));
    assert_eq!(
        outcomes,
        [
            // No session is named exactly `my`. The read fails rather than
            // passing off a failed capture as an empty pane.
            ("my", None),
            ("mysession", Some("MYSESSION".to_owned())),
            ("=foo", Some("EQFOO".to_owned())),
            ("foo", Some("FOO".to_owned())),
            ("a run", Some("ARUN".to_owned())),
            ("$0", Some("DOLLAR0".to_owned())),
            ("$999", None),
        ]
    );
}

#[test]
fn a_tmux_listing_preserves_fields_under_a_non_utf8_locale() {
    let found = std::process::Command::new("sh")
        .args(["-c", "command -v tmux"])
        .output()
        .expect("spawn shell for tmux locale listing check");
    let tmux = String::from_utf8_lossy(&found.stdout).trim().to_owned();
    if !found.status.success() || tmux.is_empty() {
        eprintln!("tmux is not installed; locale listing check skipped");
        return;
    }
    let scratch = TmuxScratch::new(&tmux);
    for name in ["ascii-session", "literal = café"] {
        let made = scratch.run(&["new-session", "-d", "-s", name]);
        assert!(
            made.status.success(),
            "tmux new-session {name:?}: {}",
            String::from_utf8_lossy(&made.stderr)
        );
    }

    // Run the actual generated listing through a private tmux socket. The
    // zellij stub keeps another installed backend from adding unrelated
    // rows to this tmux-only regression.
    let bin = scratch.dir.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let tmux_stub = bin.join("tmux");
    crate::test_exec::install_executable(
        &tmux_stub,
        format!(
            "#!/bin/sh\nexec {} -f /dev/null -S {} \"$@\"\n",
            crate::render::sh_quote(&tmux),
            crate::render::sh_quote(&scratch.socket.display().to_string()),
        ),
    );
    let zellij_stub = bin.join("zellij");
    crate::test_exec::install_executable(&zellij_stub, "#!/bin/sh\nexit 127\n");

    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut command = std::process::Command::new("sh");
    command
        .args(["-c", &list_script()])
        .env("PATH", path)
        .env("LC_ALL", "C")
        .env("LANG", "C");
    scratch.private_env(&mut command);
    let out = command.output().unwrap();
    assert!(
        out.status.success(),
        "list script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let stdout = String::from_utf8(out.stdout).unwrap();
    let sessions = parse_list(&stdout, 0);
    let names: Vec<_> = sessions
        .iter()
        .map(|session| session.name.as_str())
        .collect();
    assert_eq!(
        names,
        ["ascii-session", "literal = café"],
        "listing: {stdout:?}"
    );
    assert!(sessions.iter().all(|session| {
        session.backend == Backend::Tmux
            && session.created_unix.is_some()
            && session.windows == Some(1)
            && !session.attached
    }));
}

#[test]
fn a_name_with_a_control_character_is_refused() {
    assert!(check_name("work").is_ok());
    assert!(check_name("").is_err());
    assert!(check_name("a\nb").is_err());
}

#[test]
fn empty_and_control_names_have_distinct_errors() {
    let empty = check_name("").unwrap_err().to_string();
    let control = check_name("a\nb").unwrap_err().to_string();
    assert!(empty.contains("must not be empty"), "{empty}");
    assert!(control.contains("control character"), "{control}");
}

#[test]
fn zellij_attach_refuses_option_like_names_but_tmux_accepts_them() {
    for name in ["-c", "--help"] {
        assert!(matches!(
            attach_command(Backend::Zellij, "edge", name, None),
            Err(SessionError::ZellijOptionLikeName { name: found }) if found == name
        ));
        assert!(attach_command(Backend::Tmux, "edge", name, None).is_ok());
    }
    assert!(check_name("-c").is_ok());
}

#[test]
fn a_pane_survives_the_round_trip_as_bytes() {
    use base64::Engine as _;

    // A pane is escape sequences and box drawing, not text.
    let pane = b"\x1b[1mheader\x1b[0m\n\xe2\x94\x82 body \xe2\x94\x82\n";
    let encoded = base64::engine::general_purpose::STANDARD.encode(pane);
    assert_eq!(
        parse_peek(&format!("data={encoded}\n"), "edge").unwrap(),
        pane
    );
    assert!(parse_peek("nothing here\n", "edge").is_err());
}
