//! `ProxyCommand` as the stream an SSH session runs over.
//!
//! OpenSSH hands a `ProxyCommand` to the user's shell. spacedeck never does.
//! The command is split into words here, anything a shell would have
//! interpreted is refused rather than passed on as text, and the first word
//! must be an absolute path the operator listed under `[ssh] proxy_commands`.
//!
//! The child's standard input and output carry the SSH session. A supervisor
//! task owns the child until it has been reaped. It ends the child when the
//! stream closes or the connection gives up, and keeps a bounded prefix of
//! its standard error for the failure message.

use std::collections::HashMap;
use std::io;
use std::mem;
use std::path::Path;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::future;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
#[cfg(all(
    unix,
    not(any(
        target_os = "cygwin",
        target_os = "horizon",
        target_os = "openbsd",
        target_os = "redox",
        target_os = "wasi"
    ))
))]
use tokio::signal::unix::{self, Signal, SignalKind};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time;

/// How much of the command's standard error is kept for a failure message.
pub(super) const STDERR_KEEP_BYTES: usize = 4096;

/// How long a command may take to exit by itself once its stream has closed.
pub(super) const EXIT_GRACE: Duration = Duration::from_millis(250);

/// How long the standard error of a finished command is read for.
///
/// A grandchild can hold the pipe open after the command itself is gone.
const STDERR_SETTLE: Duration = Duration::from_millis(250);

/// How long a failed connection waits for a killed command to be reaped.
pub(super) const REAP_WAIT: Duration = Duration::from_secs(2);

/// The longest standard-error excerpt a failure message carries.
const EXCERPT_MAX_CHARS: usize = 400;

struct ActiveProxy {
    stop: Arc<Notify>,
    reaped: watch::Receiver<bool>,
}

static NEXT_PROXY_ID: AtomicU64 = AtomicU64::new(1);
static ACTIVE_PROXIES: LazyLock<Mutex<HashMap<u64, ActiveProxy>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct UnregisterProxy(u64);

impl Drop for UnregisterProxy {
    fn drop(&mut self) {
        ACTIVE_PROXIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

pub(crate) async fn stop_all_active() {
    let deadline = Instant::now() + REAP_WAIT;
    loop {
        let active: Vec<(Arc<Notify>, watch::Receiver<bool>)> = ACTIVE_PROXIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .map(|proxy| (Arc::clone(&proxy.stop), proxy.reaped.clone()))
            .collect();
        if active.is_empty() {
            return;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return;
        };
        for (stop, _) in &active {
            stop.notify_one();
        }
        let wait_all = future::join_all(active.into_iter().map(|(_, mut reaped)| async move {
            let _ = reaped.wait_for(|done| *done).await;
        }));
        if time::timeout(remaining, wait_all).await.is_err() {
            return;
        }
    }
}

/// The values a `ProxyCommand` may refer to.
#[derive(Debug, Clone, Copy)]
pub(super) struct TokenValues<'a> {
    /// `%h`: the name or address to connect to.
    pub(super) hostname: &'a str,
    /// `%p`: the port.
    pub(super) port: u16,
    /// `%r`: the login user.
    pub(super) user: &'a str,
    /// `%n`: the alias as the inventory wrote it.
    pub(super) alias: &'a str,
}

/// Splits a `ProxyCommand` into words the way a POSIX shell would.
///
/// Quotes and backslashes group and escape as they do in `sh`. Everything
/// else a shell acts on (expansions, substitutions, operators, redirections,
/// globs, comments) is refused: without a shell those would reach the program
/// as literal arguments and mean something else.
///
/// # Errors
///
/// A sentence fragment naming the first thing that needs a shell.
pub(super) fn split_words(command: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut started = false;
    let mut characters = command.chars();
    while let Some(character) = characters.next() {
        match character {
            ' ' | '\t' => {
                if started {
                    words.push(mem::take(&mut current));
                    started = false;
                }
            }
            '\'' => {
                started = true;
                loop {
                    match characters.next() {
                        Some('\'') => break,
                        Some(quoted) => current.push(quoted),
                        None => return Err("a single quote is not closed".to_owned()),
                    }
                }
            }
            '"' => {
                started = true;
                read_double_quoted(&mut characters, &mut current)?;
            }
            '\\' => {
                let Some(escaped) = characters.next() else {
                    return Err("a trailing backslash escapes nothing".to_owned());
                };
                current.push(escaped);
                started = true;
            }
            '#' | '~' if !started => return Err(needs_a_shell(character)),
            '$' | '`' | '|' | '&' | ';' | '<' | '>' | '(' | ')' | '{' | '}' | '*' | '?' | '[' => {
                return Err(needs_a_shell(character));
            }
            other if other.is_control() => {
                return Err("it contains a control character".to_owned());
            }
            other => {
                current.push(other);
                started = true;
            }
        }
    }
    if started {
        words.push(current);
    }
    if words.is_empty() {
        return Err("it names no program".to_owned());
    }
    Ok(words)
}

/// Reads the rest of a double-quoted span into `current`.
fn read_double_quoted(
    characters: &mut impl Iterator<Item = char>,
    current: &mut String,
) -> Result<(), String> {
    loop {
        match characters.next() {
            Some('"') => return Ok(()),
            Some('\\') => match characters.next() {
                Some(escaped @ ('$' | '`' | '"' | '\\')) => current.push(escaped),
                Some(other) => {
                    current.push('\\');
                    current.push(other);
                }
                None => return Err("a double quote is not closed".to_owned()),
            },
            Some(character @ ('$' | '`')) => return Err(needs_a_shell(character)),
            Some(quoted) => current.push(quoted),
            None => return Err("a double quote is not closed".to_owned()),
        }
    }
}

fn needs_a_shell(character: char) -> String {
    format!(
        "{character:?} is shell syntax, and spacedeck starts the program directly, without a shell"
    )
}

/// Expands `%h`, `%p`, `%r`, `%n` and `%%` in each word, in one pass.
///
/// A substituted value is data: it is never scanned for tokens again, and it
/// is checked before use so that it cannot be read as an option or carry
/// characters a hostname or user never has.
///
/// # Errors
///
/// A sentence fragment naming an unsupported token or a refused value.
pub(super) fn expand_tokens(
    words: &[String],
    values: &TokenValues<'_>,
) -> Result<Vec<String>, String> {
    words.iter().map(|word| expand_word(word, values)).collect()
}

fn expand_word(word: &str, values: &TokenValues<'_>) -> Result<String, String> {
    let mut out = String::with_capacity(word.len());
    let mut characters = word.chars();
    while let Some(character) = characters.next() {
        if character != '%' {
            out.push(character);
            continue;
        }
        match characters.next() {
            Some('%') => out.push('%'),
            Some('h') => out.push_str(checked_hostname("hostname (%h)", values.hostname)?),
            Some('p') => out.push_str(&values.port.to_string()),
            Some('r') => out.push_str(checked_word("user (%r)", values.user)?),
            Some('n') => out.push_str(checked_word("alias (%n)", values.alias)?),
            Some(other) => {
                return Err(format!(
                    "the token %{other} is not supported; a ProxyCommand may use %h, %p, %r, %n \
                     and %%"
                ));
            }
            None => {
                return Err(
                    "a trailing % names no token; write %% for a literal percent sign".to_owned(),
                );
            }
        }
    }
    Ok(out)
}

/// A hostname as it may appear in an argument: a name, an address or an
/// IPv6 literal with an optional zone, and never option-like.
fn checked_hostname<'a>(what: &str, value: &'a str) -> Result<&'a str, String> {
    refuse_option_like(what, value)?;
    let allowed = |character: char| {
        character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_' | ':' | '%')
    };
    if value.chars().all(allowed) {
        Ok(value)
    } else {
        Err(format!(
            "the {what} {value:?} has characters a hostname cannot have, so it is not passed to \
             the command"
        ))
    }
}

/// A user or alias as it may appear in an argument: no whitespace, control
/// or shell characters, and never option-like.
fn checked_word<'a>(what: &str, value: &'a str) -> Result<&'a str, String> {
    refuse_option_like(what, value)?;
    let refused = |character: char| {
        character.is_whitespace()
            || character.is_control()
            || matches!(
                character,
                '\'' | '"' | '`' | '$' | '\\' | ';' | '&' | '<' | '>' | '|' | '(' | ')' | '{' | '}'
            )
    };
    if value.chars().any(refused) {
        Err(format!(
            "the {what} {value:?} has whitespace or shell characters, so it is not passed to the \
             command"
        ))
    } else {
        Ok(value)
    }
}

fn refuse_option_like(what: &str, value: &str) -> Result<(), String> {
    if value.is_empty() {
        return Err(format!("the {what} is empty"));
    }
    if value.starts_with('-') {
        return Err(format!(
            "the {what} {value:?} begins with '-', which the command would read as an option"
        ));
    }
    Ok(())
}

/// The two ends of a running `ProxyCommand`, as one byte stream.
///
/// Dropping it closes the command's standard input and output, and tells its
/// supervisor to end the command.
pub(super) struct ProxyStream {
    reader: ChildStdout,
    writer: ChildStdin,
    _open: oneshot::Sender<()>,
}

impl AsyncRead for ProxyStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().reader).poll_read(cx, buf)
    }
}

impl AsyncWrite for ProxyStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().writer).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().writer).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().writer).poll_shutdown(cx)
    }
}

/// The task that owns a running `ProxyCommand`, and the way to end it.
///
/// Dropping this leaves the command to its stream: it is ended, and reaped,
/// when the stream closes.
pub(super) struct Supervisor {
    stop: Arc<Notify>,
    reaped: watch::Receiver<bool>,
    task: JoinHandle<Ended>,
}

impl Supervisor {
    pub(super) fn stop_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.stop)
    }

    pub(super) fn reaped_handle(&self) -> watch::Receiver<bool> {
        self.reaped.clone()
    }

    /// How the command ended, once it has: by itself, or because its stream
    /// closed.
    #[cfg(test)]
    pub(super) async fn ended(self) -> Option<Ended> {
        self.task.await.ok()
    }

    /// Ends the command for a connection that failed, and reports how it
    /// ended.
    ///
    /// The command gets `grace` to end by itself, so that one which is
    /// already failing keeps its own exit status and last words. After that
    /// it is killed, whether or not its stream has closed, and reaped.
    /// `None` when even that did not finish in time.
    pub(super) async fn finish(mut self, grace: Duration) -> Option<Ended> {
        if let Ok(ended) = time::timeout(grace, &mut self.task).await {
            return ended.ok();
        }
        self.stop.notify_one();
        time::timeout(REAP_WAIT, self.task).await.ok()?.ok()
    }
}

/// How a `ProxyCommand` ended.
#[derive(Debug)]
pub(super) struct Ended {
    /// The exit status, once the command was reaped.
    pub(super) status: Option<ExitStatus>,
    /// Whether the supervisor's kill is what ended it.
    pub(super) killed: bool,
    /// The kept prefix of its standard error.
    pub(super) stderr: Vec<u8>,
}

impl Ended {
    /// A predicate for a failure message: how the command ended and what it
    /// said, as in "exited with status 1 and said: not logged in".
    ///
    /// `None` when the supervisor stopped a command that said nothing, which
    /// tells the reader nothing the failure itself has not.
    pub(super) fn describe(&self) -> Option<String> {
        let said = excerpt(&self.stderr);
        let ending = match (self.killed, self.status.and_then(|status| status.code())) {
            (true, _) if said.is_empty() => return None,
            (true, _) => "was stopped".to_owned(),
            (false, Some(code)) => format!("exited with status {code}"),
            (false, None) => "ended without an exit status".to_owned(),
        };
        Some(if said.is_empty() {
            ending
        } else {
            format!("{ending} and said: {said}")
        })
    }
}

/// The command's standard error as one bounded line of printable text.
fn excerpt(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let mut line = String::new();
    for part in text.lines().map(str::trim).filter(|part| !part.is_empty()) {
        if !line.is_empty() {
            line.push_str("; ");
        }
        line.extend(part.chars().map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        }));
    }
    if line.chars().count() > EXCERPT_MAX_CHARS {
        line = line.chars().take(EXCERPT_MAX_CHARS).collect();
        line.push('…');
    }
    line
}

/// Starts `argv` with its standard streams piped, and a supervisor for it.
///
/// The stream is the command's standard output and input. The supervisor
/// finishes once the command has been reaped: when the command exits, shortly
/// after the stream is dropped, or when it is told to end the command.
///
/// # Errors
///
/// When `argv` is empty or its program is not an absolute path, and when the
/// program cannot be started.
pub(super) fn spawn(argv: &[String]) -> io::Result<(ProxyStream, Supervisor)> {
    let Some((program, arguments)) = argv.split_first() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the command names no program",
        ));
    };
    // The grant is checked where the target is resolved. This is the last
    // line of the same rule: nothing here ever searches PATH.
    if !Path::new(program).is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the program is not an absolute path",
        ));
    }
    let mut command = Command::new(program);
    command
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // The supervisor is what normally ends the command. This covers the
        // supervisor itself being dropped with its runtime.
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(all(
        unix,
        not(any(
            target_os = "cygwin",
            target_os = "horizon",
            target_os = "openbsd",
            target_os = "redox",
            target_os = "wasi"
        ))
    ))]
    let sigchld = unix::signal(SignalKind::child())?;
    let child = command.spawn()?;
    let pgid = child.id();
    let mut guarded = GuardedChild {
        group_guard: KillProcessGroupOnDrop(pgid),
        child,
    };
    let (Some(writer), Some(reader), Some(stderr)) = (
        guarded.child.stdin.take(),
        guarded.child.stdout.take(),
        guarded.child.stderr.take(),
    ) else {
        // Unreachable with three piped streams; ending the child keeps the
        // refusal from leaving a process behind.
        kill_process_group_pid(pgid);
        guarded.group_guard.disarm();
        let _ = guarded.child.start_kill();
        return Err(io::Error::other("the command's streams are not piped"));
    };
    let (open, closed) = oneshot::channel();
    let (reaped_tx, reaped) = watch::channel(false);
    let stop = Arc::new(Notify::new());
    let proxy_id = NEXT_PROXY_ID.fetch_add(1, Ordering::Relaxed);
    ACTIVE_PROXIES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(
            proxy_id,
            ActiveProxy {
                stop: Arc::clone(&stop),
                reaped: reaped.clone(),
            },
        );
    let unregister = UnregisterProxy(proxy_id);
    let task = tokio::spawn(supervise(
        guarded,
        pgid,
        #[cfg(all(
            unix,
            not(any(
                target_os = "cygwin",
                target_os = "horizon",
                target_os = "openbsd",
                target_os = "redox",
                target_os = "wasi"
            ))
        ))]
        sigchld,
        stderr,
        SuperviseLifecycle {
            closed,
            stop: Arc::clone(&stop),
            reaped: reaped_tx,
            unregister,
        },
    ));
    Ok((
        ProxyStream {
            reader,
            writer,
            _open: open,
        },
        Supervisor { stop, reaped, task },
    ))
}

fn kill_process_group_pid(pgid: Option<u32>) -> bool {
    #[cfg(unix)]
    {
        use rustix::process::{Pid, Signal, kill_process_group};

        if let Some(raw) = pgid
            && let Ok(pid_i32) = i32::try_from(raw)
            && let Some(pid) = Pid::from_raw(pid_i32)
        {
            return kill_process_group(pid, Signal::KILL).is_ok();
        }
        false
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
        false
    }
}

struct KillProcessGroupOnDrop(Option<u32>);

impl KillProcessGroupOnDrop {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for KillProcessGroupOnDrop {
    fn drop(&mut self) {
        kill_process_group_pid(self.0.take());
    }
}

struct GuardedChild {
    group_guard: KillProcessGroupOnDrop,
    child: Child,
}

#[cfg(all(
    unix,
    not(any(
        target_os = "cygwin",
        target_os = "horizon",
        target_os = "openbsd",
        target_os = "redox",
        target_os = "wasi"
    ))
))]
async fn wait_exit_before_reap(
    guarded: &mut GuardedChild,
    pgid: Option<u32>,
    sigchld: &mut Signal,
) -> Option<io::Result<ExitStatus>> {
    use rustix::io::Errno;
    use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

    if let Some(raw) = pgid
        && let Ok(pid_i32) = i32::try_from(raw)
        && let Some(pid) = Pid::from_raw(pid_i32)
    {
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT | WaitIdOptions::NOHANG;
        loop {
            match waitid(WaitId::Pid(pid), options) {
                Ok(Some(_)) => return None,
                Ok(None) => {
                    if sigchld.recv().await.is_none() {
                        break;
                    }
                }
                Err(Errno::INTR) => {}
                Err(_) => break,
            }
        }
    }
    Some(guarded.child.wait().await)
}

#[cfg(not(all(
    unix,
    not(any(
        target_os = "cygwin",
        target_os = "horizon",
        target_os = "openbsd",
        target_os = "redox",
        target_os = "wasi"
    ))
)))]
async fn wait_exit_before_reap(
    guarded: &mut GuardedChild,
    _pgid: Option<u32>,
) -> Option<io::Result<ExitStatus>> {
    Some(guarded.child.wait().await)
}

enum ExitWait {
    ExitedBeforeReap,
    Reaped(io::Result<ExitStatus>),
    Stop,
}

struct SuperviseLifecycle {
    closed: oneshot::Receiver<()>,
    stop: Arc<Notify>,
    reaped: watch::Sender<bool>,
    unregister: UnregisterProxy,
}

/// Owns the command until it has been reaped.
async fn supervise(
    mut guarded: GuardedChild,
    pgid: Option<u32>,
    #[cfg(all(
        unix,
        not(any(
            target_os = "cygwin",
            target_os = "horizon",
            target_os = "openbsd",
            target_os = "redox",
            target_os = "wasi"
        ))
    ))]
    mut sigchld: Signal,
    stderr: ChildStderr,
    lifecycle: SuperviseLifecycle,
) -> Ended {
    let SuperviseLifecycle {
        closed,
        stop,
        reaped,
        unregister,
    } = lifecycle;
    let kept = Arc::new(Mutex::new(Vec::new()));
    let mut capture = tokio::spawn(capture_stderr(stderr, Arc::clone(&kept)));
    #[cfg(all(
        unix,
        not(any(
            target_os = "cygwin",
            target_os = "horizon",
            target_os = "openbsd",
            target_os = "redox",
            target_os = "wasi"
        ))
    ))]
    let exit_wait = tokio::select! {
        // An exit that has already happened is reported as what it was, even
        // when the request to end the command arrives at the same moment.
        biased;
        waited = wait_exit_before_reap(&mut guarded, pgid, &mut sigchld) => match waited {
            None => ExitWait::ExitedBeforeReap,
            Some(status) => ExitWait::Reaped(status),
        },
        () = stop.notified() => ExitWait::Stop,
        // The sender is never used to send: this arm fires when the stream
        // is dropped. A relay normally exits when its input closes.
        _ = closed => tokio::select! {
            biased;
            waited = wait_exit_before_reap(&mut guarded, pgid, &mut sigchld) => match waited {
                None => ExitWait::ExitedBeforeReap,
                Some(status) => ExitWait::Reaped(status),
            },
            () = stop.notified() => ExitWait::Stop,
            () = time::sleep(EXIT_GRACE) => ExitWait::Stop,
        },
    };
    #[cfg(not(all(
        unix,
        not(any(
            target_os = "cygwin",
            target_os = "horizon",
            target_os = "openbsd",
            target_os = "redox",
            target_os = "wasi"
        ))
    )))]
    let exit_wait = tokio::select! {
        biased;
        waited = wait_exit_before_reap(&mut guarded, pgid) => match waited {
            None => ExitWait::ExitedBeforeReap,
            Some(status) => ExitWait::Reaped(status),
        },
        () = stop.notified() => ExitWait::Stop,
        _ = closed => tokio::select! {
            biased;
            waited = wait_exit_before_reap(&mut guarded, pgid) => match waited {
                None => ExitWait::ExitedBeforeReap,
                Some(status) => ExitWait::Reaped(status),
            },
            () = stop.notified() => ExitWait::Stop,
            () = time::sleep(EXIT_GRACE) => ExitWait::Stop,
        },
    };
    let (status, killed) = match exit_wait {
        ExitWait::ExitedBeforeReap => {
            kill_process_group_pid(pgid);
            guarded.group_guard.disarm();
            (guarded.child.wait().await.ok(), false)
        }
        ExitWait::Reaped(status) => {
            guarded.group_guard.disarm();
            (status.ok(), false)
        }
        ExitWait::Stop => {
            let sent = kill_process_group_pid(pgid) | guarded.child.start_kill().is_ok();
            guarded.group_guard.disarm();
            let status = guarded.child.wait().await.ok();
            // A command that had just exited by itself was not killed.
            let by_signal = status.is_some_and(|status| status.code().is_none());
            (status, sent && by_signal)
        }
    };
    let _ = reaped.send(true);
    drop(unregister);
    if time::timeout(STDERR_SETTLE, &mut capture).await.is_err() {
        capture.abort();
        let _ = capture.await;
    }
    let stderr = kept.lock().unwrap_or_else(PoisonError::into_inner).clone();
    Ended {
        status,
        killed,
        stderr,
    }
}

/// Drains the command's standard error so it never blocks on a full pipe,
/// keeping only the first [`STDERR_KEEP_BYTES`].
async fn capture_stderr(mut stderr: ChildStderr, kept: Arc<Mutex<Vec<u8>>>) {
    let mut buffer = [0_u8; 1024];
    loop {
        let Ok(read @ 1..) = stderr.read(&mut buffer).await else {
            return;
        };
        let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
        let room = STDERR_KEEP_BYTES.saturating_sub(kept.len());
        kept.extend_from_slice(&buffer[..read.min(room)]);
    }
}
