use std::fmt;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};

static STDOUT_CLOSED: AtomicBool = AtomicBool::new(false);
static STDOUT_FAILED: AtomicBool = AtomicBool::new(false);

pub(crate) fn stdout_stopped() -> bool {
    STDOUT_CLOSED.load(Ordering::Relaxed) || STDOUT_FAILED.load(Ordering::Relaxed)
}

pub(crate) fn stdout_failed() -> bool {
    STDOUT_FAILED.load(Ordering::Relaxed)
}

fn note_stdout_result(result: io::Result<()>) {
    let Err(error) = result else {
        return;
    };
    if error.kind() == io::ErrorKind::BrokenPipe {
        STDOUT_CLOSED.store(true, Ordering::Relaxed);
    } else if !STDOUT_FAILED.swap(true, Ordering::Relaxed) {
        writeln_stderr(format_args!(
            "spacedeck: could not write to stdout: {error}"
        ));
    }
}

pub(crate) fn write_stdout(args: fmt::Arguments<'_>) {
    if stdout_stopped() {
        return;
    }
    let mut out = io::stdout().lock();
    note_stdout_result(out.write_fmt(args));
}

pub(crate) fn write_stdout_flushed(args: fmt::Arguments<'_>) {
    if stdout_stopped() {
        return;
    }
    let mut out = io::stdout().lock();
    note_stdout_result(out.write_fmt(args).and_then(|()| out.flush()));
}

pub(crate) fn writeln_stdout(args: fmt::Arguments<'_>) {
    if stdout_stopped() {
        return;
    }
    let mut out = io::stdout().lock();
    note_stdout_result(writeln!(out, "{args}"));
}

pub(crate) fn write_stdout_bytes(bytes: &[u8]) {
    if stdout_stopped() {
        return;
    }
    let mut out = io::stdout().lock();
    note_stdout_result(out.write_all(bytes));
}

pub(crate) fn write_stdout_bytes_line(bytes: &[u8]) {
    if stdout_stopped() {
        return;
    }
    let mut out = io::stdout().lock();
    note_stdout_result(
        out.write_all(bytes)
            .and_then(|()| out.write_all(b"\n"))
            .and_then(|()| out.flush()),
    );
}

pub(crate) fn writeln_stderr(args: fmt::Arguments<'_>) {
    let mut err = io::stderr().lock();
    let _ = writeln!(err, "{args}");
}

macro_rules! out {
    ($($arg:tt)*) => {
        $crate::stdio::write_stdout(format_args!($($arg)*))
    };
}

macro_rules! outln {
    () => {
        $crate::stdio::writeln_stdout(format_args!(""))
    };
    ($($arg:tt)*) => {
        $crate::stdio::writeln_stdout(format_args!($($arg)*))
    };
}

macro_rules! errln {
    () => {
        $crate::stdio::writeln_stderr(format_args!(""))
    };
    ($($arg:tt)*) => {
        $crate::stdio::writeln_stderr(format_args!($($arg)*))
    };
}
