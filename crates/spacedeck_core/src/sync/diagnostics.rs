/// Whether every rsync diagnostic in `stderr` says only that a source is
/// absent.
///
/// rsync reports an absent source root as `link_stat "<path>" failed` (a
/// missing file or directory) or `change_dir "<path>" failed` (a missing
/// directory with a trailing slash), and closes with its generic exit-23
/// summary. Exit 23 is shared with every other partial failure, and one run
/// can have both causes — a missing sibling *and* a file that could not be
/// read — so finding the missing-source line is not enough: every line rsync
/// itself wrote (`rsync:`, `rsync error:`, `rsync warning:`) has to be one of
/// those two shapes, and at least one has to be the missing source. Anything
/// unrecognised, a localized rsync included, keeps the transfer a failure.
///
/// Lines rsync did not write — ssh's known-hosts notices, a login banner — are
/// the transport's, and say nothing about what the transfer found.
#[cfg(any(test, feature = "system"))]
pub(super) fn only_missing_source_diagnostics(stderr: &str) -> bool {
    let mut missing = false;
    for line in stderr.lines().map(str::trim) {
        match rsync_diagnostic(line) {
            // Not rsync's line, or the summary that accompanies any 23.
            None | Some(RsyncDiagnostic::PartialTransferSummary) => {}
            Some(RsyncDiagnostic::MissingSource) => missing = true,
            Some(RsyncDiagnostic::Other) => return false,
        }
    }
    missing
}

/// What one line of rsync's stderr says, for [`only_missing_source_diagnostics`].
#[cfg(any(test, feature = "system"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RsyncDiagnostic {
    /// `rsync: [sender] link_stat|change_dir "<path>" failed: No such file or
    /// directory (2)`.
    MissingSource,
    /// `rsync error: some files/attrs were not transferred ... (code 23) ...`.
    PartialTransferSummary,
    /// Any other rsync diagnostic.
    Other,
}

/// Classifies one trimmed stderr line; `None` when rsync did not write it.
#[cfg(any(test, feature = "system"))]
fn rsync_diagnostic(line: &str) -> Option<RsyncDiagnostic> {
    if let Some(message) = line.strip_prefix("rsync:") {
        // rsync 3.2 tags the role (`[sender]`, `[receiver]`, `[generator]`);
        // earlier releases do not.
        let message = message.trim_start();
        let message = match message.strip_prefix('[') {
            Some(tagged) => tagged.split_once("] ").map_or(message, |(_, rest)| rest),
            None => message,
        };
        // `change_dir#3` is the receiver failing to enter the *destination*,
        // which is why the quote after the name is part of the match.
        let missing = (message.starts_with("link_stat \"") || message.starts_with("change_dir \""))
            && message.ends_with("\" failed: No such file or directory (2)");
        return Some(if missing {
            RsyncDiagnostic::MissingSource
        } else {
            RsyncDiagnostic::Other
        });
    }
    if let Some(message) = line.strip_prefix("rsync error:") {
        let summary = message
            .trim_start()
            .starts_with("some files/attrs were not transferred")
            && message.contains("(code 23)");
        return Some(if summary {
            RsyncDiagnostic::PartialTransferSummary
        } else {
            RsyncDiagnostic::Other
        });
    }
    line.starts_with("rsync warning:")
        .then_some(RsyncDiagnostic::Other)
}
