use spacedeck::telemetry::HostSample;

/// The processes holding this host's GPUs, as host-detail rows.
///
/// One rendering for both backends: the native one samples the host itself and
/// the remote one reads the server's sample, and a detail pane that described
/// the same processes two ways would be two panes.
///
/// A host with no GPU, or one whose cards are free, contributes nothing —
/// which is what makes this safe to call unconditionally.
#[must_use]
pub fn gpu_process_rows(sample: &HostSample) -> Vec<(String, String)> {
    sample
        .processes
        .iter()
        .map(|process| {
            (
                match process.gpu {
                    Some(index) => format!("gpu {index} pid {}", process.pid),
                    None => format!("gpu ? pid {}", process.pid),
                },
                format!(
                    "{} {} {}",
                    process.user.as_deref().unwrap_or("?"),
                    process
                        .memory_mb
                        .map_or_else(|| "?".to_owned(), |mb| format!("{mb} MiB")),
                    process.command,
                ),
            )
        })
        .collect()
}
