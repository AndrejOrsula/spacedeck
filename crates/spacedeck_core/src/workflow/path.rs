use crate::render;

use super::WorkflowError;

/// Renders the unguarded remote command used by a sync push to create the
/// destination's missing parents before rsync starts.
///
/// The final destination component is deliberately absent from `mkdir -p`;
/// rsync remains responsible for its file-versus-directory and trailing-slash
/// semantics. Only bare `~` and `~/...` are expanded against the target home.
/// The command is model-only and therefore available to the WASM-clean sync
/// planner as well as the native workflow guard.
///
/// # Errors
/// Empty, NUL-containing and named-user tilde paths are refused.
pub fn rsync_path_for_directory_command(destination: &str) -> Result<String, WorkflowError> {
    let prepare = rsync_parent_prepare(destination)?;
    // Rsync appends its server argv after this command. Supplying an explicit
    // `$0` keeps the first server argument intact without asking the login
    // shell to expand a second `"$@"`; the inner POSIX shell receives all
    // appended rsync arguments directly.
    Ok(format!(
        "sh -c {} spacedeck-rsync",
        render::sh_quote(&prepare)
    ))
}

#[cfg(feature = "system")]
pub(super) fn rsync_parent_payload(
    destination: &str,
    argv0: &str,
) -> Result<String, WorkflowError> {
    let prepare = rsync_parent_prepare(destination)?;
    Ok(format!(
        "sh -c {} {argv0} \"$@\"",
        render::sh_quote(&prepare)
    ))
}

fn rsync_parent_prepare(destination: &str) -> Result<String, WorkflowError> {
    let parent = rsync_parent_path(destination)?;
    let prepare = format!(
        "set -eu\nparent={}\ncase \"$parent\" in\n'~') parent=\"$HOME\" ;;\n'~/'*) parent=\"$HOME/${{parent#\\~/}}\" ;;\nesac\nmkdir -p -- \"$parent\"\nexec rsync \"$@\"",
        render::sh_quote(parent)
    );
    Ok(prepare)
}

/// Renders the local equivalent used inside a target-owned workflow guard.
///
/// The command receives the complete rsync argv after its shell `$0` marker,
/// so the parent is created only once the guard has validated the lease.
#[cfg(feature = "system")]
pub(super) fn local_rsync_parent_prepare(destination: &str) -> Result<String, WorkflowError> {
    let parent = rsync_parent_path(destination)?;
    let prepare = format!(
        "set -eu\nparent={}\ncase \"$parent\" in\n'~') parent=\"$HOME\" ;;\n'~/'*) parent=\"$HOME/${{parent#\\~/}}\" ;;\nesac\nmkdir -p -- \"$parent\"\nexec \"$@\"",
        render::sh_quote(parent)
    );
    Ok(prepare)
}

fn rsync_parent_path(destination: &str) -> Result<&str, WorkflowError> {
    if destination.is_empty()
        || destination.contains('\0')
        || (destination.starts_with('~') && destination != "~" && !destination.starts_with("~/"))
    {
        return Err(WorkflowError::Invalid(
            "directory destination must be non-empty, contain no NUL, and use only ~ or ~/ home expansion"
                .into(),
        ));
    }
    // Derive a POSIX parent without shell command substitution, which strips
    // trailing newlines. Leave destination creation to rsync so its source
    // trailing-slash rules remain unchanged.
    Ok(destination
        .trim_end_matches('/')
        .rsplit_once('/')
        .map_or(
            ".",
            |(parent, _)| if parent.is_empty() { "/" } else { parent },
        ))
}
