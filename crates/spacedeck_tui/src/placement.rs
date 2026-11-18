use crate::Placement;
use spacedeck::inventory;
use std::env;

/// Where the cockpit should open a shell, an attach or an editor.
///
/// `auto` resolves here rather than in the state machine, because it is a
/// question about this process's environment: the fleet's shells auto-attach a
/// zellij session on every interactive login, so the cockpit is nearly always
/// *inside* one — and inside a multiplexer, suspending the whole cockpit to
/// hand over the terminal is the wrong default. The multiplexer exists to hold
/// both.
#[must_use]
pub fn resolve_placement(configured: inventory::OpenIn) -> Placement {
    placement_for(configured, env::var_os("ZELLIJ").is_some())
}

/// The decision itself, with the environment as a parameter.
///
/// Split out because the workspace forbids `unsafe` and setting an
/// environment variable is `unsafe` in this edition — so a test that wanted to
/// drive the `$ZELLIJ` case could not. Making the input explicit is a better
/// answer than an exception to that rule.
#[must_use]
pub fn placement_for(configured: inventory::OpenIn, inside_zellij: bool) -> Placement {
    use spacedeck::inventory::OpenIn;
    // A placement that names a pane outside zellij has nothing to ask for one,
    // so it falls back rather than failing: the operator asked to open a shell,
    // and where it lands is the smaller half of that.
    if !inside_zellij {
        return Placement::Suspend;
    }
    match configured {
        OpenIn::Auto | OpenIn::Pane => Placement::Pane,
        OpenIn::Tab => Placement::Tab,
        OpenIn::Floating => Placement::Floating,
        OpenIn::Suspend => Placement::Suspend,
    }
}

/// The argv that puts `inner` where `how` says, as a zellij invocation.
///
/// Every flag here was measured against zellij 0.45.1 rather than recalled.
/// `--close-on-exit` so a finished shell does not leave a dead pane; for an
/// editor, `--in-place --blocking --close-replaced-pane`, which replaces the
/// cockpit's own pane until the editor exits and is what makes "on return"
/// mean anything.
#[must_use]
pub fn placed_argv(inner: &[String], how: Placement, label: &str) -> Vec<String> {
    let mut argv: Vec<String> = match how {
        Placement::Suspend => return inner.to_vec(),
        Placement::Pane => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
            "--direction".to_owned(),
            "right".to_owned(),
        ],
        Placement::Floating => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
            "--floating".to_owned(),
        ],
        Placement::Tab => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
        ],
        Placement::InPlace => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--in-place".to_owned(),
            "--blocking".to_owned(),
            "--close-replaced-pane".to_owned(),
        ],
    };
    argv.push("--".to_owned());
    argv.extend(inner.iter().cloned());
    argv
}
