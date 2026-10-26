/// The colour scheme, with `NO_COLOR` overriding the configuration.
///
/// `NO_COLOR` is honoured because it is the one convention every terminal tool
/// is expected to follow and because the answer is unambiguous: the operator
/// has said, for every program on this machine, that colour is not wanted. It
/// costs nothing here, since colour is never the only carrier of state — a
/// job's status is a word, an unreachable host says "unreachable".
///
/// <https://no-color.org>
#[must_use]
pub fn resolve_theme(configured: spacedeck::inventory::Theme) -> spacedeck::inventory::Theme {
    theme_for(
        configured,
        std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()),
    )
}

/// The decision itself, with the environment as a parameter.
#[must_use]
pub fn theme_for(
    configured: spacedeck::inventory::Theme,
    no_color: bool,
) -> spacedeck::inventory::Theme {
    if no_color {
        spacedeck::inventory::Theme::Mono
    } else {
        configured
    }
}
