//! A no-argument colon verb must not silently ignore trailing words.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck_tui::App;

fn parse(line: &str) -> Result<spacedeck_tui::Effect, String> {
    App::parse_command(
        &line
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
    )
}

#[test]
fn no_argument_verbs_refuse_extra_words() {
    for verb in [
        "status", "gpus", "jobs", "sessions", "history", "config", "plans",
    ] {
        assert!(
            parse(verb).is_ok(),
            "{verb} should remain valid without arguments"
        );

        let error = parse(&format!("{verb} unexpected")).unwrap_err();
        assert!(error.contains(verb), "{verb}: {error}");
        assert!(error.contains("unexpected"), "{verb}: {error}");
        assert!(error.contains(":help"), "{verb}: {error}");

        let error = parse(&format!("{verb} -- unexpected")).unwrap_err();
        assert!(error.contains(verb), "{verb}: {error}");
        assert!(error.contains(":help"), "{verb}: {error}");
    }
}
