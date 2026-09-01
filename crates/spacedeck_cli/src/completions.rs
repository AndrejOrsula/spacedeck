//! `spacedeck completions <shell>`: the tab-completion script for a shell.
//!
//! Two halves, for two reasons.
//!
//! The **static** half is generated from the `clap` command tree, so it knows
//! every subcommand and every flag and cannot drift from them — adding a flag
//! adds its completion. That is most of the typing saved: twenty-two
//! subcommands, each with its own options.
//!
//! The **dynamic** half is the part a generated script cannot know, because it
//! is not in the command tree at all. `--on` takes a host-set expression whose
//! valid values live in the user's `config.toml`, and `sync` takes a profile
//! name from the same file. Those are precisely the arguments nobody
//! remembers, and they change when the inventory changes rather than when
//! spacedeck does. So the overlay asks the binary at completion time
//! (`config sets`, `config profiles`) instead of baking anything in.
//!
//! The overlay is fish-only, and that is a limit rather than an oversight.
//! Fish completions are a list of independent `complete` lines, so an extra one
//! composes with the generated script by being appended to it. Bash and zsh
//! generate a single function that dispatches on position, and adding a case to
//! it means either patching generated text or shipping a second function that
//! shadows the first — both of which break the moment the generator's output
//! changes shape. A wrong completion is worse than an absent one, so the other
//! shells get the static half and are told so.

use std::io;

/// Writes the completion script for `shell` to stdout.
pub fn emit(command: &mut clap::Command, shell: clap_complete::Shell) {
    let name = command.get_name().to_string();
    clap_complete::generate(shell, command, &name, &mut io::stdout());

    if shell == clap_complete::Shell::Fish {
        print!("{}", fish_overlay(&name));
    } else {
        // On stderr, because stdout is being redirected into a completion file.
        // The module doc above says the other shells "are told so", and until
        // this existed they were not: the script simply had no `--on` or `sync`
        // completions and nothing said why.
        eprintln!(
            "{name}: {shell} gets the static half only. `--on` and `sync` \
             complete from config.toml under fish, which composes extra \
             `complete` lines; bash and zsh generate one dispatching function \
             that cannot be extended without patching generated text."
        );
    }
}

/// The fish lines that complete what the command tree cannot describe.
///
/// `2>/dev/null` on both: a completion attempt on a machine with no inventory
/// yet must offer nothing, not print an onboarding message into the middle of
/// the user's prompt.
fn fish_overlay(name: &str) -> String {
    format!(
        "\n\
         # --- values that live in config.toml rather than in the command tree ---\n\
         # Asked of the binary at completion time, so a host added to the\n\
         # inventory is completable immediately and without regenerating this.\n\
         complete -c {name} -l on -x -a \"({name} config sets 2>/dev/null)\"\n\
         complete -c {name} -n \"__fish_seen_subcommand_from sync\" -f \
         -a \"({name} config profiles 2>/dev/null)\"\n"
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn the_fish_overlay_completes_the_two_arguments_a_generated_script_cannot() {
        let overlay = fish_overlay("spacedeck");
        assert!(overlay.contains("spacedeck config sets"), "{overlay}");
        assert!(overlay.contains("spacedeck config profiles"), "{overlay}");
        // A completion that prints an error into the prompt is worse than one
        // that offers nothing.
        assert_eq!(overlay.matches("2>/dev/null").count(), 2, "{overlay}");
    }
}
