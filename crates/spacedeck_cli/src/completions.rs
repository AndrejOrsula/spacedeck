//! Shell completion generation for the spacedeck command.
//!
//! The static part comes from the clap command tree. Fish also gets a small
//! dynamic overlay for inventory values and the command line after run.
//! Inventory values are read at completion time because they belong to the
//! user's configuration, not to the binary.

use crate::stdio;
use clap::Arg;
use clap_complete::Shell;
use std::fmt::Write as _;

/// Writes the completion script for the requested shell to stdout.
pub fn emit(command: &mut clap::Command, shell: Shell) {
    let name = command.get_name().to_string();
    let mut static_script = Vec::new();
    clap_complete::generate(shell, command, &name, &mut static_script);
    stdio::write_stdout_bytes(&static_script);

    if shell == Shell::Fish {
        out!("{}", fish_overlay(command, &name));
    } else {
        errln!(
            "{name}: {shell} gets the static half only. --on and sync \
             complete from config.toml under fish, which composes extra \
             complete lines; bash and zsh generate one dispatching function \
             that cannot be extended without patching generated text."
        );
    }
}

/// Fish lines for values that the command tree cannot describe.
///
/// Fish's generated script uses a positional-token helper. That helper counts
/// values as tokens, so a value-taking option before a host set shifts the
/// position. These helpers use clap-derived option metadata with fish's
/// argparse stop-nonoption mode: options and their values are consumed, then
/// the first ordinary positional is the boundary.
fn fish_overlay(command: &mut clap::Command, name: &str) -> String {
    command.build();
    let function_name = name.replace('-', "_");
    let root_optspecs = fish_optspecs(command, None);
    let root_optspec_function = format!("__fish_{function_name}_completion_optspecs");
    let mut overlay = String::from("\n");

    overlay.push_str(
        "# --- values that live in config.toml rather than in the command tree ---\n\
         # Asked of the binary at completion time, so an inventory change is\n\
         # completable immediately and without regenerating this script.\n",
    );
    overlay.push_str(&fish_optspec_function(
        &root_optspec_function,
        &root_optspecs,
    ));
    let config_function = format!("__fish_{function_name}_config");
    overlay.push_str(&fish_config_function(
        &config_function,
        &root_optspec_function,
        name,
    ));
    let sets = format!("({config_function} sets)");
    let _ = writeln!(overlay, "complete -c {name} -l on -x -a \"{sets}\"");

    let mut set_commands = Vec::new();
    let mut path = Vec::new();
    collect_set_commands(command, &mut path, &mut set_commands);
    for (path, leaf, function_suffix) in set_commands {
        let optspec_function = format!("__fish_{function_name}_{function_suffix}_optspecs");
        overlay.push_str(&fish_optspec_function(
            &optspec_function,
            &fish_optspecs(command, Some(leaf)),
        ));

        let predicate = format!("__fish_{function_name}_{function_suffix}_set_position");
        overlay.push_str(&fish_set_position_function(
            &predicate,
            &root_optspec_function,
            &optspec_function,
            &path,
        ));
        let _ = writeln!(
            overlay,
            "complete -c {name} -n \"{predicate}\" -f -a \"{sets}\""
        );
    }

    if let Some(run) = command.find_subcommand("run") {
        let run_optspec_function = format!("__fish_{function_name}_run_optspecs");
        overlay.push_str(&fish_optspec_function(
            &run_optspec_function,
            &fish_optspecs(command, Some(run)),
        ));

        let run_has_set = format!("__fish_{function_name}_run_has_set");
        overlay.push_str(&fish_run_has_set_function(
            &run_has_set,
            &root_optspec_function,
            &run_optspec_function,
        ));
        let run_context = format!("__fish_{function_name}_run_context");
        overlay.push_str(&fish_run_context_function(
            &run_context,
            &root_optspec_function,
        ));

        let run_command = format!("__fish_{function_name}_run_command");
        overlay.push_str(&fish_run_command_function(
            &run_command,
            &root_optspec_function,
            &run_optspec_function,
        ));
        let _ = writeln!(
            overlay,
            "complete -c {name} -n \"{run_context}; and not {run_has_set}\" -f -a \"{sets}\""
        );
        let _ = writeln!(
            overlay,
            "complete -c {name} -n \"{run_has_set}\" -x -a \"({run_command})\""
        );
    }

    let _ = writeln!(
        overlay,
        "complete -c {name} -n \"__fish_seen_subcommand_from sync\" -f \
         -a \"({config_function} profiles)\""
    );
    overlay
}

/// A fish function that asks `config <what>` of the configuration the line
/// being completed names.
///
/// `--config` is global, so it may stand before or after the subcommand;
/// argparse with the root options and `--ignore-unknown` finds it in either
/// place and stops at `--`, past which the words belong to a payload. Without
/// it the inventory values came from the default file whatever the line said.
fn fish_config_function(function_name: &str, root_optspec_function: &str, name: &str) -> String {
    format!(
        "function {function_name}\n\
         set -l what $argv\n\
         set -l words (commandline -opc)\n\
         set -e words[1]\n\
         argparse -i ({root_optspec_function}) -- $words 2>/dev/null\n\
         if set -q _flag_config[1]\n\
         {name} --config $_flag_config[-1] config $what 2>/dev/null\n\
         else\n\
         {name} config $what 2>/dev/null\n\
         end\n\
         end\n\n"
    )
}

/// Returns fish argparse option specs for a command.
///
/// None selects root global options. A leaf adds its local options to those
/// globals. The source of truth remains clap, so a new value flag is consumed
/// by completion without a second list to maintain.
fn fish_optspecs(root: &clap::Command, leaf: Option<&clap::Command>) -> Vec<String> {
    let mut specs = Vec::new();
    if let Some(leaf) = leaf {
        for argument in leaf
            .get_arguments()
            .filter(|argument| !argument.is_positional() && !argument.is_global_set())
        {
            push_fish_optspec(&mut specs, argument);
        }
    }
    for argument in root
        .get_arguments()
        .filter(|argument| !argument.is_positional() && argument.is_global_set())
    {
        push_fish_optspec(&mut specs, argument);
    }
    specs
}

fn push_fish_optspec(specs: &mut Vec<String>, argument: &Arg) {
    let value_suffix = if argument
        .get_num_args()
        .is_some_and(|range| range.takes_values())
    {
        "="
    } else {
        ""
    };
    let spec = match (argument.get_short(), argument.get_long()) {
        (Some(short), Some(long)) => format!("{short}/{long}{value_suffix}"),
        (None, Some(long)) => format!("{long}{value_suffix}"),
        (Some(short), None) => format!("{short}{value_suffix}"),
        (None, None) => return,
    };
    if !specs.contains(&spec) {
        specs.push(spec);
    }
}

fn fish_optspec_function(function_name: &str, specs: &[String]) -> String {
    let specs = specs
        .iter()
        .map(|spec| fish_single_quote(spec))
        .collect::<Vec<_>>()
        .join(" ");
    format!("function {function_name}\n    string join \\n {specs}\nend\n\n")
}

fn fish_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Finds leaves whose first positional is the host-set argument.
fn collect_set_commands<'a>(
    root: &'a clap::Command,
    path: &mut Vec<String>,
    commands: &mut Vec<(Vec<String>, &'a clap::Command, String)>,
) {
    for command in root
        .get_subcommands()
        .filter(|command| !command.is_hide_set())
    {
        path.push(command.get_name().to_owned());
        if command
            .get_positionals()
            .next()
            .is_some_and(|argument| argument.get_id() == "set")
        {
            let suffix = path
                .iter()
                .map(|part| part.replace('-', "_"))
                .collect::<Vec<_>>()
                .join("_");
            commands.push((path.clone(), command, suffix));
        }
        collect_set_commands(command, path, commands);
        path.pop();
    }
}

fn fish_set_position_function(
    function_name: &str,
    root_optspec_function: &str,
    leaf_optspec_function: &str,
    path: &[String],
) -> String {
    let mut path_checks = String::new();
    for part in path {
        let _ = writeln!(
            path_checks,
            "    test \"$words[1]\" = {}\n    or return 1\n    set -e words[1]",
            fish_single_quote(part)
        );
    }
    format!(
        "function {function_name}\n\
         set -l words (commandline -opc)\n\
         test (count $words) -gt 0\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({root_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -l words $argv\n\
         {path_checks}\
         argparse -s ({leaf_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -q _flag_on\n\
         and return 1\n\
         test (count $argv) -eq 0\n\
         end\n\n"
    )
}

fn fish_run_has_set_function(
    function_name: &str,
    root_optspec_function: &str,
    run_optspec_function: &str,
) -> String {
    format!(
        "function {function_name}\n\
         set -l words (commandline -opc)\n\
         test (count $words) -gt 0\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({root_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -l words $argv\n\
         test \"$words[1]\" = 'run'\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({run_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -q _flag_on\n\
         and return 0\n\
         test (count $argv) -gt 0\n\
         end\n\n"
    )
}

fn fish_run_context_function(function_name: &str, root_optspec_function: &str) -> String {
    format!(
        "function {function_name}\n\
         set -l words (commandline -opc)\n\
         test (count $words) -gt 0\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({root_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -l words $argv\n\
         test \"$words[1]\" = 'run'\n\
         end\n\n"
    )
}

fn fish_run_command_function(
    function_name: &str,
    root_optspec_function: &str,
    run_optspec_function: &str,
) -> String {
    format!(
        "function {function_name}\n\
         set -l words (commandline -opc)\n\
         test (count $words) -gt 0\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({root_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -l words $argv\n\
         test \"$words[1]\" = 'run'\n\
         or return 1\n\
         set -e words[1]\n\
         argparse -s ({run_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         if not set -q _flag_on\n\
             test (count $argv) -gt 0\n\
             or return 1\n\
             set -e argv[1]\n\
         end\n\
         set -l words $argv\n\
         argparse -s ({run_optspec_function}) -- $words 2>/dev/null\n\
         or return 1\n\
         set -l words $argv\n\
         set -l current (commandline -ct)\n\
         test (count $current) -gt 0\n\
         and set -a words $current\n\
         or set -a words ''\n\
         set -l escaped (string escape -- $words)\n\
         set -l command (string join ' ' -- $escaped)\n\
         complete -C \"$command\"\n\
         end\n\n"
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    #[test]
    fn the_fish_overlay_uses_generated_argument_metadata() {
        let mut command = crate::Cli::command();
        let overlay = fish_overlay(&mut command, "spacedeck");
        assert!(
            overlay.contains("(__fish_spacedeck_config sets)"),
            "{overlay}"
        );
        assert!(
            overlay.contains("(__fish_spacedeck_config profiles)"),
            "{overlay}"
        );
        assert!(
            overlay.contains("spacedeck --config $_flag_config[-1] config $what"),
            "{overlay}"
        );
        assert!(!overlay.contains("spacedeck config sets"), "{overlay}");
        assert!(
            overlay.contains("cwd=") && overlay.contains("timeout=") && overlay.contains("env="),
            "{overlay}"
        );
        assert!(!overlay.contains("__fish_is_nth_token"), "{overlay}");
        assert!(!overlay.contains("--fcs-skip="), "{overlay}");
        assert!(
            overlay.contains("run_context; and not __fish_spacedeck_run_has_set"),
            "{overlay}"
        );
        assert!(
            overlay.contains("__fish_spacedeck_run_command"),
            "{overlay}"
        );
    }
}
