//! The three prompts this face publishes.
//!
//! Prompts are the third MCP primitive and the one spacedeck had no use for
//! until it noticed what clients do with them: Claude Code sends
//! `prompts/list` at connect and turns each one into a command the operator can
//! type. That makes a prompt the one place where the *order* of a fleet
//! investigation can be written down — which tool to call first, what its
//! answer means for the next one, and what not to do about it.
//!
//! Each of these is a paragraph of text and no logic. The litmus is that a
//! shell-only agent could follow the same words out of `docs/automation.md`
//! against the command line: the prompt names verbs and rails, it does not
//! embed a decision procedure, and nothing here branches on a fleet it has not
//! seen. A prompt that computed anything would be a second scheduler written in
//! English.
//!
//! `prompts/get` counts as a use, as `resources/read` does, so the counter can
//! answer whether anyone ever typed them.

use rmcp::ErrorData;
use rmcp::model::{GetPromptResult, Prompt, PromptArgument, PromptMessage, Role};

/// Every prompt this face publishes, without starting a server.
///
/// Public so the reference generator renders the same list `prompts/list`
/// answers, rather than a hand-written copy of it.
#[must_use]
pub fn prompt_manifest() -> Vec<Prompt> {
    vec![
        Prompt::new(
            "triage",
            Some(
                "Look over the fleet and say what needs attention: what is unreachable, \
                 what is idle, and what is running.",
            ),
            None,
        ),
        Prompt::new(
            "drift",
            Some(
                "Run one command across a host set and report only how the hosts differ \
                 from one another.",
            ),
            Some(vec![
                PromptArgument::new("hosts")
                    .with_description(
                        "Host-set expression: a name, a rangeset, `@group`, `%tag`, or a \
                         union of those. Defaults to `@all`.",
                    )
                    .with_required(false),
                PromptArgument::new("command")
                    .with_description(
                        "The command to compare, as it would be typed. Defaults to \
                         `uname -sr`.",
                    )
                    .with_required(false),
            ]),
        ),
        Prompt::new(
            "drain-report",
            Some("Say how one manifest's sweep went, job by job, and what it cost."),
            Some(vec![
                PromptArgument::new("manifest_id")
                    .with_description("The manifest's name, which is its id.")
                    .with_required(true),
            ]),
        ),
    ]
}

/// The text of one prompt, with its arguments filled in.
///
/// # Errors
///
/// [`ErrorData::invalid_params`] for a name this face does not publish, or a
/// required argument that was not supplied.
pub fn render(
    name: &str,
    arguments: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Result<GetPromptResult, ErrorData> {
    let argument = |key: &str| -> Option<String> {
        arguments
            .and_then(|map| map.get(key))
            .map(|value| match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .filter(|text| !text.is_empty())
    };

    let (description, text) = match name {
        "triage" => (
            "What needs attention on this fleet right now.",
            TRIAGE.to_owned(),
        ),
        "drift" => {
            let hosts = argument("hosts").unwrap_or_else(|| "@all".to_owned());
            let command = argument("command").unwrap_or_else(|| "uname -sr".to_owned());
            (
                "How the hosts of a set differ from one another.",
                DRIFT
                    .replace("{hosts}", &hosts)
                    .replace("{command}", &command),
            )
        }
        "drain-report" => {
            let manifest = argument("manifest_id").ok_or_else(|| {
                ErrorData::invalid_params(
                    "drain-report needs `manifest_id`: it reports on one manifest, and there \
                     is no sensible default for which",
                    None,
                )
            })?;
            (
                "How one manifest's sweep went, and what it cost.",
                DRAIN_REPORT.replace("{manifest_id}", &manifest),
            )
        }
        other => {
            return Err(ErrorData::invalid_params(
                format!(
                    "no prompt named {other:?}; this face publishes triage, drift and \
                     drain-report"
                ),
                None,
            ));
        }
    };

    Ok(
        GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)])
            .with_description(description),
    )
}

/// `triage`.
const TRIAGE: &str = "\
Look over this fleet and tell me what needs attention.

Call `fleet_status` first: it is one sweep and it answers reachability, load, \
memory, disk and GPUs for every host at once. A host that did not answer is \
unreachable rather than idle — those are different facts and the sample says \
which it is, so do not report a machine as free because nothing came back \
from it.

Then `gpus_idle` for the cards that have been quiet for the whole window, and \
`job_status` with no arguments for what is running. A card is only idle if \
every sample in the window was under the threshold, and the `samples` count \
is what says whether the verdict rests on anything: a host reached twice in \
an hour has told you almost nothing.

Report three lists, in this order: what is unreachable, what is idle and \
could take work, and what is running and for how long. For anything \
unreachable, say whether `wake` could help — that needs a `mac` in the \
inventory, and `doctor` will say if there is none. Do not start, stop or move \
anything: this is a look, and every mutating verb here asks for confirmation \
first for the same reason.";

/// `drift`.
const DRIFT: &str = "\
Find out how the hosts matching `{hosts}` differ from one another.

Run `{command}` across them with the `run` tool. The answers come back folded: \
hosts that said exactly the same thing are one row, with the hosts named as a \
rangeset. That folding is the whole answer — one row means no drift, and \
several rows are the drift itself.

Report the rows largest first, and for each of the smaller ones say which \
hosts are in it and how their answer differs from the majority's. A host that \
could not be reached is not a difference of opinion; count it separately and \
say so.

If the command reaches more hosts than the confirmation limit allows, you will \
get a plan and a `plan_token` instead of an answer. Read the plan out, and \
call `run` again with the token only if the command is one that reads rather \
than writes. Do not fix anything you find; say what differs and where.";

/// `drain-report`.
const DRAIN_REPORT: &str = "\
Report on the manifest `{manifest_id}`.

Call `job_status` with `manifest_id` set to it: that lists every job the fleet \
still knows about, with the host it landed on, its matrix point and how it \
ended. For each job that failed, call `job_logs` for its last slice — pass the \
`offset` back if you need more, rather than re-reading a log from the start — \
and quote the line that says why. A job's own `result_line` is the last \
non-empty line of its stdout, and for most payloads that is the answer the run \
was for.

Then `ledger` with `by: \"manifest\"` for what the sweep cost in slot-hours. \
The ledger is written by whichever client watched a job to its end, so it is a \
record of observed work rather than of every job ever placed; if the numbers \
look too small, say that rather than inventing the difference.

Finish with three sentences: how many jobs ran and how many failed, what the \
failures have in common if anything, and what a person would have to do next. \
If jobs are still unplaced, `resume` is what places the rest — say so, and let \
whoever is reading decide.";

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{prompt_manifest, render};

    fn arguments(
        pairs: &[(&str, serde_json::Value)],
    ) -> serde_json::Map<String, serde_json::Value> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }

    #[test]
    fn every_published_prompt_renders() {
        // The list and the renderer are two places holding one set of names,
        // and a prompt published but not rendered is an error a client meets
        // rather than a build does.
        for prompt in prompt_manifest() {
            let required: Vec<String> = prompt
                .arguments
                .unwrap_or_default()
                .into_iter()
                .filter(|argument| argument.required.unwrap_or(false))
                .map(|argument| argument.name)
                .collect();
            let filled = arguments(
                &required
                    .iter()
                    .map(|name| (name.as_str(), serde_json::json!("x")))
                    .collect::<Vec<_>>(),
            );
            render(&prompt.name, Some(&filled)).unwrap_or_else(|e| {
                panic!("{} is published but does not render: {e}", prompt.name)
            });
        }
    }

    #[test]
    fn an_optional_argument_left_out_falls_back_and_one_supplied_is_used() {
        let default = render("drift", None).unwrap();
        let text = format!("{:?}", default.messages);
        assert!(text.contains("@all"), "{text}");
        assert!(text.contains("uname -sr"), "{text}");

        let given = render(
            "drift",
            Some(&arguments(&[
                ("hosts", serde_json::json!("%gpu")),
                ("command", serde_json::json!("nvidia-smi")),
            ])),
        )
        .unwrap();
        let text = format!("{:?}", given.messages);
        assert!(text.contains("%gpu"), "{text}");
        assert!(text.contains("nvidia-smi"), "{text}");
    }

    #[test]
    fn an_empty_string_is_not_an_argument() {
        // A client that sends `""` for an optional argument means "I have
        // nothing to say", not "run this against the empty host set".
        let empty = render(
            "drift",
            Some(&arguments(&[("hosts", serde_json::json!(""))])),
        )
        .unwrap();
        assert!(format!("{:?}", empty.messages).contains("@all"));

        // For a required one it is the same nothing, and must be refused
        // rather than rendered as a manifest named nothing.
        let refused = render(
            "drain-report",
            Some(&arguments(&[("manifest_id", serde_json::json!(""))])),
        )
        .expect_err("an empty manifest id is not a manifest id");
        assert!(refused.message.contains("manifest_id"), "{refused:?}");
    }

    #[test]
    fn a_prompt_this_face_does_not_publish_says_which_it_does() {
        let refusal = render("summon", None).expect_err("no such prompt");
        assert!(refusal.message.contains("summon"), "{refusal:?}");
        assert!(refusal.message.contains("triage"), "{refusal:?}");
    }
}
