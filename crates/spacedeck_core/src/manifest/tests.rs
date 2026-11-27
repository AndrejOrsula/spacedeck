use std::collections::BTreeMap;

use super::{
    JobPreview, Manifest, ManifestError, ManifestKind, PlannedJob, Prefer, RenderedCommand,
};

const SWEEP: &str = r#"
[manifest]
name = "ppo-sweep"
on = "@queues"
require = ["gpu"]
slots_per_job = 1

[matrix]
seed = [0, 1, 2]
algo = ["ppo", "sac"]

[job]
cwd = "~/ws/example"
command = ["scripts/train.sh", "--algo", "{algo}", "--seed", "{seed}"]
tag = "{algo}-s{seed}"
"#;

fn sweep() -> Manifest {
    Manifest::from_toml(SWEEP).unwrap()
}

fn named_manifest(name: &str, body: &str) -> String {
    format!("[manifest]\nname = \"{name}\"\non = \"edge\"\n{body}")
}

fn manifest_doc(body: &str) -> String {
    named_manifest("n", body)
}

fn render_argv(case: &str, text: &str) -> Vec<String> {
    let manifest = Manifest::from_toml(text).expect(case);
    let jobs = manifest.expand(256).expect(case);
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").expect(case);
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("{case}: expected argv");
    };
    argv
}

#[test]
fn a_sweep_expands_to_the_product_of_its_axes() {
    let jobs = sweep().expand(256).unwrap();
    assert_eq!(jobs.len(), 6);
}

#[test]
fn expansion_order_is_stable_and_the_last_axis_varies_fastest() {
    // Axes sort by name, so `algo` is first and `seed` last; `seed` is
    // therefore the one that changes between neighbouring jobs. This is the
    // property `--plan` output and job indices both depend on.
    let jobs = sweep().expand(256).unwrap();
    let points: Vec<String> = jobs
        .iter()
        .map(|j| format!("{}/{}", j.axes["algo"], j.axes["seed"]))
        .collect();
    assert_eq!(
        points,
        vec!["ppo/0", "ppo/1", "ppo/2", "sac/0", "sac/1", "sac/2"]
    );
}

#[test]
fn rendering_substitutes_axes_builtins_and_the_tag() {
    let manifest = sweep();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[4].render(&manifest, "sd-01JTEST", "queue3").unwrap();
    assert_eq!(rendered.tag.as_deref(), Some("sac-s1"));
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(
        argv,
        vec!["scripts/train.sh", "--algo", "sac", "--seed", "1"]
    );
}

#[test]
fn rendered_argv_cases() {
    let cases: [(&str, String, &[&str]); 5] = [
        (
            "a_tag_is_available_to_the_command_that_follows_it",
            manifest_doc(
                r#"[matrix]
seed = [7]
[job]
command = ["run", "--out", "runs/{tag}", "--id", "{job_id}", "--host", "{host}"]
tag = "s{seed}"
"#,
            ),
            &[
                "run", "--out", "runs/s7", "--id", "sd-01JX", "--host", "edge",
            ],
        ),
        (
            // The whole point of an axis value cannot become a second
            // argument or a second command, however it is spelled.
            "a_value_with_spaces_and_metacharacters_stays_one_argv_element",
            manifest_doc(
                r#"[matrix]
note = ["a b; rm -rf /  $(whoami) 'quoted'"]
[job]
command = ["echo", "{note}"]
"#,
            ),
            &["echo", "a b; rm -rf /  $(whoami) 'quoted'"],
        ),
        (
            "doubled_braces_render_as_literals",
            manifest_doc(
                r#"[job]
command = ["python", "-c", "print(f'{{}}')"]
"#,
            ),
            &["python", "-c", "print(f'{}')"],
        ),
        (
            "axis_values_may_be_numbers_and_render_without_decoration",
            manifest_doc(
                r#"[matrix]
lr = [0.001, 1.0]
n = [8]
flag = [true]
[job]
command = ["run", "{lr}", "{n}", "{flag}"]
"#,
            ),
            &["run", "0.001", "8", "true"],
        ),
        (
            "a_multibyte_character_survives_the_template_parser",
            manifest_doc(
                r#"[matrix]
who = ["wörld"]
[job]
command = ["echo", "héllo {who} ✓"]
"#,
            ),
            &["echo", "héllo wörld ✓"],
        ),
    ];
    for (case, text, expected) in cases {
        assert_eq!(render_argv(case, &text), expected, "{case}");
    }
}

#[test]
fn a_preference_parses_by_its_kebab_name_and_is_off_by_default() {
    assert_eq!(sweep().manifest.prefer, None);
    let text = manifest_doc("prefer = \"least-loaded\"\n[job]\ncommand = [\"true\"]\n");
    let manifest = Manifest::from_toml(&text).unwrap();
    assert_eq!(manifest.manifest.prefer, Some(Prefer::LeastLoaded));
    assert_eq!(Prefer::Coolest.to_string(), "coolest");
    assert!(Manifest::from_toml(&text.replace("least-loaded", "hottest")).is_err());
}

#[test]
fn validation_messages_name_the_problem() {
    let cases: [(&str, String, &[&str]); 2] = [
        (
            "an_unknown_variable_is_refused_and_the_message_lists_what_would_work",
            manifest_doc(
                r#"[matrix]
seed = [1]
[job]
command = ["run", "--seed", "{sed}"]
"#,
            ),
            &["{sed}", "seed", "job_id"],
        ),
        (
            "a_gang_variable_used_in_a_matrix_says_so_rather_than_unknown",
            manifest_doc(
                r#"[job]
command = ["run", "--rank", "{rank}"]
"#,
            ),
            &["gang variable"],
        ),
    ];
    for (case, text, fragments) in cases {
        let err = Manifest::from_toml(&text)
            .expect(case)
            .validate()
            .expect_err(case);
        let message = err.to_string();
        for fragment in fragments {
            assert!(message.contains(fragment), "{case}: {message}");
        }
    }
}

struct Refusal {
    case: &'static str,
    text: String,
    is_expected: fn(&ManifestError) -> bool,
}

#[test]
fn validation_refusals() {
    let cases = [
        Refusal {
            case: "an_unbalanced_brace_is_an_error_rather_than_silent_truncation",
            text: manifest_doc("[job]\ncommand = [\"run\", \"{seed\"]\n"),
            is_expected: |e| matches!(e, ManifestError::UnbalancedBrace { .. }),
        },
        Refusal {
            case: "an_empty_axis_is_refused_because_it_would_expand_to_nothing",
            text: manifest_doc("[matrix]\nseed = []\n[job]\ncommand = [\"run\"]\n"),
            is_expected: |e| matches!(e, ManifestError::EmptyAxis { .. }),
        },
        Refusal {
            case: "an_axis_may_not_shadow_a_builtin",
            text: manifest_doc(
                "[matrix]\nhost = [\"a\", \"b\"]\n[job]\ncommand = [\"run\", \"{host}\"]\n",
            ),
            is_expected: |e| matches!(e, ManifestError::ReservedAxis { .. }),
        },
        Refusal {
            // Silently ignoring `workers` would run one job where nine were
            // asked for, which looks like a scheduler bug rather than a
            // manifest one.
            case: "gang_keys_in_a_matrix_manifest_are_refused_rather_than_ignored",
            text: manifest_doc("workers = 9\n[job]\ncommand = [\"run\"]\n"),
            is_expected: |e| matches!(e, ManifestError::GangKeyInMatrix { .. }),
        },
        Refusal {
            case: "a_self_referential_tag_is_refused",
            text: manifest_doc("[job]\ncommand = [\"run\"]\ntag = \"x-{tag}\"\n"),
            is_expected: |e| matches!(e, ManifestError::SelfReferentialTag { .. }),
        },
        Refusal {
            case: "an_unexportable_env_name_is_refused_at_parse_time",
            text: manifest_doc("[job]\ncommand = [\"run\"]\nenv = { \"BAD-NAME\" = \"1\" }\n"),
            is_expected: |e| matches!(e, ManifestError::InvalidEnvName { .. }),
        },
        Refusal {
            // A rank override's environment reaches the same `export` as the
            // base job's, so a name the base job could not carry is refused
            // for a rank too, before any rank is placed.
            case: "an_unexportable_rank_env_name_is_refused_at_validation",
            text: named_manifest(
                "rl",
                r#"kind = "gang"
workers = 2
coord_port = 5555
[job]
command = ["run"]
env = { GOOD = "1" }
[rank.1]
env = { "BAD-NAME" = "1" }
"#,
            ),
            is_expected: |e| matches!(e, ManifestError::InvalidEnvName { name } if name == "BAD-NAME"),
        },
    ];
    for case in cases {
        let err = Manifest::from_toml(&case.text)
            .expect(case.case)
            .validate()
            .expect_err(case.case);
        assert!((case.is_expected)(&err), "{}: {err}", case.case);
    }
}

#[test]
fn a_manifest_with_no_matrix_is_one_job() {
    let text = manifest_doc("[job]\ncommand = [\"sleep\", \"60\"]\n");
    let jobs = Manifest::from_toml(&text).unwrap().expand(256).unwrap();
    assert_eq!(jobs.len(), 1);
    assert!(jobs[0].axes.is_empty());
}

#[test]
fn the_shell_form_is_accepted_and_stays_distinguishable() {
    let text = manifest_doc("[job]\ncommand = \"ls | wc -l\"\n");
    let manifest = Manifest::from_toml(&text).unwrap();
    assert!(manifest.job.command.as_ref().unwrap().is_shell());
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    assert_eq!(
        rendered.command,
        RenderedCommand::Shell("ls | wc -l".to_owned())
    );
}

#[test]
fn a_gang_manifest_parses_but_does_not_expand_at_m1() {
    let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 4
coord_port = 5555

[job]
command = ["python", "main.py"]

[rank.0]
on = "edge"
slots_per_job = 0
command = ["python", "learner.py"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    assert_eq!(manifest.manifest.kind, ManifestKind::Gang);
    assert_eq!(manifest.rank.len(), 1);
    let err = manifest.expand(256).unwrap_err();
    assert!(
        matches!(err, ManifestError::GangNotSupported { .. }),
        "{err}"
    );
}

#[test]
fn a_gang_preference_is_refused_rather_than_ignored() {
    // Gang placement never consults `prefer`; accepting it would make a
    // `prefer = "coolest"` gang look honoured while it packed or spread.
    let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 2
coord_port = 5555
prefer = "coolest"

[job]
command = ["python", "main.py"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(
        matches!(err, ManifestError::UnimplementedKey { key: "prefer", .. }),
        "{err}"
    );
    let plain = text.replace("prefer = \"coolest\"\n", "");
    Manifest::from_toml(&plain).unwrap().validate().unwrap();
}

#[test]
fn a_misspelled_key_is_refused_rather_than_ignored() {
    let text = manifest_doc("requires = [\"gpu\"]\n[job]\ncommand = [\"run\"]\n");
    let err = Manifest::from_toml(&text).unwrap_err();
    assert!(matches!(err, ManifestError::Parse { .. }), "{err}");
}

#[test]
fn the_job_count_is_computed_without_building_the_product() {
    let text = manifest_doc(
        r#"[matrix]
a = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
b = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
c = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
[job]
command = ["run"]
"#,
    );
    let manifest = Manifest::from_toml(&text).unwrap();
    assert_eq!(manifest.job_count(), 1000);
    let err = manifest.expand(256).unwrap_err();
    assert!(matches!(err, ManifestError::TooManyJobs { .. }), "{err}");
}

#[test]
fn a_per_job_override_wins_over_the_manifest_default() {
    let text = r#"
[manifest]
name = "n"
on = "@queues"
require = ["gpu"]
slots_per_job = 2
[job]
command = ["run"]
slots_per_job = 0
on = "edge"
require = []
"#;
    let jobs = Manifest::from_toml(text).unwrap().expand(256).unwrap();
    assert_eq!(jobs[0].slots, 0);
    assert_eq!(jobs[0].on, "edge");
    assert!(jobs[0].require.is_empty());
}

#[test]
fn matrix_previews_render_a_subset_without_reparsing_axes_or_exposing_env() {
    let text = named_manifest(
        "preview",
        r#"require = ["gpu"]
[matrix]
algo = ["sac"]
value = ["a b; $(touch /tmp/pwned) {host}"]
[job]
command = ["train", "{algo}", "{value}", "{job_id}", "{host}", "{{.ID}}", "{{{{"]
env = { SECRET = "never in preview" }
"#,
    );
    let manifest = Manifest::from_toml(&text).unwrap();
    let planned = manifest.expand(256).unwrap();
    let previews = super::preview_matrix(&manifest, &planned[..1]).unwrap();
    assert_eq!(previews.len(), 1);
    assert_eq!(previews[0].index, planned[0].index);
    assert_eq!(previews[0].axes, planned[0].axes);
    assert_eq!(previews[0].slots, planned[0].slots);
    assert_eq!(previews[0].require, vec!["gpu"]);
    assert!(previews[0].rank.is_none());
    assert!(previews[0].brace_escapes);

    let RenderedCommand::Argv(argv) = &previews[0].command else {
        panic!("expected argv preview");
    };
    assert_eq!(argv[1], "sac");
    assert_eq!(argv[2], "a b; $(touch /tmp/pwned) {host}");
    assert_eq!(argv[3], "{job_id}");
    assert_eq!(argv[4], "{host}");
    assert_eq!(argv[5], "{.ID}");
    assert_eq!(argv[6], "{{");
    assert_eq!(
        previews[0].human_command_line(),
        "train sac 'a b; $(touch /tmp/pwned) {host}' '{job_id}' '{host}' '{.ID}' '{{'"
    );

    let json = serde_json::to_value(&previews[0]).unwrap();
    assert!(json.get("env").is_none());
    assert!(!json.to_string().contains("never in preview"));
    assert!(json["command"].is_array());
    assert!(json.get("rank").is_none());
    assert!(json.get("brace_escapes").is_some());
}

#[test]
fn matrix_preview_skips_private_env_and_cwd_templates() {
    let text = named_manifest(
        "private-preview",
        r#"[matrix]
seed = [1]
[job]
command = ["run", "{seed}"]
cwd = "/private/super-secret{"
env = { TOKEN = "{super-secret-placeholder}" }
"#,
    );
    let manifest = Manifest::from_toml(&text).unwrap();
    let planned = vec![PlannedJob {
        index: 0,
        axes: BTreeMap::from([(String::from("seed"), String::from("1"))]),
        slots: 1,
        require: Vec::new(),
        on: String::from("edge"),
    }];

    let previews = super::preview_matrix(&manifest, &planned).unwrap();
    assert_eq!(previews.len(), 1);
    assert_eq!(
        previews[0].command,
        RenderedCommand::Argv(vec![String::from("run"), String::from("1")])
    );
}

#[test]
fn private_env_planning_redacts_unbalanced_values() {
    let text = named_manifest(
        "private-env",
        "[job]\ncommand = [\"run\"]\nenv = { TOKEN = \"super-secret{\" }\n",
    );
    let err = Manifest::from_toml(&text).unwrap().expand(256).unwrap_err();
    let message = err.to_string();
    assert!(
        matches!(err, ManifestError::UnbalancedBrace { .. }),
        "{message}"
    );
    assert!(message.contains("env.TOKEN"), "{message}");
    assert!(!message.contains("super-secret"), "{message}");
}

#[test]
fn private_env_validation_redacts_unknown_placeholders() {
    let text = named_manifest(
        "private-env",
        "[job]\ncommand = [\"run\"]\nenv = { TOKEN = \"{super-secret-placeholder}\" }\n",
    );
    let err = Manifest::from_toml(&text).unwrap().validate().unwrap_err();
    let message = err.to_string();
    assert!(
        matches!(err, ManifestError::UnknownVariable { .. }),
        "{message}"
    );
    assert!(message.contains("env.TOKEN"), "{message}");
    assert!(!message.contains("super-secret-placeholder"), "{message}");
}

#[test]
fn shell_previews_keep_the_explicit_shell_form() {
    let text = named_manifest(
        "shell-preview",
        "[job]\ncommand = \"printf '%s' '{job_id}' | sed 's/{host}/x/'\"\n",
    );
    let manifest = Manifest::from_toml(&text).unwrap();
    let planned = manifest.expand(256).unwrap();
    let previews = super::preview_matrix(&manifest, &planned).unwrap();
    assert_eq!(
        previews[0].command,
        RenderedCommand::Shell("printf '%s' '{job_id}' | sed 's/{host}/x/'".to_owned())
    );
    assert_eq!(
        previews[0].human_command_line(),
        "printf '%s' '{job_id}' | sed 's/{host}/x/'"
    );
    assert!(!previews[0].brace_escapes);
}

#[test]
fn human_preview_appends_brace_guidance_only_when_needed() {
    let preview = JobPreview {
        index: 4,
        axes: BTreeMap::new(),
        slots: 1,
        require: Vec::new(),
        rank: None,
        command: RenderedCommand::Argv(
            ["docker", "inspect", "{.ID}", "{{"]
                .into_iter()
                .map(ToOwned::to_owned)
                .collect(),
        ),
        brace_escapes: true,
    };
    let mut output = String::from("header");
    super::append_command_previews(&mut output, &[preview]);
    assert!(output.starts_with("header\n  ["));
    assert!(output.contains("docker inspect '{.ID}' '{{'"));
    assert!(output.contains("{{.ID}}` becomes `{.ID}`"));
    assert!(output.contains("{{{{` becomes `{{`"));
}

#[cfg(feature = "schema")]
#[test]
fn preview_schema_keeps_command_untagged_and_brace_flag_optional() {
    let schema = schemars::schema_for!(JobPreview);
    let value = serde_json::to_value(schema).unwrap();
    let properties = &value["properties"];
    assert!(properties["command"].is_object());
    assert!(properties["brace_escapes"].is_object());
    assert!(
        !value["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|field| field == "brace_escapes")
    );
}
