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
fn a_preference_parses_by_its_kebab_name_and_is_off_by_default() {
    assert_eq!(sweep().manifest.prefer, None);
    let text = r#"
[manifest]
name = "n"
on = "edge"
prefer = "least-loaded"
[job]
command = ["true"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    assert_eq!(manifest.manifest.prefer, Some(Prefer::LeastLoaded));
    assert_eq!(Prefer::Coolest.to_string(), "coolest");
    assert!(Manifest::from_toml(&text.replace("least-loaded", "hottest")).is_err());
}

#[test]
fn a_tag_is_available_to_the_command_that_follows_it() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = [7]
[job]
command = ["run", "--out", "runs/{tag}", "--id", "{job_id}", "--host", "{host}"]
tag = "s{seed}"
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(argv[2], "runs/s7");
    assert_eq!(argv[4], "sd-01JX");
    assert_eq!(argv[6], "edge");
}

#[test]
fn a_value_with_spaces_and_metacharacters_stays_one_argv_element() {
    // The whole point of an axis value cannot become a second
    // argument or a second command, however it is spelled.
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
note = ["a b; rm -rf /  $(whoami) 'quoted'"]
[job]
command = ["echo", "{note}"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(argv.len(), 2);
    assert_eq!(argv[1], "a b; rm -rf /  $(whoami) 'quoted'");
}

#[test]
fn an_unknown_variable_is_refused_and_the_message_lists_what_would_work() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = [1]
[job]
command = ["run", "--seed", "{sed}"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    let message = err.to_string();
    assert!(message.contains("{sed}"), "{message}");
    assert!(message.contains("seed"), "{message}");
    assert!(message.contains("job_id"), "{message}");
}

#[test]
fn a_gang_variable_used_in_a_matrix_says_so_rather_than_unknown() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run", "--rank", "{rank}"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    let message = err.to_string();
    assert!(message.contains("gang variable"), "{message}");
}

#[test]
fn doubled_braces_render_as_literals() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["python", "-c", "print(f'{{}}')"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(argv[2], "print(f'{}')");
}

#[test]
fn an_unbalanced_brace_is_an_error_rather_than_silent_truncation() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run", "{seed"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(
        matches!(err, ManifestError::UnbalancedBrace { .. }),
        "{err}"
    );
}

#[test]
fn an_empty_axis_is_refused_because_it_would_expand_to_nothing() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
seed = []
[job]
command = ["run"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(matches!(err, ManifestError::EmptyAxis { .. }), "{err}");
}

#[test]
fn an_axis_may_not_shadow_a_builtin() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
host = ["a", "b"]
[job]
command = ["run", "{host}"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(matches!(err, ManifestError::ReservedAxis { .. }), "{err}");
}

#[test]
fn a_manifest_with_no_matrix_is_one_job() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["sleep", "60"]
"#;
    let jobs = Manifest::from_toml(text).unwrap().expand(256).unwrap();
    assert_eq!(jobs.len(), 1);
    assert!(jobs[0].axes.is_empty());
}

#[test]
fn the_shell_form_is_accepted_and_stays_distinguishable() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = "ls | wc -l"
"#;
    let manifest = Manifest::from_toml(text).unwrap();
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
fn gang_keys_in_a_matrix_manifest_are_refused_rather_than_ignored() {
    // Silently ignoring `workers` would run one job where nine were asked
    // for, which looks like a scheduler bug rather than a manifest one.
    let text = r#"
[manifest]
name = "n"
on = "edge"
workers = 9
[job]
command = ["run"]
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(
        matches!(err, ManifestError::GangKeyInMatrix { .. }),
        "{err}"
    );
}

#[test]
fn a_misspelled_key_is_refused_rather_than_ignored() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
requires = ["gpu"]
[job]
command = ["run"]
"#;
    let err = Manifest::from_toml(text).unwrap_err();
    assert!(matches!(err, ManifestError::Parse { .. }), "{err}");
}

#[test]
fn the_job_count_is_computed_without_building_the_product() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
a = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
b = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
c = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
[job]
command = ["run"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    assert_eq!(manifest.job_count(), 1000);
    let err = manifest.expand(256).unwrap_err();
    assert!(matches!(err, ManifestError::TooManyJobs { .. }), "{err}");
}

#[test]
fn axis_values_may_be_numbers_and_render_without_decoration() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
lr = [0.001, 1.0]
n = [8]
flag = [true]
[job]
command = ["run", "{lr}", "{n}", "{flag}"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(argv[1..], ["0.001", "8", "true"]);
}

#[test]
fn a_self_referential_tag_is_refused() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run"]
tag = "x-{tag}"
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(
        matches!(err, ManifestError::SelfReferentialTag { .. }),
        "{err}"
    );
}

/// A rank override's environment reaches the same `export` as the base
/// job's, so a name the base job could not carry is refused for a rank
/// too, before any rank is placed.
#[test]
fn an_unexportable_rank_env_name_is_refused_at_validation() {
    let text = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge"
workers = 2
coord_port = 5555
[job]
command = ["run"]
env = { GOOD = "1" }
[rank.1]
env = { "BAD-NAME" = "1" }
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(
        matches!(&err, ManifestError::InvalidEnvName { name } if name == "BAD-NAME"),
        "{err}"
    );
}

#[test]
fn an_unexportable_env_name_is_refused_at_parse_time() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[job]
command = ["run"]
env = { "BAD-NAME" = "1" }
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
    assert!(matches!(err, ManifestError::InvalidEnvName { .. }), "{err}");
}

#[test]
fn a_multibyte_character_survives_the_template_parser() {
    let text = r#"
[manifest]
name = "n"
on = "edge"
[matrix]
who = ["wörld"]
[job]
command = ["echo", "héllo {who} ✓"]
"#;
    let manifest = Manifest::from_toml(text).unwrap();
    let jobs = manifest.expand(256).unwrap();
    let rendered = jobs[0].render(&manifest, "sd-01JX", "edge").unwrap();
    let RenderedCommand::Argv(argv) = rendered.command else {
        panic!("expected argv");
    };
    assert_eq!(argv[1], "héllo wörld ✓");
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
    let text = r#"
[manifest]
name = "preview"
on = "edge"
require = ["gpu"]
[matrix]
algo = ["sac"]
value = ["a b; $(touch /tmp/pwned) {host}"]
[job]
command = ["train", "{algo}", "{value}", "{job_id}", "{host}", "{{.ID}}", "{{{{"]
env = { SECRET = "never in preview" }
"#;
    let manifest = Manifest::from_toml(text).unwrap();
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
    let text = r#"
[manifest]
name = "private-preview"
on = "edge"
[matrix]
seed = [1]
[job]
command = ["run", "{seed}"]
cwd = "/private/super-secret{"
env = { TOKEN = "{super-secret-placeholder}" }
"#;
    let manifest = Manifest::from_toml(text).unwrap();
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
    let text = r#"
[manifest]
name = "private-env"
on = "edge"
[job]
command = ["run"]
env = { TOKEN = "super-secret{" }
"#;
    let err = Manifest::from_toml(text).unwrap().expand(256).unwrap_err();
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
    let text = r#"
[manifest]
name = "private-env"
on = "edge"
[job]
command = ["run"]
env = { TOKEN = "{super-secret-placeholder}" }
"#;
    let err = Manifest::from_toml(text).unwrap().validate().unwrap_err();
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
    let text = r#"
[manifest]
name = "shell-preview"
on = "edge"
[job]
command = "printf '%s' '{job_id}' | sed 's/{host}/x/'"
"#;
    let manifest = Manifest::from_toml(text).unwrap();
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
