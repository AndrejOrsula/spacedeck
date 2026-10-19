//! Tests for the `--plan` command previews.

use super::*;

#[test]
fn command_preview_json_resolves_axes_and_shell_form_without_private_fields() {
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "preview-matrix"
on = "edge"
[matrix]
algo = ["ppo"]
[job]
cwd = "/private/work"
env = { SECRET = "do-not-project" }
command = "run --algo {algo} --id {job_id} --host {host}"
"#,
    )
    .expect("matrix manifest");
    let planned = manifest.expand(8).expect("matrix expansion");
    let previews =
        spacedeck::manifest::preview_matrix(&manifest, &planned).expect("command preview");
    let body = preview_json(&previews[0]);

    assert_eq!(body["axes"]["algo"], "ppo");
    assert_eq!(
        body["command"],
        "run --algo ppo --id {job_id} --host {host}"
    );
    assert!(body.get("env").is_none(), "secret environment leaked");
    assert!(body.get("cwd").is_none(), "working directory leaked");
    assert!(body.get("brace_escapes").is_none());
}

#[test]
fn gang_command_preview_keeps_rank_and_rendezvous_symbolic() {
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "preview-gang"
kind = "gang"
on = "edge"
workers = 2
require = ["gpu"]
[job]
env = { SECRET = "do-not-project" }
command = ["train", "{rank}", "{role}", "{host}", "{job_id}", "{coord}", "{{.ID}}"]
"#,
    )
    .expect("gang manifest");
    let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).expect("gang plan");
    let previews = plan.command_previews().expect("gang previews");
    let body = preview_json(&previews[1]);

    assert_eq!(body["rank"], 1);
    assert_eq!(body["require"], serde_json::json!(["gpu"]));
    assert_eq!(
        body["command"],
        serde_json::json!([
            "train", "1", "worker", "{host}", "{job_id}", "{coord}", "{.ID}"
        ])
    );
    assert_eq!(body["brace_escapes"], true);
    assert!(body.get("env").is_none(), "secret environment leaked");
}
