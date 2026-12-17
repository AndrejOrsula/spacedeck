use serde_json::{Value, json};

use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract;
use spacedeck::contract::Summary;
use spacedeck::inventory::Host;
use spacedeck::plan::Plan;
use spacedeck::workflow::Response;

pub(super) fn print_plan(cli: &crate::Cli, plan: &Plan) {
    if cli.json {
        print_json(&json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": plan.action,
            "confirmation_required": true,
            "plan_token": plan.token,
            "expires_at": plan.expires_at,
            "action": plan.action,
            "summary": plan.summary,
            "hosts": plan.hosts,
            "next_step": format!("call the same command with --plan-token {}", plan.token),
        }));
    } else {
        outln!("plan: {}", plan.summary);
        outln!("host: {}", plan.hosts.join(", "));
        outln!("plan token: {}", plan.token);
        outln!("expires: {}", plan.expires_at);
        outln!("repeat with --plan-token {} to execute", plan.token);
    }
}

pub(super) fn print_response(cli: &crate::Cli, action: &str, response: &Response) {
    if cli.json {
        print_json(&json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": action,
            "workflow": response,
        }));
    } else if let Some(lease) = &response.lease {
        outln!(
            "{}: {} ({})",
            response.host,
            lease.state,
            response.machine_id
        );
    } else {
        outln!("{}: no workflow lease", response.host);
    }
}

pub(super) fn print_json(value: &Value) {
    // Keep stdout a single contract value. No private request material reaches
    // this function: workflow contexts are public by protocol definition.
    outln!("{value}");
}

pub(super) fn record_success(action: &str, host: &Host, argv: Vec<String>) {
    crate::record(
        &AuditEntry::new(Face::Cli, action)
            .on(&host.name)
            .hosts(vec![host.name.clone()])
            .argv(argv),
    );
}

pub(super) fn record_copy_outcome(action: &str, host: &Host, argv: Vec<String>, ok: bool) {
    if ok {
        record_success(action, host, argv);
        return;
    }
    crate::record(
        &AuditEntry::new(Face::Cli, action)
            .on(&host.name)
            .hosts(vec![host.name.clone()])
            .argv(argv)
            .summary(Summary {
                total: 1,
                failed: 1,
                ..Summary::default()
            }),
    );
}

pub(super) fn safe_argv<const N: usize>(parts: [&str; N]) -> Vec<String> {
    parts.into_iter().map(str::to_owned).collect()
}

pub(super) fn submit_safe_argv(stage: &str, external_work: bool) -> Vec<String> {
    let mut argv = vec![
        "--lease".to_owned(),
        "<public-context>".to_owned(),
        "--stage".to_owned(),
        stage.to_owned(),
    ];
    if external_work {
        argv.push("--external-work".to_owned());
    }
    argv.extend(["--argv".to_owned(), "<private>".to_owned()]);
    argv
}
