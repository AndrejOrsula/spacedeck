//! Read-only legacy token migration inspection.

use std::collections::BTreeSet;

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::token::{MigrationPlan, TokenAuthority};
use spacedeck::{Config, Host, Inventory};

use crate::Cli;
use crate::error::CliError;

#[derive(Debug, Args)]
pub(crate) struct MigrationArgs {
    /// Exact inventory name of an old authority; repeat for the complete old authority set.
    #[arg(long = "legacy-authority", required = true, value_name = "HOST")]
    authorities: Vec<String>,
    /// Existing namespace of the legacy claims; must match the configured destination.
    #[arg(long, value_name = "NAMESPACE")]
    namespace: String,
    /// Attest that every legacy writer has already been fenced by the operator.
    ///
    /// This command does not fence writers or perform cutover. Omission refuses
    /// the request before contacting an authority.
    #[arg(long)]
    writers_fenced: bool,
}

pub(crate) async fn run(cli: &Cli, args: &MigrationArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = crate::load(cli)?;
    let (authority, hosts) = inputs(args, &config, &inventory)?;
    let transport = crate::transport(&config, false);
    let client = spacedeck::jobs::JobClient::new(&transport);
    let scan =
        spacedeck::token_migration::scan_legacy_authorities(&client, &hosts, &args.namespace)
            .await?;
    let plan = spacedeck::token::plan_legacy_migration_from_scan(
        authority,
        &args.authorities,
        &scan,
        args.writers_fenced,
    )?;
    if cli.json {
        let mut answer = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": plan.ready_to_cutover,
            "command": "config token-migration-plan",
            "scan": scan,
            "plan": plan,
        });
        if !plan.ready_to_cutover {
            answer["error"] = serde_json::json!(
                "conflicting legacy claims require operator resolution before cutover"
            );
        }
        println!("{answer}");
    } else {
        print_plan(&plan, scan.scanned_authorities.len());
    }
    Ok(if plan.ready_to_cutover {
        ExitCode::Success
    } else {
        ExitCode::Usage
    })
}

fn inputs(
    args: &MigrationArgs,
    config: &Config,
    inventory: &Inventory,
) -> Result<(TokenAuthority, Vec<Host>), String> {
    if !args.writers_fenced {
        return Err("legacy writers must be fenced first; --writers-fenced attests that the operator completed fencing".to_owned());
    }
    let authority = config.token_authority.clone().ok_or_else(|| {
        "configure [token_authority] before planning migration; no destination is inferred"
            .to_owned()
    })?;
    authority.validate().map_err(|error| error.to_string())?;
    if args.namespace != authority.namespace {
        return Err("legacy namespace must equal [token_authority].namespace; migration cannot reset the namespace".to_owned());
    }
    if args.authorities.is_empty() || args.authorities.len() > config.limits.max_hosts_per_op {
        return Err(format!(
            "declare between 1 and {} legacy authorities; partial scans cannot be merged",
            config.limits.max_hosts_per_op
        ));
    }
    let mut seen = BTreeSet::new();
    let mut hosts = Vec::with_capacity(args.authorities.len());
    for name in &args.authorities {
        if !seen.insert(name) {
            return Err(format!("legacy authority {name:?} was declared twice"));
        }
        let host = inventory
            .hosts()
            .iter()
            .find(|host| &host.name == name)
            .ok_or_else(|| {
                format!("legacy authority {name:?} must be an exact inventory host name")
            })?;
        if host.is_no_exec() {
            return Err(format!(
                "legacy authority {name:?} denies execution required for its read-only scan"
            ));
        }
        hosts.push(host.clone());
    }
    Ok((authority, hosts))
}

fn print_plan(plan: &MigrationPlan, authority_count: usize) {
    println!(
        "Scanned {authority_count} legacy authorities: {} mergeable claims, {} conflicts.",
        plan.claims.len(),
        plan.conflicts.len()
    );
    println!(
        "Proposed authority: {} (namespace {:?}).",
        plan.authority.locator, plan.authority.namespace
    );
    for conflict in &plan.conflicts {
        println!("Conflicting digest {:?}:", conflict.digest);
        for owner in &conflict.owners {
            println!("  {owner:?}");
        }
    }
    if plan.ready_to_cutover {
        println!("Read-only plan ready for operator review; cutover has not run.");
    } else {
        println!("Resolve conflicting claims before cutover; no winner was selected.");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn fixture() -> (Config, Inventory) {
        Inventory::from_toml(
            r#"
[token_authority]
locator = "new"
machine_id = "pinned-machine"
namespace = "fleet"
[hosts.new]
[hosts.old_a]
[hosts.old_b]
[hosts.denied]
tags = ["no-exec"]
"#,
        )
        .unwrap()
    }

    fn request() -> MigrationArgs {
        MigrationArgs {
            authorities: vec!["old_b".to_owned(), "old_a".to_owned()],
            namespace: "fleet".to_owned(),
            writers_fenced: true,
        }
    }

    #[test]
    fn migration_preserves_explicit_inventory_order_and_destination_identity() {
        let (config, inventory) = fixture();
        let (authority, hosts) = inputs(&request(), &config, &inventory).unwrap();
        assert_eq!(authority.locator, "new");
        assert_eq!(authority.machine_id, "pinned-machine");
        assert_eq!(
            hosts
                .iter()
                .map(|host| host.name.as_str())
                .collect::<Vec<_>>(),
            ["old_b", "old_a"]
        );
    }

    #[test]
    fn migration_refuses_incomplete_unsafe_or_changed_evidence_before_scanning() {
        let (config, inventory) = fixture();
        for (names, fragment) in [
            (vec!["@all"], "exact inventory"),
            (vec!["outside"], "exact inventory"),
            (vec!["denied"], "denies execution"),
            (vec!["old_a", "old_a"], "twice"),
            (vec![], "between 1"),
        ] {
            let mut args = request();
            args.authorities = names.into_iter().map(str::to_owned).collect();
            assert!(
                inputs(&args, &config, &inventory)
                    .unwrap_err()
                    .contains(fragment)
            );
        }
        let mut args = request();
        args.namespace = "fresh".to_owned();
        assert!(
            inputs(&args, &config, &inventory)
                .unwrap_err()
                .contains("cannot reset")
        );
        args.namespace = "fleet".to_owned();
        args.writers_fenced = false;
        assert!(
            inputs(&args, &config, &inventory)
                .unwrap_err()
                .contains("fenced first")
        );
    }
}
