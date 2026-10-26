use std::path::PathBuf;

use clap::{Args, Subcommand};

/// `spacedeck workflow` subcommands.
#[derive(Debug, Subcommand)]
pub enum WorkflowCommand {
    /// Read target identity and current ownership without changing state.
    Query(WorkflowQueryArgs),
    /// Acquire ownership from a bounded private request file.
    Acquire(WorkflowAcquireArgs),
    /// Extend the matching ownership lease.
    Renew(WorkflowRenewArgs),
    /// Revoke the generation and wait for guarded writers to stop.
    Fence(WorkflowLeaseArgs),
    /// Release ownership after all guarded stages have finished.
    Release(WorkflowLeaseArgs),
    /// Submit one zero-slot detached job under a workflow lease.
    Submit(WorkflowSubmitArgs),
    /// Push one immutable workflow source directory under a workflow lease.
    Copy(WorkflowCopyArgs),
}

/// Arguments shared by the read-only query.
#[derive(Debug, Args)]
pub struct WorkflowQueryArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
}

/// Arguments for `workflow acquire`.
#[derive(Debug, Args)]
pub struct WorkflowAcquireArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Private JSON acquisition request, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub request: PathBuf,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for lease operations that have no additional scalar.
#[derive(Debug, Args)]
pub struct WorkflowLeaseArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow renew`.
#[derive(Debug, Args)]
pub struct WorkflowRenewArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// New idle lease duration in seconds.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = spacedeck::workflow::DEFAULT_TTL_SECONDS
    )]
    pub ttl_seconds: u32,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow submit`.
#[derive(Debug, Args)]
pub struct WorkflowSubmitArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Stable stage identity used by target supervision and job attribution.
    #[arg(long, value_name = "ID")]
    pub stage: String,
    /// Optional preassigned job id for lost-response reconciliation.
    #[arg(long, value_name = "JOB_ID")]
    pub job_id: Option<String>,
    /// Mark this stage as external work. The target proves completion only
    /// after a normal exit 0 and descendant-tree quiescence; failure,
    /// interruption, controller loss, or reboot stays indeterminate until a
    /// daemon-specific terminal proof exists.
    #[arg(long)]
    pub external_work: bool,
    /// Command argv. Put `--` before a command whose first word starts `-`.
    #[arg(
        value_name = "ARGV",
        trailing_var_arg = true,
        allow_hyphen_values = true,
        required = true,
        num_args = 1..
    )]
    pub command: Vec<String>,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow copy`.
#[derive(Debug, Args)]
pub struct WorkflowCopyArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Stable stage identity used by target supervision.
    #[arg(long, value_name = "ID")]
    pub stage: String,
    /// Immutable local workflow source directory.
    #[arg(long, value_name = "DIR")]
    pub source: String,
    /// Target destination directory.
    #[arg(long, value_name = "PATH")]
    pub destination: String,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}
