use std::collections::BTreeMap;

use spacedeck::telemetry::HostSample;

use super::{
    CancelAnswer, CancelRequest, CancelSummary, CancelUnreachable, Cancelled, CancelledJob,
    FleetOps, Gated, JobListing, JobRow, Listing, LogChunk, OpsError, OpsFuture, Plan, RunAnswer,
    RunRow, SyncRow, WakeAnswer, WakeRequest,
};

/// A [`FleetOps`] that answers from canned data.
///
/// Not only a test double: it is how the view layer is developed and reviewed
/// without a fleet, and how a reader of these tests can see exactly what a
/// screen looks like for a given state.
#[derive(Debug, Default, Clone)]
pub struct CannedOps {
    /// Every verb `note` was given, so a test can read what was counted.
    pub noted: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    /// What `fleet` returns.
    pub hosts: Vec<HostSample>,
    /// What `jobs` returns.
    pub jobs: Vec<JobRow>,
    /// The hosts `jobs` reports it could not poll, each with why.
    pub unreachable_hosts: Vec<CancelUnreachable>,
    /// What `sync_profiles` returns.
    pub profiles: Vec<SyncRow>,
    /// Log text keyed by job id.
    pub logs: BTreeMap<String, String>,
    /// What `run` returns.
    pub run: Vec<RunRow>,
    /// What `take_run_outcomes` hands over once after a run, as `HttpOps`
    /// does for the hosts that did not run.
    pub run_outcomes: std::sync::Arc<std::sync::Mutex<Vec<spacedeck::contract::HostResult>>>,
    /// Every wake request received, so a test can read whether the first one
    /// was a plan request.
    pub wakes: std::sync::Arc<std::sync::Mutex<Vec<WakeRequest>>>,
    /// Whether `wake` answers with a plan; otherwise it refuses as a source
    /// that takes the defaults does.
    pub plans_wakes: bool,
    /// When set, every call fails with this message.
    pub failure: Option<String>,
}

impl FleetOps for CannedOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(self.hosts.clone()),
            }
        })
    }

    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
        super::jobs_without_diagnostics(self, all)
    }

    fn jobs_with_diagnostics(&self, _all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(JobListing {
                    listing: Listing {
                        rows: self.jobs.clone(),
                        unreachable: self.unreachable_hosts.len(),
                    },
                    unreachable_hosts: self.unreachable_hosts.clone(),
                    retention_warnings: Vec::new(),
                }),
            }
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        _stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
        Box::pin(async move {
            if let Some(message) = &self.failure {
                return Err(message.clone().into());
            }
            let whole = self.logs.get(job).cloned().unwrap_or_default();
            let mut start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(whole.len());
            // A byte offset can land inside a multi-byte character, where a
            // slice panics; skip to the next whole one. `whole.len()` is
            // always a boundary, so this ends.
            while !whole.is_char_boundary(start) {
                start += 1;
            }
            let text = whole[start..].to_owned();
            Ok(LogChunk {
                next_offset: whole.len() as u64,
                text,
                generation: 0,
            })
        })
    }

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.profiles.clone()
    }

    // The canned backend knows no inventory, so it answers with the name it
    // was given: enough for a test to assert that the effect carried the host
    // the cursor was on.
    fn ssh_target(&self, host: &str) -> Option<String> {
        Some(host.to_owned())
    }

    fn note(&self, verb: &str) {
        if let Ok(mut noted) = self.noted.lock() {
            noted.push(verb.to_owned());
        }
    }

    fn run<'a>(
        &'a self,
        _host_set: &'a str,
        _command: &'a [String],
        _cwd: Option<&'a str>,
        _env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(RunAnswer::Rows(self.run.clone())),
            }
        })
    }

    fn take_run_outcomes(&self) -> Vec<spacedeck::contract::HostResult> {
        self.run_outcomes
            .lock()
            .map(|mut outcomes| std::mem::take(&mut *outcomes))
            .unwrap_or_default()
    }

    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        Box::pin(async move {
            if let Some(message) = &self.failure {
                return Err(message.clone().into());
            }
            if let Ok(mut wakes) = self.wakes.lock() {
                wakes.push(request.clone());
            }
            if !self.plans_wakes {
                return Err(OpsError::unsupported("wake"));
            }
            Ok(Gated::Plan(Plan {
                token: "canned-wake-plan".to_owned(),
                expires_at: 0,
                action: "wake".to_owned(),
                summary: format!("wake host {}", request.host),
                hosts: vec![request.host.clone()],
                next_step: "press y to wake it".to_owned(),
                jobs: None,
                run_id: None,
                request: request.clone(),
            }))
        })
    }

    fn cancel<'a>(
        &'a self,
        request: &'a CancelRequest,
    ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
        Box::pin(async move {
            if let Some(message) = &self.failure {
                return Err(message.clone().into());
            }
            Ok(Gated::Completed(Cancelled {
                schema: "spacedeck/v1".to_owned(),
                ok: true,
                cancelled: vec![CancelledJob {
                    host: "canned".to_owned(),
                    job_id: request.job.clone(),
                    outcome: format!("cancelled {}", request.job),
                }],
                summary: CancelSummary {
                    total: 1,
                    not_stopped: 0,
                },
                unreachable: Vec::new(),
            }))
        })
    }
}
