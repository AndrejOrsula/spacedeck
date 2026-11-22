//! Job metadata reads, single and batched, and the legacy prune built on them.

use std::fmt::Write as _;

use base64::Engine as _;

use crate::inventory::Host;
use crate::job::{JobId, JobMeta, StateRoot};
use crate::launch;
use crate::launch::{PruneCandidate, PruneIdentity};

use super::{HostContext, JobClient, JobClientError};
use crate::contract;
use base64::engine::general_purpose;

fn prune_protocol_error(host: &Host, message: String) -> JobClientError {
    JobClientError::RemoteFailed {
        operation: "prune retention protocol".to_owned(),
        host: host.name.clone(),
        exit: 0,
        stderr: message,
    }
}

impl JobClient<'_> {
    /// Reads one job's `meta.json`.
    ///
    /// # Errors
    ///
    /// [`JobClientError::NoSuchJob`] only when the target affirmatively reports
    /// that there is no record, [`JobClientError::CorruptMetadata`] when there
    /// is one and it cannot be read or is not readable as a record,
    /// [`JobClientError::SchemaMismatch`] when it names a contract this client
    /// does not speak, and [`JobClientError::RemoteFailed`] or
    /// [`JobClientError::Transport`] when the read itself did not complete.
    pub async fn meta(&self, host: &Host, id: &JobId) -> Result<JobMeta, JobClientError> {
        let context = self.context(host).await?;
        // Absent and unreadable are different facts and used to be the same
        // error. An empty answer was taken to mean "no such job", but
        // `cat` of a record it may not open writes nothing and exits 1, and a
        // decoder that produced no script runs `eval ""` and exits 0 having
        // done nothing: either way a running job was reported gone, and the
        // callers that skip, forget or stop reclaiming a job act on that.
        // Absence is now something the target has to say, and it says it out
        // of band: a distinct exit status plus a marker on stderr, never a
        // line on stdout, where a damaged record could print the same thing.
        let out = match self
            .exec(
                host,
                &context,
                "meta read",
                &meta_read_script(&context.state_root, id),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(JobClientError::RemoteFailed {
                exit: META_UNREADABLE_EXIT,
                stderr,
                ..
            }) => {
                return Err(JobClientError::CorruptMetadata {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: format!("the record exists but could not be read: {stderr}"),
                });
            }
            // Both halves, so an exit 72 that some other layer produced is a
            // failed read rather than a job declared gone. The marker is
            // matched per line: a login shell may write its own noise first.
            Err(JobClientError::RemoteFailed {
                exit: META_ABSENT_EXIT,
                stderr,
                ..
            }) if stderr.lines().any(|line| line.trim() == META_ABSENT_MARKER) => {
                return Err(JobClientError::NoSuchJob {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: "the target reports no meta.json for this job".to_owned(),
                });
            }
            Err(error) => return Err(error),
        };
        parse_meta_record(host, id, &out)
    }

    /// Removes old verified legacy jobs. Coordinated and unrecognized jobs
    /// require authority-aware retention and cause this operation to fail.
    ///
    /// The architecture's "garbage-collected on next contact", which nothing was doing. Best
    /// effort by nature: a host that cannot be reached simply keeps its
    /// directories until it can be.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Transport`] when the host cannot answer,
    /// [`JobClientError::RemoteFailed`] for a malformed retention frame or a
    /// target-side recheck/removal failure, [`JobClientError::NoSuchJob`] or
    /// [`JobClientError::CorruptMetadata`] when a legacy candidate's metadata
    /// is absent or unreadable, and [`JobClientError::SchemaMismatch`] when it
    /// does not carry the exact legacy schema/run-id pairing.
    pub async fn prune(&self, host: &Host, days: u32) -> Result<usize, JobClientError> {
        let candidates = self.prune_candidates(host, days).await?;
        if let Some(candidate) = candidates
            .iter()
            .find(|candidate| candidate.identity != PruneIdentity::Legacy)
        {
            return Err(prune_protocol_error(
                host,
                format!(
                    "job {} is coordinated or has unknown identity; retention authority required",
                    candidate.job_id
                ),
            ));
        }
        // Every candidate's whole record is parsed here before anything is
        // removed; the target-side identity check is a `sed` over line one and
        // cannot see a record that is damaged further in. That check used to
        // cost one exec per candidate. The records now arrive in framed
        // batches (`meta_records`), each judged exactly as `meta` would judge
        // it and in candidate order, so the first failure, and therefore what
        // is pruned, is unchanged; only the round trips are not.
        let ids: Vec<JobId> = candidates
            .iter()
            .map(|candidate| candidate.job_id.clone())
            .collect();
        self.check_meta_records(host, &ids, |id, metadata| {
            if metadata.job_id != *id
                || metadata.schema != contract::SCHEMA
                || metadata.run_id.is_some()
            {
                return Err(prune_protocol_error(
                    host,
                    format!(
                        "job {id} metadata does not match its verified legacy candidate identity"
                    ),
                ));
            }
            Ok(())
        })
        .await?;
        self.prune_selected_candidates(host, days, &candidates)
            .await
    }

    /// Reads every job's `meta.json` in framed batches and hands each record,
    /// judged exactly as [`Self::meta`] judges it, to `check` in `ids` order.
    ///
    /// The first failure — a record that is absent, unreadable or damaged, or
    /// one `check` refuses — ends the walk, so it is the same failure one read
    /// per job would have met first; only the round trips differ. A record too
    /// large to share a frame, or one the batch could not read, is read on its
    /// own, so its failure is the single read's.
    pub(crate) async fn check_meta_records(
        &self,
        host: &Host,
        ids: &[JobId],
        mut check: impl FnMut(&JobId, JobMeta) -> Result<(), JobClientError>,
    ) -> Result<(), JobClientError> {
        if ids.is_empty() {
            return Ok(());
        }
        let context = self.context(host).await?;
        let mut next = 0;
        while next < ids.len() {
            let end = (next + launch::MAX_PRUNE_BATCH).min(ids.len());
            let records = self.meta_records(host, &context, &ids[next..end]).await?;
            for (id, record) in ids[next..].iter().zip(&records) {
                let metadata = self.judge_meta_record(host, id, record).await?;
                check(id, metadata)?;
            }
            next += records.len();
        }
        Ok(())
    }

    /// Reads every job's `meta.json` in framed batches and answers, per id and
    /// in `ids` order, what [`Self::meta`] would have answered for it.
    ///
    /// Unlike [`Self::check_meta_records`] a record's own failure does not end
    /// the walk: it is that id's answer, for a caller that decides per record.
    /// Only a batch exec that fails fails the whole read, as the first single
    /// read to fail that way would have.
    pub(super) async fn meta_each(
        &self,
        host: &Host,
        ids: &[JobId],
    ) -> Result<Vec<Result<JobMeta, JobClientError>>, JobClientError> {
        let mut answers = Vec::with_capacity(ids.len());
        if ids.is_empty() {
            return Ok(answers);
        }
        let context = self.context(host).await?;
        let mut next = 0;
        while next < ids.len() {
            let end = (next + launch::MAX_PRUNE_BATCH).min(ids.len());
            let records = self.meta_records(host, &context, &ids[next..end]).await?;
            for (id, record) in ids[next..].iter().zip(&records) {
                answers.push(self.judge_meta_record(host, id, record).await);
            }
            next += records.len();
        }
        Ok(answers)
    }

    /// What [`Self::meta`] answers for one batched record.
    async fn judge_meta_record(
        &self,
        host: &Host,
        id: &JobId,
        record: &MetaRecord,
    ) -> Result<JobMeta, JobClientError> {
        match record {
            MetaRecord::Present(text) => parse_meta_record(host, id, text),
            // A record too large to share a frame, or one the batch could not
            // read, is read on its own: the single read's failure names what
            // the target saw, which the batch's fixed reason does not.
            MetaRecord::Large | MetaRecord::Unreadable(_) => self.meta(host, id).await,
            MetaRecord::Absent => Err(JobClientError::NoSuchJob {
                id: id.to_string(),
                host: host.name.clone(),
                message: "the target reports no meta.json for this job".to_owned(),
            }),
        }
    }

    /// Reads the `meta.json` of a prefix of `ids` in one exec.
    ///
    /// The answer always covers at least the first id and stops early before
    /// the record that would take it past [`META_BATCH_BUDGET_BYTES`], frames
    /// and envelope included, so the response stays well inside the
    /// transport's output ceiling however many ids were asked for; the caller
    /// asks again from where it stopped. Each
    /// record is classified with the same walk as [`meta_read_script`].
    async fn meta_records(
        &self,
        host: &Host,
        context: &HostContext,
        ids: &[JobId],
    ) -> Result<Vec<MetaRecord>, JobClientError> {
        let out = self
            .exec(
                host,
                context,
                "meta batch read",
                &meta_batch_read_script(&context.state_root, ids),
                None,
            )
            .await?;
        parse_meta_batch(&out, ids).map_err(|message| JobClientError::RemoteFailed {
            operation: "meta batch read".to_owned(),
            host: host.name.clone(),
            exit: 0,
            stderr: message,
        })
    }

    /// Lists bounded expired target jobs with their proven identity.
    pub(crate) async fn prune_candidates(
        &self,
        host: &Host,
        days: u32,
    ) -> Result<Vec<PruneCandidate>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "prune candidates",
                &launch::prune_candidates_script(&context.state_root, days),
                None,
            )
            .await?;
        launch::parse_prune_candidates(&out).map_err(|message| prune_protocol_error(host, message))
    }

    /// Deletes selected legacy or authority-approved coordinated candidates.
    ///
    /// The target repeats age, active-index, directory, ended-marker and exact
    /// identity checks immediately before removal. Batches cap the command
    /// size and a count mismatch is a retention failure.
    pub(crate) async fn prune_selected_candidates(
        &self,
        host: &Host,
        days: u32,
        candidates: &[PruneCandidate],
    ) -> Result<usize, JobClientError> {
        if candidates.is_empty() {
            return Ok(0);
        }
        if candidates.len() > launch::MAX_PRUNE_CANDIDATES
            || candidates
                .iter()
                .any(|candidate| candidate.identity == PruneIdentity::Unknown)
        {
            return Err(prune_protocol_error(
                host,
                "invalid or over-limit selected prune candidates".to_owned(),
            ));
        }
        let context = self.context(host).await?;
        let mut removed = 0;
        for batch in candidates.chunks(launch::MAX_PRUNE_BATCH) {
            let script = launch::prune_selected_script(&context.state_root, days, batch)
                .ok_or_else(|| prune_protocol_error(host, "invalid prune batch".to_owned()))?;
            let out = self
                .exec(host, &context, "prune selected", &script, None)
                .await?;
            let count = launch::parse_prune_selected(&out, batch.len())
                .map_err(|message| prune_protocol_error(host, message))?;
            removed += count;
        }
        Ok(removed)
    }
}

/// The one line [`meta_read_script`] writes to stderr, alongside
/// [`META_ABSENT_EXIT`], when a job has no `meta.json`.
///
/// It used to be the whole answer, on stdout with exit 0, which is also where
/// `cat` puts the record: a damaged `meta.json` whose content was this line
/// read as "no such job". Stdout is now only ever file content, and absence
/// needs both the exit status and this line, so neither a record nor a stray
/// exit 72 from something else can stand in for it.
pub(super) const META_ABSENT_MARKER: &str = "spacedeck-meta=absent";

/// The exit [`meta_read_script`] uses for a job with no `meta.json`, reached
/// only after the walk from the state root proved the path searchable. The
/// success path exits 0 straight after `cat`, so no file content selects it.
pub(super) const META_ABSENT_EXIT: i32 = 72;

/// The exit [`meta_read_script`] uses for a record that is there and cannot be
/// read: the file itself, or a directory on its path that cannot be searched.
pub(super) const META_UNREADABLE_EXIT: i32 = 71;

/// Every directory from `/` down to `state_root`'s `jobs` directory, in the
/// order a path lookup traverses them.
///
/// `[ -e ]` is false for anything under a directory the reader may not
/// search, so an existence test proves absence only once every directory
/// above it is known to be searchable, including those above the state root:
/// a home or scratch directory that lost its search bit hides the whole state
/// root exactly as deleting it would.
///
/// A state root that is not absolute (a configured relative `state_root`)
/// resolves against the target shell's working directory, which the client
/// does not know, so its ancestors cannot be named from `/`. Its walk starts
/// at `.` and descends through each of its own components instead: a working directory that cannot be searched hides the
/// relative root just as an unsearchable ancestor hides an absolute one.
pub(super) fn state_root_walk(state_root: &StateRoot) -> Vec<String> {
    let root = state_root.path();
    let absolute = root.starts_with('/');
    let mut walk = vec![if absolute { "/" } else { "." }.to_owned()];
    let mut prefix = String::new();
    for component in root.split('/').filter(|component| !component.is_empty()) {
        if absolute || !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        walk.push(prefix.clone());
    }
    walk.push(format!("{root}/jobs"));
    walk
}

/// A POSIX sh function, `sd_walk`, that walks [`state_root_walk`] and then
/// any further paths given as arguments, stopping at the first that is not a
/// searchable directory.
///
/// It returns 0 when every component is a searchable directory, 1 at a
/// component that does not exist (whose parent was searchable, so nothing
/// under it can exist either), 2 at a directory that cannot be searched and 3
/// at a component that exists and is not a directory, including a dangling
/// symlink. `SD_P` names the component it stopped at.
fn state_root_walk_function(state_root: &StateRoot) -> String {
    use crate::render::sh_quote;
    let walk = state_root_walk(state_root)
        .iter()
        .map(|path| sh_quote(path))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "sd_walk() {{\n  \
           for SD_P in {walk} \"$@\"; do\n    \
             if [ -d \"$SD_P\" ]; then\n      \
               [ -x \"$SD_P\" ] && continue\n      \
               return 2\n    \
             fi\n    \
             if [ -e \"$SD_P\" ] || [ -L \"$SD_P\" ]; then return 3; fi\n    \
             return 1\n  \
           done\n  \
           return 0\n\
         }}\n"
    )
}

/// The deterministic-retry probe behind [`JobClient::existing_job_state`].
///
/// `[ -e ]` is false both for a path that is not there and for one under a
/// directory that cannot be searched, and only the first means the job never
/// launched: a partial gang retry reads `absent` as "launch this rank again".
/// So every directory from `/` to the `jobs` directory is walked first, as
/// [`meta_read_script`] does; a component that exists but cannot be searched,
/// or is not a directory, is indeterminate. A genuinely missing component is
/// absent, because nothing under it can exist.
pub(super) fn existing_job_probe_script(state_root: &StateRoot, id: &JobId) -> String {
    use crate::render;
    format!(
        "{walk}\
         sd_walk && SD_W=0 || SD_W=$?\n\
         case $SD_W in\n  \
           0) ;;\n  \
           1) printf 'result=absent\\n'; exit 0 ;;\n  \
           *) printf 'result=indeterminate\\n'; exit 0 ;;\n\
         esac\n\
         SD_D={dir}; if [ -L \"$SD_D\" ]; then printf 'result=indeterminate\\n'; \
         elif [ -d \"$SD_D\" ]; then printf 'result=present\\n'; \
         elif [ -e \"$SD_D\" ]; then printf 'result=indeterminate\\n'; \
         else printf 'result=absent\\n'; fi\n",
        walk = state_root_walk_function(state_root),
        dir = render::sh_quote(&state_root.job_dir(id)),
    )
}

/// Reads one job's `meta.json`, or says affirmatively that there is none.
///
/// `[ -e ]` is false for a file behind a directory the reader may not search,
/// or behind a path component that is not a directory at all, exactly as for
/// a file that does not exist. So absence is reported only when the walk from
/// `/` down ([`state_root_walk`]) reaches a component that is missing, or
/// reaches the job directory itself, through searchable directories only.
///
/// A record that is there but is not a regular file — a FIFO, a symbolic
/// link — is unreadable and never opened: reading a FIFO would block.
pub(super) fn meta_read_script(state_root: &StateRoot, id: &JobId) -> String {
    use crate::render;
    let job_dir = state_root.job_dir(id);
    format!(
        "SD_F={file}\n\
         if [ -e \"$SD_F\" ] || [ -L \"$SD_F\" ]; then\n  \
           if [ -L \"$SD_F\" ] || [ ! -f \"$SD_F\" ]; then\n    \
             printf '%s is not a regular file\\n' \"$SD_F\" >&2; exit {unreadable}\n  \
           fi\n  \
           cat -- \"$SD_F\" || exit {unreadable}\n  \
           exit 0\n\
         fi\n\
         {walk}\
         sd_walk {dir} && SD_W=0 || SD_W=$?\n\
         case $SD_W in\n  \
           2) printf '%s exists but cannot be searched\\n' \"$SD_P\" >&2; exit {unreadable} ;;\n  \
           3) printf '%s exists but is not a directory\\n' \"$SD_P\" >&2; exit {unreadable} ;;\n\
         esac\n\
         printf '%s\\n' {marker} >&2\n\
         exit {absent}\n",
        file = render::sh_quote(&format!("{job_dir}/meta.json")),
        walk = state_root_walk_function(state_root),
        dir = render::sh_quote(&job_dir),
        unreadable = META_UNREADABLE_EXIT,
        absent = META_ABSENT_EXIT,
        marker = render::sh_quote(META_ABSENT_MARKER),
    )
}

/// Parses one `meta.json` as [`JobClient::meta`] reads it.
///
/// Shared by the single read and the batched one, so the two can never
/// disagree about what a damaged or foreign record is.
pub(super) fn parse_meta_record(
    host: &Host,
    id: &JobId,
    out: &str,
) -> Result<JobMeta, JobClientError> {
    let meta: JobMeta = serde_json::from_str(out).map_err(|e| JobClientError::CorruptMetadata {
        id: id.to_string(),
        host: host.name.clone(),
        message: if out.trim().is_empty() {
            "the target returned no record and did not report it absent".to_owned()
        } else {
            e.to_string()
        },
    })?;
    // The field exists "so an older client can refuse a newer layout"
    // (`JobMeta::schema`), and until now nothing read it — a promise of
    // forward compatibility that would have been discovered as a
    // misinterpretation instead of a refusal. Compared rather than parsed:
    // the contract is one string, and a client that does not recognise it
    // has nothing to fall back on.
    if !meta.is_supported_version() {
        return Err(JobClientError::SchemaMismatch {
            id: id.to_string(),
            host: host.name.clone(),
            found: meta.schema,
            expected: contract::SCHEMA,
        });
    }
    // The directory names the job, and the record must agree: a copied or
    // misplaced record would otherwise be acted on as the job asked for.
    if meta.job_id != *id {
        return Err(JobClientError::CorruptMetadata {
            id: id.to_string(),
            host: host.name.clone(),
            message: format!("the record is for job {}, not {id}", meta.job_id),
        });
    }
    Ok(meta)
}

/// Bytes of a [`meta_batch_read_script`] answer, envelope and frames
/// together, after which it stops and leaves the rest for the next exec.
pub(super) const META_BATCH_BUDGET_BYTES: usize = 2 << 20;

/// One job's answer in a [`meta_batch_read_script`] frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum MetaRecord {
    /// The file's content, decoded exactly as a single read's stdout would be.
    Present(String),
    /// Its frame could not fit in [`META_BATCH_BUDGET_BYTES`] even alone; to
    /// be read on its own, so batching never makes a record unreadable that a
    /// single read could return.
    Large,
    /// Affirmatively absent, by the same walk as [`meta_read_script`].
    Absent,
    /// There, and not readable; the reason names which part failed.
    Unreadable(&'static str),
}

/// Reads several jobs' `meta.json` in one exec, in the order given.
///
/// Each record is base64 on one line, so no file content can forge a frame,
/// and absence and unreadability are frame fields rather than stdout text.
/// The walk per job is [`meta_read_script`]'s.
///
/// The whole answer stays within [`META_BATCH_BUDGET_BYTES`]. The envelope is
/// reserved up front, and each frame is written only if it fits in what is
/// left; otherwise the answer ends there, after at least one record, and the
/// count line says how many came back. A record's encoded size is known from
/// its raw size (`wc -c`) before it is encoded, so a record whose frame
/// could not fit even alone is answered `large` without being read into the
/// target shell. A file that grew between the two reads is `large` as well.
/// POSIX sh, no `pipefail`: the only pipeline strips the line breaks GNU
/// `base64` inserts, and it reads a variable.
pub(super) fn meta_batch_read_script(state_root: &StateRoot, ids: &[JobId]) -> String {
    use crate::render;
    let budget = META_BATCH_BUDGET_BYTES;
    // The version line, and the largest count line this answer can carry.
    let envelope = "meta-batch-v1\n".len() + format!("count\t{}\ncomplete\n", ids.len()).len();
    let mut s = String::new();
    let _ = writeln!(s, "SD_BASE={envelope}; SD_OUT=$SD_BASE; SD_N=0");
    let _ = writeln!(s, "printf 'meta-batch-v1\\n'");
    s.push_str(&state_root_walk_function(state_root));
    let _ = writeln!(
        s,
        "sd_end() {{ printf 'count\\t%s\\ncomplete\\n' \"$SD_N\"; exit 0; }}"
    );
    // Ends the answer when a frame of $1 bytes would take it over budget,
    // unless nothing has been written yet.
    let _ = writeln!(
        s,
        "sd_fit() {{ if [ \"$SD_N\" -gt 0 ] && [ $((SD_OUT + $1)) -gt {budget} ]; then sd_end; fi; }}"
    );
    // `record\t<id>\t<kind>[\t<data>]\n`, accounted before it is written.
    let _ = writeln!(s, "sd_frame() {{");
    let _ = writeln!(
        s,
        "  if [ \"$#\" -gt 2 ]; then SD_Z=$((${{#1}} + ${{#2}} + ${{#3}} + 10)); else SD_Z=$((${{#1}} + ${{#2}} + 9)); fi"
    );
    let _ = writeln!(s, "  sd_fit \"$SD_Z\"");
    let _ = writeln!(
        s,
        "  if [ \"$#\" -gt 2 ]; then printf 'record\\t%s\\t%s\\t%s\\n' \"$1\" \"$2\" \"$3\"; else printf 'record\\t%s\\t%s\\n' \"$1\" \"$2\"; fi"
    );
    let _ = writeln!(s, "  SD_OUT=$((SD_OUT + SD_Z)); SD_N=$((SD_N + 1))");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_meta() {{");
    let _ = writeln!(s, "  SD_F=\"$2/meta.json\"");
    let _ = writeln!(s, "  if [ -e \"$SD_F\" ] || [ -L \"$SD_F\" ]; then");
    // Never opened unless it is a regular file: a FIFO would block the read,
    // and the launcher only ever renames a regular file into place.
    let _ = writeln!(
        s,
        "    if [ -L \"$SD_F\" ] || [ ! -f \"$SD_F\" ]; then sd_frame \"$1\" unreadable type; return 0; fi"
    );
    let _ = writeln!(
        s,
        "    SD_S=$(wc -c 2>/dev/null <\"$SD_F\") || {{ sd_frame \"$1\" unreadable read; return 0; }}"
    );
    // BSD `wc` pads the count with blanks.
    let _ = writeln!(s, "    SD_S=${{SD_S##* }}");
    let _ = writeln!(
        s,
        "    case $SD_S in ''|*[!0-9]*) sd_frame \"$1\" unreadable read; return 0 ;; esac"
    );
    let _ = writeln!(s, "    SD_L=$(((SD_S + 2) / 3 * 4))");
    // The `present` frame: `record\t` + id + `\tpresent\t` + data + `\n`.
    let _ = writeln!(s, "    SD_Z=$((${{#1}} + SD_L + 17))");
    let _ = writeln!(
        s,
        "    if [ $((SD_BASE + SD_Z)) -gt {budget} ]; then sd_frame \"$1\" large; return 0; fi"
    );
    let _ = writeln!(s, "    sd_fit \"$SD_Z\"");
    // At most one byte past what `SD_L` characters can carry is encoded, so a
    // record that grows after `wc` costs bounded target memory: either it all
    // fits in `SD_L`, or it encodes longer and is answered `large` below. A
    // read that fails part-way leaves truncated JSON, which the client
    // rejects rather than taking as a record.
    let _ = writeln!(
        s,
        "    SD_E=$({{ head -c $((SD_L / 4 * 3 + 1)) | base64; }} 2>/dev/null <\"$SD_F\") || {{ sd_frame \"$1\" unreadable read; return 0; }}"
    );
    let _ = writeln!(s, "    SD_E=$(printf '%s' \"$SD_E\" | tr -d '\\r\\n')");
    let _ = writeln!(
        s,
        "    if [ \"${{#SD_E}}\" -gt \"$SD_L\" ]; then sd_frame \"$1\" large; return 0; fi"
    );
    let _ = writeln!(s, "    sd_frame \"$1\" present \"$SD_E\"; return 0");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  sd_walk \"$2\" && SD_W=0 || SD_W=$?");
    let _ = writeln!(s, "  case $SD_W in");
    let _ = writeln!(s, "    2) sd_frame \"$1\" unreadable search ;;");
    let _ = writeln!(s, "    3) sd_frame \"$1\" unreadable notdir ;;");
    let _ = writeln!(s, "    *) sd_frame \"$1\" absent ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "}}");
    for id in ids {
        let _ = writeln!(
            s,
            "sd_meta {} {}",
            render::sh_quote(id.as_str()),
            render::sh_quote(&state_root.job_dir(id))
        );
    }
    let _ = writeln!(s, "sd_end");
    s
}

/// Parses a [`meta_batch_read_script`] answer for `ids`.
///
/// Records must name `ids` in order, at least one and no more than asked; the
/// count must match and `complete` must end the frame, so a cut-short answer
/// is an error rather than a shorter batch.
pub(super) fn parse_meta_batch(stdout: &str, ids: &[JobId]) -> Result<Vec<MetaRecord>, String> {
    let mut lines = stdout.lines();
    if lines.next() != Some("meta-batch-v1") {
        return Err("missing meta batch protocol version".to_owned());
    }
    let mut records = Vec::new();
    let mut count = None;
    let mut complete = false;
    for line in lines {
        if complete {
            return Err("meta batch frame continued after completion".to_owned());
        }
        if meta_batch_control_line(line, &mut count, &mut complete)? {
            continue;
        }
        if count.is_some() {
            return Err("meta batch record after the count".to_owned());
        }
        records.push(parse_meta_batch_record(line, ids, records.len())?);
    }
    check_meta_batch_end(complete, count, records.len())?;
    Ok(records)
}

/// Requires a completed frame whose count matches its nonzero record total.
fn check_meta_batch_end(
    complete: bool,
    count: Option<usize>,
    records: usize,
) -> Result<(), String> {
    if !complete {
        return Err("meta batch frame is incomplete".to_owned());
    }
    if records == 0 || count != Some(records) {
        return Err("meta batch count does not match its records".to_owned());
    }
    Ok(())
}

/// Consumes a `count` or `complete` line of a meta batch frame, returning
/// whether `line` was one.
fn meta_batch_control_line(
    line: &str,
    count: &mut Option<usize>,
    complete: &mut bool,
) -> Result<bool, String> {
    if let Some(n) = line.strip_prefix("count\t") {
        if count.is_some() {
            return Err("duplicate meta batch count".to_owned());
        }
        *count = Some(
            n.parse::<usize>()
                .map_err(|_| "invalid meta batch count".to_owned())?,
        );
        return Ok(true);
    }
    if line == "complete" {
        if count.is_none() {
            return Err("meta batch completed without a count".to_owned());
        }
        *complete = true;
        return Ok(true);
    }
    Ok(false)
}

/// Parses the `record` line answering `ids[index]`.
fn parse_meta_batch_record(line: &str, ids: &[JobId], index: usize) -> Result<MetaRecord, String> {
    let mut fields = line.split('\t');
    if fields.next() != Some("record") {
        return Err("invalid meta batch record".to_owned());
    }
    let expected = ids
        .get(index)
        .ok_or_else(|| "meta batch returned more records than requested".to_owned())?;
    if fields.next() != Some(expected.as_str()) {
        return Err(format!(
            "meta batch record out of order; expected {expected}"
        ));
    }
    let record = meta_batch_record_value(expected, fields.next(), fields.next())?;
    if fields.next().is_some() {
        return Err(format!("meta batch record for {expected} had extra fields"));
    }
    Ok(record)
}

/// Maps a record's state and data fields to what the target found.
fn meta_batch_record_value(
    expected: &JobId,
    state: Option<&str>,
    data: Option<&str>,
) -> Result<MetaRecord, String> {
    Ok(match (state, data) {
        (Some("present"), Some(data)) => {
            let raw = general_purpose::STANDARD
                .decode(data)
                .map_err(|_| format!("meta batch record for {expected} is not base64"))?;
            // Lossy, as the transport decodes a single read's stdout, so a
            // record reads the same either way.
            MetaRecord::Present(String::from_utf8_lossy(&raw).into_owned())
        }
        (Some("large"), None) => MetaRecord::Large,
        (Some("absent"), None) => MetaRecord::Absent,
        (Some("unreadable"), Some(kind)) => MetaRecord::Unreadable(
            unreadable_meta_reason(kind)
                .ok_or_else(|| format!("invalid meta batch record for {expected}"))?,
        ),
        _ => return Err(format!("invalid meta batch record for {expected}")),
    })
}

/// Why an `unreadable` record's `kind` kept the target from reading it.
fn unreadable_meta_reason(kind: &str) -> Option<&'static str> {
    Some(match kind {
        "read" => "meta.json could not be read",
        "search" => "a directory on its path cannot be searched",
        "notdir" => "a component of its path is not a directory",
        "type" => "meta.json is not a regular file",
        _ => return None,
    })
}
