//! Bounded log reads and the long-lived log-follow protocol.

use std::fmt::Write as _;

use base64::Engine as _;
use tokio::sync::mpsc;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus, LogSlice, StateRoot};
use crate::launch;
use crate::transport::Chunk;

use super::{
    JobClient, JobClientError, LOG_FOLLOW_CHUNK_BYTES, LogFollowEnd, LogFollowRecord,
    LogFollowReport,
};
use crate::contract::Stream;
use crate::job::JobError;
use crate::render;
use base64::engine::general_purpose;
use std::{mem, str};

/// Capacity of the channel between a transport and the log-follow parser.
///
/// The queue is deliberately finite: a fast target cannot turn a slow CLI
/// reader into unbounded memory growth.
const LOG_FOLLOW_QUEUE_CAPACITY: usize = 32;

/// Maximum size of one line in the private follow protocol.
///
/// A 256 KiB raw slice expands to about 350 KiB as base64, leaving room for
/// framing fields while still refusing a peer that sends an unbounded line.
const LOG_FOLLOW_FRAME_CEILING_BYTES: usize = 512 * 1024;

/// The private line protocol emitted by [`log_follow_script`].
///
/// A frame is `slice<TAB>generation<TAB>size<TAB>offset<TAB>status<TAB>data`.
/// `data` is base64, so arbitrary log bytes cannot create a second frame or
/// split a UTF-8 protocol field. The offset names the first byte in `data`;
/// the parser keeps a partial scalar until the next frame.
pub(super) struct LogFollowDecoder {
    cursor: u64,
    generation: Option<u64>,
    pending: Vec<u8>,
    frame: String,
    seen: bool,
    max_bytes: usize,
}

impl LogFollowDecoder {
    pub(super) fn new(offset: u64, max_bytes: usize) -> Self {
        Self {
            cursor: offset,
            generation: None,
            pending: Vec::new(),
            frame: String::new(),
            seen: false,
            max_bytes,
        }
    }

    pub(super) fn next_offset(&self) -> u64 {
        self.cursor
            .saturating_sub(u64::try_from(self.pending.len()).unwrap_or(u64::MAX))
    }

    fn generation(&self) -> u64 {
        self.generation.unwrap_or_default()
    }

    fn finish(&self) -> Result<(), JobClientError> {
        if self.frame.is_empty() {
            Ok(())
        } else {
            Err(malformed_log_follow(
                "log follow ended in the middle of a frame",
            ))
        }
    }

    pub(super) fn parse_frame(
        &mut self,
        line: &str,
    ) -> Result<Option<LogFollowRecord>, JobClientError> {
        let LogFollowFrame {
            generation,
            size,
            start,
            status,
            raw,
        } = parse_log_follow_fields(line, self.max_bytes)?;
        let generation_changed =
            self.advance_log_follow_generation(generation, size, start, raw.is_empty())?;
        validate_log_follow_extent(start, size, raw.len())?;
        Ok(self.accept_log_follow_slice(generation, size, start, status, &raw, generation_changed))
    }

    /// Verifies the cursor and handles a first frame or a generation reset.
    fn advance_log_follow_generation(
        &mut self,
        generation: u64,
        size: u64,
        start: u64,
        empty: bool,
    ) -> Result<bool, JobClientError> {
        let generation_changed = if !self.seen {
            self.begin_log_follow_frame(generation, size, start, empty)?;
            false
        } else if self.generation == Some(generation) {
            if start != self.cursor {
                return Err(malformed_log_follow(format!(
                    "frame starts at {start}, expected {}",
                    self.cursor
                )));
            }
            false
        } else {
            // A generation change invalidates every old byte offset. The
            // target resets the cursor to zero before emitting the new frame;
            // accepting a non-zero reset would silently skip the new prefix.
            if start != 0 {
                return Err(malformed_log_follow(format!(
                    "generation changed to {generation} without resetting the offset"
                )));
            }
            self.pending.clear();
            self.cursor = 0;
            self.generation = Some(generation);
            true
        };

        Ok(generation_changed)
    }

    /// Accepts the first frame, including an empty frame clamped to EOF.
    fn begin_log_follow_frame(
        &mut self,
        generation: u64,
        size: u64,
        start: u64,
        empty: bool,
    ) -> Result<(), JobClientError> {
        // The target clamps an offset beyond the current file size to the
        // end before taking its snapshot. An empty first frame may
        // therefore start below the requested cursor; accepting that
        // specific case keeps a follower from treating an ordinary
        // caught-up request as a protocol failure.
        let clamped = empty && start == size && start < self.cursor;
        if start != self.cursor && !clamped {
            return Err(malformed_log_follow(format!(
                "first frame starts at {start}, expected {}",
                self.cursor
            )));
        }
        if clamped {
            self.cursor = start;
        }
        self.seen = true;
        self.generation = Some(generation);
        Ok(())
    }

    /// Advances the cursor and emits only complete data or a significant empty frame.
    fn accept_log_follow_slice(
        &mut self,
        generation: u64,
        size: u64,
        start: u64,
        status: JobStatus,
        raw: &[u8],
        generation_changed: bool,
    ) -> Option<LogFollowRecord> {
        let mut combined = mem::take(&mut self.pending);
        combined.extend_from_slice(raw);
        let complete = match str::from_utf8(&combined) {
            Err(error) if error.error_len().is_none() => error.valid_up_to(),
            Ok(_) | Err(_) => combined.len(),
        };
        let data = combined[..complete].to_vec();
        self.pending = combined[complete..].to_vec();
        self.cursor = start.saturating_add(u64::try_from(raw.len()).unwrap_or(u64::MAX));
        let next_offset = self
            .next_offset()
            .min(size)
            .max(start.saturating_sub(u64::try_from(self.pending.len()).unwrap_or(u64::MAX)));

        // A frame with only a partial scalar is held until the next one. An
        // empty frame still matters when it carries a generation change or a
        // terminal status, because those are the events that close a follow.
        let should_emit = generation_changed
            || !data.is_empty()
            || (raw.is_empty() && self.pending.is_empty())
            || status.is_terminal();
        if !should_emit {
            return None;
        }
        Some(LogFollowRecord {
            slice: LogSlice {
                data,
                next_offset,
                size,
                generation,
            },
            status,
        })
    }
}

struct LogFollowFrame {
    generation: u64,
    size: u64,
    start: u64,
    status: JobStatus,
    raw: Vec<u8>,
}

/// Parses the private slice header and bounded data before updating the cursor.
fn parse_log_follow_fields(line: &str, max_bytes: usize) -> Result<LogFollowFrame, JobClientError> {
    let line = line.strip_suffix('\r').unwrap_or(line);
    let fields: Vec<&str> = line.split('\t').collect();
    if fields.len() != 6 || fields[0] != "slice" {
        return Err(malformed_log_follow(format!(
            "expected six fields in a slice frame, got {}",
            fields.len()
        )));
    }
    let generation = log_follow_number(fields[1], "generation")?;
    let size = log_follow_number(fields[2], "log size")?;
    let start = log_follow_number(fields[3], "frame offset")?;
    let status = JobStatus::parse(fields[4])?;
    let raw = decode_log_follow_bytes(fields[5], max_bytes)?;
    Ok(LogFollowFrame {
        generation,
        size,
        start,
        status,
        raw,
    })
}

/// Decodes base64 slice data and enforces the raw byte ceiling.
fn decode_log_follow_bytes(field: &str, max_bytes: usize) -> Result<Vec<u8>, JobClientError> {
    let raw = general_purpose::STANDARD
        .decode(field)
        .map_err(|_| malformed_log_follow("slice data is not valid base64"))?;
    if raw.len() > max_bytes {
        return Err(malformed_log_follow(format!(
            "slice carries {} bytes, above the {} byte frame ceiling",
            raw.len(),
            max_bytes
        )));
    }
    Ok(raw)
}

/// Verifies both ends of the slice are within the reported log size.
fn validate_log_follow_extent(start: u64, size: u64, raw_len: usize) -> Result<(), JobClientError> {
    if start > size {
        return Err(malformed_log_follow(format!(
            "frame offset {start} is past the reported log size {size}"
        )));
    }
    let end = start
        .checked_add(u64::try_from(raw_len).unwrap_or(u64::MAX))
        .ok_or_else(|| malformed_log_follow("slice offset overflow"))?;
    if end > size {
        return Err(malformed_log_follow(format!(
            "slice ends at {end}, past the reported log size {size}"
        )));
    }
    Ok(())
}

fn log_follow_number(value: &str, field: &str) -> Result<u64, JobClientError> {
    value
        .parse()
        .map_err(|_| malformed_log_follow(format!("invalid {field} {value:?}")))
}

fn malformed_log_follow(reason: impl Into<String>) -> JobClientError {
    JobClientError::Job(JobError::MalformedPoll {
        reason: reason.into(),
    })
}

pub(super) fn check_log_bound(max_bytes: u64) -> Result<(), JobClientError> {
    if max_bytes > LOG_FOLLOW_CHUNK_BYTES {
        return Err(JobClientError::LogReadTooLarge {
            requested: max_bytes,
            ceiling: LOG_FOLLOW_CHUNK_BYTES,
        });
    }
    Ok(())
}

/// Delivers complete private-protocol frames to a bounded consumer.
async fn dispatch_log_follow_chunk(
    chunk: Chunk,
    decoder: &mut LogFollowDecoder,
    records: &mpsc::Sender<LogFollowRecord>,
    terminal: &mut Option<JobStatus>,
) -> Result<bool, JobClientError> {
    if chunk.stream != Stream::Stdout {
        // The follow command reserves stdout for its framed protocol. Any
        // diagnostic on stderr is transport metadata, not log data.
        return Ok(true);
    }
    if decoder.frame.len().saturating_add(chunk.text.len()) > LOG_FOLLOW_FRAME_CEILING_BYTES {
        return Err(malformed_log_follow(
            "log follow frame exceeded the bounded protocol ceiling",
        ));
    }
    decoder.frame.push_str(&chunk.text);
    while let Some(end) = decoder.frame.find('\n') {
        let line: String = decoder.frame.drain(..=end).collect();
        let line = line.trim_end_matches(['\n', '\r']);
        let Some(record) = decoder.parse_frame(line)? else {
            continue;
        };
        if record.status.is_terminal() {
            *terminal = Some(record.status.clone());
        }
        if records.send(record).await.is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Generates the bounded target-side command for a long-lived log follow.
///
/// The command emits one base64-framed snapshot whenever bytes, generation or
/// terminal status changes. It keeps its cursor in the remote shell, so a
/// caught-up follower consumes one SSH channel rather than reopening an exec
/// every half second. A terminal frame is emitted after the log reaches its
/// current end, then the command exits cleanly.
pub(super) fn log_follow_script(
    state_root: &StateRoot,
    id: &JobId,
    stderr: bool,
    offset: u64,
    max_bytes: u64,
) -> String {
    let file = if stderr { "stderr.log" } else { "stdout.log" };
    let directory = render::sh_quote(&state_root.job_dir(id));
    let mut script = String::new();
    let _ = writeln!(script, "SD_D={directory}");
    let _ = writeln!(script, "SD_F=\"$SD_D/{file}\"");
    let _ = writeln!(script, "SD_O={offset}");
    let _ = writeln!(script, "SD_MAX={max_bytes}");
    let _ = writeln!(script, "SD_LAST_G=");
    let _ = writeln!(script, "SD_FIRST=1");
    let _ = writeln!(script, "SD_WAIT=0");
    let _ = writeln!(script, "SD_TMP=\"$SD_D/.spacedeck-follow.$$\"");
    let _ = writeln!(script, "SD_ENC=\"$SD_D/.spacedeck-follow.$$.b64\"");
    let _ = writeln!(
        script,
        "trap 'rm -f \"$SD_TMP\" \"$SD_ENC\"; exit 143' HUP INT TERM"
    );
    let _ = writeln!(script, "trap 'rm -f \"$SD_TMP\" \"$SD_ENC\"' EXIT");
    let _ = writeln!(script, "while :; do");
    let _ = writeln!(
        script,
        "  SD_G=$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_G\" in *[!0-9]*|'') exit 70;; esac");
    // The watcher holds `log_trimming` from before its generation bump until
    // the trimmed bytes are in place; reading the old head there would label it
    // with the new generation. A marker that outlives about two seconds was
    // left by a killed watcher and is ignored until it next disappears.
    let _ = writeln!(script, "  if [ -e \"$SD_D/log_trimming\" ]; then");
    let _ = writeln!(
        script,
        "    if [ \"$SD_WAIT\" -lt 20 ]; then SD_WAIT=$((SD_WAIT + 1)); sleep 0.1 || exit 70; continue; fi"
    );
    let _ = writeln!(script, "  else SD_WAIT=0; fi");
    let _ = writeln!(script, "  SD_PO=$SD_O");
    let _ = writeln!(script, "  SD_PLG=$SD_LAST_G");
    let _ = writeln!(
        script,
        "  SD_S=$(wc -c <\"$SD_F\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_S\" in *[!0-9]*|'') SD_S=0;; esac");
    let _ = writeln!(script, "  case \"$SD_O\" in *[!0-9]*|'') exit 70;; esac");
    let _ = writeln!(script, "  SD_CHANGED=0");
    let _ = writeln!(script, "  SD_CLAMPED=0");
    let _ = writeln!(
        script,
        "  if [ -n \"$SD_LAST_G\" ] && [ \"$SD_G\" != \"$SD_LAST_G\" ]; then SD_O=0; SD_CHANGED=1; fi"
    );
    let _ = writeln!(script, "  SD_LAST_G=$SD_G");
    // Compare decimal strings before entering shell arithmetic. POSIX `test`
    // has no portable string-order operator, and a caller-supplied u64 offset
    // must not wrap while it is being clamped to the file size. A first-pass
    // clamp is reported by an empty frame at the end: the decoder adopts only
    // an empty first frame below its cursor, so bytes appended before the
    // next sample would otherwise arrive at an offset it refuses.
    let _ = writeln!(
        script,
        "  if [ \"${{#SD_O}}\" -gt \"${{#SD_S}}\" ] || {{ [ \"${{#SD_O}}\" -eq \"${{#SD_S}}\" ] && [ \"$SD_O\" != \"$SD_S\" ] && [ \"$(printf '%s\\n%s\\n' \"$SD_O\" \"$SD_S\" | LC_ALL=C sort | tail -n 1)\" = \"$SD_O\" ]; }}; then SD_O=$SD_S; [ -n \"$SD_FIRST\" ] && SD_CLAMPED=1; fi"
    );
    let _ = writeln!(script, "  : >\"$SD_TMP\" 2>/dev/null || exit 70");
    let _ = writeln!(script, "  if [ \"$SD_O\" != \"$SD_S\" ]; then");
    // Stop at the size sampled above: a running job appends in between, and
    // bytes past it made the frame malformed and ended the follow.
    let _ = writeln!(script, "    SD_R=$((SD_S - SD_O))");
    let _ = writeln!(script, "    [ \"$SD_R\" -gt \"$SD_MAX\" ] && SD_R=$SD_MAX");
    let _ = writeln!(
        script,
        "    tail -c +$((SD_O + 1)) \"$SD_F\" 2>/dev/null | head -c \"$SD_R\" >\"$SD_TMP\" || exit 70"
    );
    let _ = writeln!(script, "  fi");
    // A trim that began after the marker check moved the generation first, so
    // a changed generation means these bytes may be either side of it.
    let _ = writeln!(
        script,
        "  if [ \"$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)\" != \"$SD_G\" ]; then SD_O=$SD_PO; SD_LAST_G=$SD_PLG; continue; fi"
    );
    let _ = writeln!(
        script,
        "  SD_N=$(wc -c <\"$SD_TMP\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_N\" in *[!0-9]*|'') exit 70;; esac");
    let _ = writeln!(
        script,
        "  base64 <\"$SD_TMP\" >\"$SD_ENC\" 2>/dev/null || exit 70"
    );
    let _ = writeln!(
        script,
        "  SD_DATA=$(tr -d '\\r\\n' <\"$SD_ENC\") || exit 70"
    );
    let _ = writeln!(
        script,
        "  SD_ST=$(cat \"$SD_D/status\" 2>/dev/null || echo launching)"
    );
    let _ = writeln!(script, "  SD_TERM=0");
    let _ = writeln!(
        script,
        "  case \"$SD_ST\" in exited:*|killed|unkillable|lost) SD_TERM=1;; esac"
    );
    let _ = writeln!(
        script,
        "  if [ \"$SD_N\" -gt 0 ] || [ \"$SD_CHANGED\" -eq 1 ] || [ \"$SD_CLAMPED\" -eq 1 ] || [ \"$SD_TERM\" -eq 1 ]; then printf 'slice\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$SD_G\" \"$SD_S\" \"$SD_O\" \"$SD_ST\" \"$SD_DATA\"; fi"
    );
    let _ = writeln!(script, "  SD_O=$((SD_O + SD_N))");
    let _ = writeln!(script, "  SD_FIRST=");
    let _ = writeln!(script, "  rm -f \"$SD_TMP\" \"$SD_ENC\"");
    let _ = writeln!(
        script,
        "  if [ \"$SD_TERM\" -eq 1 ] && [ \"$SD_O\" -ge \"$SD_S\" ]; then exit 0; fi"
    );
    let _ = writeln!(script, "  sleep 0.5 || exit 70");
    let _ = writeln!(script, "done");
    script
}

impl JobClient<'_> {
    /// Reads a slice of one job's log.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], or a decode failure.
    pub async fn log(
        &self,
        host: &Host,
        id: &JobId,
        stderr: bool,
        offset: u64,
        max_bytes: u64,
    ) -> Result<LogSlice, JobClientError> {
        check_log_bound(max_bytes)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "log read",
                &launch::log_script(&context.state_root, id, stderr, offset, max_bytes),
                None,
            )
            .await?;
        Ok(LogSlice::parse(&out, offset)?)
    }

    /// Follows one job's log over a long-lived transport stream.
    ///
    /// The target keeps a bounded cursor and emits status with each framed
    /// slice. The output channel is also bounded; a slow consumer applies
    /// backpressure all the way to the transport instead of retaining an
    /// unbounded log in the client. A transport or target that closes before a
    /// terminal frame returns [`LogFollowEnd::Disconnected`], allowing the
    /// caller to resume with [`Self::log`] from the report's offset.
    ///
    /// # Errors
    ///
    /// [`JobClientError::LogFollowZeroBytes`] when `max_bytes` is zero,
    /// [`JobClientError::Job`] when a frame is malformed, or
    /// [`JobClientError::Transport`] when probing the host fails before the
    /// stream can start.
    pub async fn log_follow(
        &self,
        host: &Host,
        id: &JobId,
        stderr: bool,
        offset: u64,
        max_bytes: u64,
        records: mpsc::Sender<LogFollowRecord>,
    ) -> Result<LogFollowReport, JobClientError> {
        check_log_bound(max_bytes)?;
        if max_bytes == 0 {
            return Err(JobClientError::LogFollowZeroBytes);
        }
        let context = self.context(host).await?;
        let script = log_follow_script(&context.state_root, id, stderr, offset, max_bytes);
        let command = context.wire.render(&script);
        let (chunks, mut incoming) = mpsc::channel(LOG_FOLLOW_QUEUE_CAPACITY);
        let stream = self.transport.exec_streaming(host, &command, None, chunks);
        tokio::pin!(stream);
        let max_bytes = usize::try_from(max_bytes).unwrap_or(usize::MAX);
        let mut decoder = LogFollowDecoder::new(offset, max_bytes);
        let mut terminal = None;
        let mut outcome = None;
        let mut consumer_closed = false;

        loop {
            tokio::select! {
                result = &mut stream => {
                    outcome = Some(result);
                    // `exec_streaming` awaits every bounded send before it
                    // returns. Drain those queued chunks so a final frame is
                    // never lost to select! choosing the result first.
                    while let Ok(chunk) = incoming.try_recv() {
                        if !dispatch_log_follow_chunk(
                            chunk,
                            &mut decoder,
                            &records,
                            &mut terminal,
                        ).await? {
                            consumer_closed = true;
                            break;
                        }
                    }
                    break;
                }
                chunk = incoming.recv() => {
                    let Some(chunk) = chunk else {
                        outcome = Some(stream.await);
                        break;
                    };
                    if !dispatch_log_follow_chunk(
                        chunk,
                        &mut decoder,
                        &records,
                        &mut terminal,
                    ).await? {
                        consumer_closed = true;
                        break;
                    }
                }
            }
        }

        let next_offset = decoder.next_offset();
        let generation = decoder.generation();
        if consumer_closed {
            return Ok(LogFollowReport {
                end: LogFollowEnd::ConsumerClosed,
                next_offset,
                generation,
            });
        }
        // A cleanly closed channel must end on a frame boundary. Treating a
        // truncated final line as a disconnect would let the CLI silently
        // switch to polling after accepting a response whose cursor was never
        // validated.
        if let Some(Ok(_)) = outcome.as_ref() {
            decoder.finish()?;
        }
        if let Some(status) = terminal {
            return Ok(LogFollowReport {
                end: LogFollowEnd::Terminal(status),
                next_offset,
                generation,
            });
        }
        let reason = match outcome {
            Some(Ok(result)) => result.exit.map_or_else(
                || "long-lived log channel closed without an exit status".to_owned(),
                |exit| format!("long-lived log channel ended with exit {exit}"),
            ),
            Some(Err(error)) => error.to_string(),
            None => "long-lived log channel ended without an outcome".to_owned(),
        };
        Ok(LogFollowReport {
            end: LogFollowEnd::Disconnected { reason },
            next_offset,
            generation,
        })
    }
}
