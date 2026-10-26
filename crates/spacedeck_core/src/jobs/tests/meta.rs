//! Metadata read and legacy prune tests.

use base64::Engine as _;

use crate::inventory::Host;
use crate::job::{JobId, StateRoot};
use crate::jobs::{JobClient, JobClientError};
use crate::transport::{Transport, TransportError};

use std::fmt::Write as _;

use crate::jobs::meta::{
    META_ABSENT_EXIT, META_ABSENT_MARKER, META_BATCH_BUDGET_BYTES, META_UNREADABLE_EXIT,
    MetaRecord, meta_batch_read_script, meta_read_script, parse_meta_batch, parse_meta_record,
};

struct CorruptLegacyPruneTransport {
    calls: std::sync::atomic::AtomicUsize,
    id: JobId,
}

impl Transport for CorruptLegacyPruneTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
    {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let id = self.id.clone();
        Box::pin(async move {
            let stdout = match call {
                0 => super::follow_probe().stdout,
                1 => format!("prune-candidates-v1\ncandidate\t{id}\tlegacy\ncount\t1\ncomplete\n"),
                // The batched metadata read: one record, whole but
                // damaged past the first line the target's `sed` checks.
                2 => {
                    let broken = format!(
                        "{{\"schema\":\"{}\",\"job_id\":\"{id}\",broken",
                        crate::contract::SCHEMA
                    );
                    format!(
                        "meta-batch-v1\nrecord\t{id}\tpresent\t{}\ncount\t1\ncomplete\n",
                        base64::engine::general_purpose::STANDARD.encode(broken)
                    )
                }
                _ => panic!("unexpected prune transport request {call}"),
            };
            Ok(crate::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn prune_preserves_corrupt_legacy_json_before_selected_deletion() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let transport = CorruptLegacyPruneTransport {
        calls: std::sync::atomic::AtomicUsize::new(0),
        id,
    };
    let client = JobClient::new(&transport);
    let error = client.prune(&super::follow_host(), 7).await.unwrap_err();
    assert!(matches!(error, JobClientError::CorruptMetadata { .. }));
    assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 3);
}

fn meta_frame(records: &[&str]) -> String {
    let mut frame = "meta-batch-v1\n".to_owned();
    for id in records {
        let encoded = base64::engine::general_purpose::STANDARD.encode(super::legacy_meta_json(id));
        let _ = writeln!(frame, "record\t{id}\tpresent\t{encoded}");
    }
    let _ = write!(frame, "count\t{}\ncomplete\n", records.len());
    frame
}

/// Answers a legacy prune whose metadata batch stops after one record, as
/// the target does once its byte budget is spent.
struct PartialBatchPruneTransport {
    calls: std::sync::atomic::AtomicUsize,
    ids: [JobId; 3],
}

impl Transport for PartialBatchPruneTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
    {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let [a, b, c] = self.ids.each_ref().map(JobId::as_str);
        let stdout = match call {
            0 => super::follow_probe().stdout,
            1 => format!(
                "prune-candidates-v1\ncandidate\t{a}\tlegacy\ncandidate\t{b}\tlegacy\ncandidate\t{c}\tlegacy\ncount\t3\ncomplete\n"
            ),
            2 => meta_frame(&[a]),
            // The client asks again from where the answer stopped: the
            // parser rejects records out of order, so a re-read of the
            // first id would fail here.
            3 => meta_frame(&[b, c]),
            4 => "pruned-v1\t3\ncomplete\n".to_owned(),
            _ => panic!("unexpected prune transport request {call}"),
        };
        Box::pin(async move {
            Ok(crate::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn legacy_prune_resumes_a_metadata_batch_where_the_target_stopped() {
    let transport = PartialBatchPruneTransport {
        calls: std::sync::atomic::AtomicUsize::new(0),
        ids: [
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap(),
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEC").unwrap(),
        ],
    };
    let client = JobClient::new(&transport);
    assert_eq!(client.prune(&super::follow_host(), 7).await.unwrap(), 3);
    assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 5);
}

#[test]
fn a_meta_batch_frame_must_be_complete_ordered_and_counted() {
    let a = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
    let b = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
    let ids = [a.clone(), b.clone()];
    let whole = meta_frame(&[a.as_str(), b.as_str()]);
    assert_eq!(parse_meta_batch(&whole, &ids).unwrap().len(), 2);
    let cut = whole.trim_end_matches("complete\n");
    assert!(
        parse_meta_batch(cut, &ids).is_err(),
        "a frame without completion"
    );
    let swapped = meta_frame(&[b.as_str(), a.as_str()]);
    assert!(
        parse_meta_batch(&swapped, &ids).is_err(),
        "records out of order"
    );
    let miscounted = whole.replace("count\t2", "count\t1");
    assert!(
        parse_meta_batch(&miscounted, &ids).is_err(),
        "a wrong count"
    );
    let empty = "meta-batch-v1\ncount\t0\ncomplete\n";
    assert!(parse_meta_batch(empty, &ids).is_err(), "no progress");
    let extra = meta_frame(&[a.as_str()]);
    assert!(
        parse_meta_batch(&extra, std::slice::from_ref(&b)).is_err(),
        "a record nobody asked for"
    );
}

#[test]
fn a_meta_record_for_another_job_is_corrupt() {
    let asked = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
    let other = "sd-01JTESTTESTTESTTESTTESTTEB";
    let meta = parse_meta_record(
        &super::follow_host(),
        &asked,
        &super::legacy_meta_json(asked.as_str()),
    )
    .unwrap();
    assert_eq!(meta.job_id, asked);
    let error = parse_meta_record(
        &super::follow_host(),
        &asked,
        &super::legacy_meta_json(other),
    )
    .unwrap_err();
    assert!(
        matches!(&error, JobClientError::CorruptMetadata { message, .. }
            if message.contains(other) && message.contains(asked.as_str())),
        "{error:?}"
    );
}

/// A FIFO at `meta.json` would block `cat` and `wc` forever, and a
/// symbolic link would be followed: both reads answer unreadable without
/// opening either.
#[cfg(unix)]
#[test]
fn a_meta_record_that_is_not_a_regular_file_is_unreadable_unopened() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-meta-type-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let fifo = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
    let link = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
    let dir = |id: &JobId| std::path::PathBuf::from(state_root.job_dir(id));
    for id in [&fifo, &link] {
        std::fs::create_dir_all(dir(id)).unwrap();
    }
    let made = std::process::Command::new("mkfifo")
        .arg(dir(&fifo).join("meta.json"))
        .status()
        .unwrap();
    assert!(made.success());
    let target = root.join("elsewhere.json");
    std::fs::write(&target, super::legacy_meta_json(link.as_str())).unwrap();
    std::os::unix::fs::symlink(&target, dir(&link).join("meta.json")).unwrap();

    let run = |script: String| {
        let mut child = std::process::Command::new("sh")
            .args(["-c", &script])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                panic!("the read blocked on a non-regular meta.json");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        child.wait_with_output().unwrap()
    };
    for id in [&fifo, &link] {
        let single = run(meta_read_script(&state_root, id));
        assert_eq!(
            single.status.code(),
            Some(META_UNREADABLE_EXIT),
            "{single:?}"
        );
        assert!(single.stdout.is_empty(), "{single:?}");
        assert!(
            String::from_utf8_lossy(&single.stderr).contains("not a regular file"),
            "{single:?}"
        );
    }
    let ids = [fifo.clone(), link.clone()];
    let batch = run(meta_batch_read_script(&state_root, &ids));
    assert!(batch.status.success(), "{batch:?}");
    let records = parse_meta_batch(&String::from_utf8(batch.stdout).unwrap(), &ids).unwrap();
    let kind = MetaRecord::Unreadable("meta.json is not a regular file");
    assert_eq!(records, vec![kind.clone(), kind]);
    std::fs::remove_dir_all(root).unwrap();
}

/// The batched read under the real `/bin/sh` classifies every record as
/// the single read does, carries any bytes through its frame, reports a
/// record too large to share the frame, and stops once its budget is spent.
#[cfg(unix)]
#[test]
fn meta_batch_read_script_frames_each_record_like_the_single_read() {
    use std::os::unix::fs::PermissionsExt;
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-meta-batch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
    let (present, absent, locked, blocked) = (id("A"), id("B"), id("C"), id("D"));
    let (big1, big2, after, huge) = (id("E"), id("F"), id("G"), id("H"));
    let dir = |id: &JobId| std::path::PathBuf::from(state_root.job_dir(id));
    for id in [&present, &locked, &big1, &big2, &after, &huge] {
        std::fs::create_dir_all(dir(id)).unwrap();
    }
    // Content that would forge frames, or the old absence marker, if it
    // were carried raw; plus bytes that are not UTF-8.
    let mut tricky =
        format!("{META_ABSENT_MARKER}\ncount\t0\ncomplete\nrecord\t{absent}\tabsent\n")
            .into_bytes();
    tricky.extend_from_slice(&[0xff, 0x00, b'\n']);
    std::fs::write(dir(&present).join("meta.json"), &tricky).unwrap();
    std::fs::write(dir(&locked).join("meta.json"), "{}").unwrap();
    std::fs::set_permissions(
        dir(&locked).join("meta.json"),
        std::fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    std::fs::write(dir(&blocked), "not a directory").unwrap();
    // 1.2 MiB raw is 1.6 MiB encoded: under the per-record limit, and two
    // of them are over the budget.
    let big = vec![b'x'; 1_200 * 1024];
    std::fs::write(dir(&big1).join("meta.json"), &big).unwrap();
    std::fs::write(dir(&big2).join("meta.json"), &big).unwrap();
    std::fs::write(dir(&after).join("meta.json"), "{}").unwrap();
    std::fs::write(dir(&huge).join("meta.json"), vec![b'y'; 1_700 * 1024]).unwrap();

    let run = |ids: &[JobId]| {
        let output = std::process::Command::new("sh")
            .args(["-c", &meta_batch_read_script(&state_root, ids)])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), ids).unwrap()
    };
    let records = run(&[
        present.clone(),
        absent.clone(),
        locked.clone(),
        blocked.clone(),
        huge.clone(),
    ]);
    // What the single read's stdout would have been, decoded the same way.
    let single = std::process::Command::new("sh")
        .args(["-c", &meta_read_script(&state_root, &present)])
        .output()
        .unwrap();
    assert!(single.status.success(), "{single:?}");
    assert_eq!(
        records[0],
        MetaRecord::Present(String::from_utf8_lossy(&single.stdout).into_owned())
    );
    assert_eq!(records[1], MetaRecord::Absent);
    // Root reads a mode-000 file; the classification then is `present`.
    let root_user = std::fs::read(dir(&locked).join("meta.json")).is_ok();
    if !root_user {
        assert!(
            matches!(records[2], MetaRecord::Unreadable(_)),
            "{records:?}"
        );
    }
    assert!(
        matches!(records[3], MetaRecord::Unreadable(_)),
        "{records:?}"
    );
    assert_eq!(records[4], MetaRecord::Large);
    assert_eq!(records.len(), 5);

    // Two 1.6 MiB records do not share one 2 MiB answer.
    let budgeted = run(&[big1.clone(), big2.clone(), after.clone()]);
    assert_eq!(budgeted.len(), 1, "the batch did not stop at its budget");
    let rest = run(&[big2.clone(), after.clone()]);
    assert_eq!(rest.len(), 2, "{rest:?}");
    assert_eq!(rest[1], MetaRecord::Present("{}".to_owned()));

    assert_an_unsearchable_ancestor_is_not_absence(&root, &state_root, &present, &absent);
    assert_eq!(run(std::slice::from_ref(&absent)), vec![MetaRecord::Absent]);

    std::fs::set_permissions(
        dir(&locked).join("meta.json"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A directory above the state root that cannot be searched hides every
/// record below it from `[ -e ]`. Both reads walk from `/`, so a record
/// that is there and one that is not are both unreadable, never absent.
#[cfg(unix)]
fn assert_an_unsearchable_ancestor_is_not_absence(
    ancestor: &std::path::Path,
    state_root: &StateRoot,
    present: &JobId,
    absent: &JobId,
) {
    use std::os::unix::fs::PermissionsExt;
    let ids = [present.clone(), absent.clone()];
    std::fs::set_permissions(ancestor, std::fs::Permissions::from_mode(0o600)).unwrap();
    let root_user = std::fs::metadata(state_root.path()).is_ok();
    let batch = std::process::Command::new("sh")
        .args(["-c", &meta_batch_read_script(state_root, &ids)])
        .output()
        .unwrap();
    let singles = ids.each_ref().map(|id| {
        std::process::Command::new("sh")
            .args(["-c", &meta_read_script(state_root, id)])
            .output()
            .unwrap()
    });
    std::fs::set_permissions(ancestor, std::fs::Permissions::from_mode(0o700)).unwrap();
    if root_user {
        return;
    }
    assert!(batch.status.success(), "{batch:?}");
    let hidden = parse_meta_batch(&String::from_utf8(batch.stdout).unwrap(), &ids).unwrap();
    let search = MetaRecord::Unreadable("a directory on its path cannot be searched");
    assert_eq!(hidden, vec![search.clone(), search], "{hidden:?}");
    for single in singles {
        assert_eq!(
            single.status.code(),
            Some(META_UNREADABLE_EXIT),
            "{single:?}"
        );
        assert!(single.stdout.is_empty(), "{single:?}");
        let stderr = String::from_utf8_lossy(&single.stderr);
        assert!(stderr.contains("cannot be searched"), "{single:?}");
        assert!(!stderr.contains(META_ABSENT_MARKER), "{single:?}");
    }
}

/// Base64 encodes 3 bytes as 4, with no line breaks once stripped.
fn encoded_len(raw: usize) -> usize {
    raw.div_ceil(3) * 4
}

/// The bytes one `present` record adds to a batch answer.
fn present_frame_len(id: &JobId, raw: usize) -> usize {
    "record\t".len() + id.as_str().len() + "\tpresent\t".len() + encoded_len(raw) + 1
}

/// The bytes every batch answer spends outside its records.
fn batch_envelope_len(ids: usize) -> usize {
    "meta-batch-v1\n".len() + format!("count\t{ids}\ncomplete\n").len()
}

/// The batched read's own shell, with `base64` replaced by a shim that
/// logs each run before handing over to the real one.
#[cfg(unix)]
fn run_meta_batch_counting_encodes(
    state_root: &StateRoot,
    ids: &[JobId],
    shim: &std::path::Path,
) -> (String, usize) {
    let bin = shim.join("bin");
    let log = shim.join("encodes");
    std::fs::create_dir_all(&bin).unwrap();
    let _ = std::fs::remove_file(&log);
    let path = std::env::var("PATH").unwrap_or_default();
    crate::test_exec::install_executable(
        bin.join("base64"),
        format!(
            "#!/bin/sh\nprintf 'x\\n' >>{log}\nPATH={path}\nexec base64 \"$@\"\n",
            log = crate::render::sh_quote(log.to_str().unwrap()),
            path = crate::render::sh_quote(&path),
        ),
    );
    let output = std::process::Command::new("sh")
        .args(["-c", &meta_batch_read_script(state_root, ids)])
        .env("PATH", format!("{}:{path}", bin.display()))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let encodes = std::fs::read_to_string(&log)
        .map(|text| text.lines().count())
        .unwrap_or(0);
    (String::from_utf8(output.stdout).unwrap(), encodes)
}

/// A record too large to share an answer is reported `large` from its
/// size alone. Encoding it first would hold the whole file, a third
/// larger, in one target shell variable before the limit was checked.
#[cfg(unix)]
#[test]
fn meta_batch_read_script_answers_an_oversized_record_without_encoding_it() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-meta-large-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
    let (small, huge) = (id("A"), id("B"));
    for id in [&small, &huge] {
        std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
    }
    std::fs::write(format!("{}/meta.json", state_root.job_dir(&small)), "{}").unwrap();
    // Sparse: 64 MiB on paper, nothing on disk.
    std::fs::File::create(format!("{}/meta.json", state_root.job_dir(&huge)))
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    let shim = root.join("shim");

    let ids = [huge.clone()];
    let (out, encodes) = run_meta_batch_counting_encodes(&state_root, &ids, &shim);
    assert_eq!(
        parse_meta_batch(&out, &ids).unwrap(),
        vec![MetaRecord::Large]
    );
    assert_eq!(
        encodes, 0,
        "an oversized record was encoded before its check"
    );

    let ids = [small.clone(), huge.clone()];
    let (out, encodes) = run_meta_batch_counting_encodes(&state_root, &ids, &shim);
    assert_eq!(
        parse_meta_batch(&out, &ids).unwrap(),
        vec![MetaRecord::Present("{}".to_owned()), MetaRecord::Large]
    );
    assert_eq!(encodes, 1, "only the small record is encoded");
    std::fs::remove_dir_all(root).unwrap();
}

/// A record that grows between its size check and its encoding is read
/// only as far as its measured size allows: past that it is `large`, and
/// never a truncated copy passed off as the record.
#[cfg(unix)]
#[test]
fn meta_batch_read_script_answers_a_record_that_grew_after_its_size_check() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-meta-grew-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
    let (padded, grown) = (id("A"), id("B"));
    for id in [&padded, &grown] {
        std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
    }
    // Both measured at 4 bytes, whose 8 encoded characters carry up to 6.
    std::fs::write(
        format!("{}/meta.json", state_root.job_dir(&padded)),
        "[1,2]",
    )
    .unwrap();
    std::fs::write(
        format!("{}/meta.json", state_root.job_dir(&grown)),
        "x".repeat(100),
    )
    .unwrap();
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    crate::test_exec::install_executable(
        bin.join("wc"),
        "#!/bin/sh\ncat >/dev/null\nprintf '4\\n'\n",
    );
    let path = std::env::var("PATH").unwrap_or_default();
    let ids = [padded, grown];
    let output = std::process::Command::new("sh")
        .args(["-c", &meta_batch_read_script(&state_root, &ids)])
        .env("PATH", format!("{}:{path}", bin.display()))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), &ids).unwrap(),
        vec![MetaRecord::Present("[1,2]".to_owned()), MetaRecord::Large]
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The whole answer, frames and envelope, stays within
/// [`META_BATCH_BUDGET_BYTES`]: a record is carried when its frame fits
/// in what is left and left for the next exec when it does not, and one
/// that cannot fit even alone is `large`.
#[cfg(unix)]
#[test]
fn meta_batch_read_script_never_exceeds_its_budget() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-meta-budget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
    let (first, second) = (id("A"), id("B"));
    for id in [&first, &second] {
        std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
    }
    let write = |id: &JobId, raw: usize| {
        std::fs::write(
            format!("{}/meta.json", state_root.job_dir(id)),
            vec![b'z'; raw],
        )
        .unwrap();
    };
    let run = |ids: &[JobId]| {
        let output = std::process::Command::new("sh")
            .args(["-c", &meta_batch_read_script(&state_root, ids)])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            output.stdout.len() <= META_BATCH_BUDGET_BYTES,
            "{} bytes over a {META_BATCH_BUDGET_BYTES}-byte budget",
            output.stdout.len()
        );
        (
            output.stdout.len(),
            parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), ids).unwrap(),
        )
    };
    // The largest raw size whose frame fits in `room` bytes; one byte more
    // adds four encoded bytes and does not fit.
    let largest_fitting = |id: &JobId, room: usize| {
        let overhead = present_frame_len(id, 0);
        (room - overhead) / 4 * 3
    };

    // One record alone: present up to the last byte of the budget, then
    // large.
    let alone = [first.clone()];
    let raw = largest_fitting(&first, META_BATCH_BUDGET_BYTES - batch_envelope_len(1));
    write(&first, raw);
    let (len, records) = run(&alone);
    assert!(matches!(records[..], [MetaRecord::Present(_)]), "{len}");
    assert_eq!(len, batch_envelope_len(1) + present_frame_len(&first, raw));
    write(&first, raw + 1);
    assert_eq!(run(&alone).1, vec![MetaRecord::Large]);

    // Two records: the second is carried while its frame fits in what the
    // first left, and stopped before when it does not.
    let pair = [first.clone(), second.clone()];
    let first_raw = 900 * 1024;
    write(&first, first_raw);
    let left =
        META_BATCH_BUDGET_BYTES - batch_envelope_len(2) - present_frame_len(&first, first_raw);
    let raw = largest_fitting(&second, left);
    write(&second, raw);
    let (len, records) = run(&pair);
    assert_eq!(records.len(), 2, "a frame that fits was left out");
    assert!(len > META_BATCH_BUDGET_BYTES - 4, "{len}");
    write(&second, raw + 1);
    let (_, records) = run(&pair);
    assert_eq!(records.len(), 1, "a frame that does not fit was carried");
    let (_, rest) = run(std::slice::from_ref(&second));
    assert!(matches!(rest[..], [MetaRecord::Present(_)]), "{rest:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// Answers the probe, then replays one fixed outcome for every request.
struct FixedMetaTransport {
    calls: std::sync::atomic::AtomicUsize,
    answer: crate::transport::ExecOutcome,
}

impl Transport for FixedMetaTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
    {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let outcome = if call == 0 {
            super::follow_probe()
        } else {
            self.answer.clone()
        };
        Box::pin(async move { Ok(outcome) })
    }
}

/// An empty answer is not an affirmative absence. A read that failed
/// (`cat` on a record it may not open exits 1 having written nothing), a
/// decoder that produced no script (`eval ""` exits 0 having done nothing)
/// and a channel that dropped all leave stdout empty; only the target
/// saying the record is not there may become `NoSuchJob`, because callers
/// skip, forget or stop reclaiming a job on that answer.
#[tokio::test]
async fn an_empty_meta_answer_is_not_a_missing_job() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    for (exit, stderr) in [
        (Some(1), "cat: meta.json: Permission denied"),
        (Some(0), ""),
        (None, ""),
    ] {
        let transport = FixedMetaTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            answer: crate::transport::ExecOutcome {
                exit,
                stdout: String::new(),
                stderr: stderr.to_owned(),
                truncated: false,
            },
        };
        let client = JobClient::new(&transport);
        let error = client.meta(&super::follow_host(), &id).await.unwrap_err();
        assert!(
            !matches!(error, JobClientError::NoSuchJob { .. }),
            "exit {exit:?} with empty stdout became `NoSuchJob`"
        );
        let reclaim = client.reclaim_lost(&super::follow_host(), &id).await;
        assert!(
            reclaim.is_err(),
            "exit {exit:?} with empty stdout became a successful reclaim: {reclaim:?}"
        );
    }
}

/// Absence is the exit status and the stderr marker together. The marker
/// on stdout with exit 0 is what `cat` of a record holding that line
/// prints, and a bare exit 72 is not the read script speaking; neither
/// may become `NoSuchJob`. Login-shell noise ahead of the marker does not
/// hide a real absence.
#[tokio::test]
async fn meta_absence_is_out_of_band_and_needs_both_halves() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let read = |exit: i32, stdout: String, stderr: String| {
        let transport = FixedMetaTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            answer: crate::transport::ExecOutcome {
                exit: Some(exit),
                stdout,
                stderr,
                truncated: false,
            },
        };
        let id = id.clone();
        async move {
            JobClient::new(&transport)
                .meta(&super::follow_host(), &id)
                .await
        }
    };

    let in_band = read(0, format!("{META_ABSENT_MARKER}\n"), String::new()).await;
    assert!(
        matches!(in_band, Err(JobClientError::CorruptMetadata { .. })),
        "a record reading as the marker became {in_band:?}"
    );
    let bare = read(META_ABSENT_EXIT, String::new(), String::new()).await;
    assert!(
        matches!(bare, Err(JobClientError::RemoteFailed { exit: 72, .. })),
        "an exit 72 without the marker became {bare:?}"
    );
    let absent = read(
        META_ABSENT_EXIT,
        String::new(),
        format!("stty: not a tty\n{META_ABSENT_MARKER}\n"),
    )
    .await;
    assert!(
        matches!(absent, Err(JobClientError::NoSuchJob { .. })),
        "a reported absence became {absent:?}"
    );
}
