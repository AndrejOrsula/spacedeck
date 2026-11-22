#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[cfg(feature = "system")]
use crate::audit::Face;
#[cfg(feature = "system")]
use crate::usage;
use crate::usage::Usage;
#[cfg(feature = "system")]
use crate::usage::UsageCounter;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::io::ErrorKind;

#[test]
fn usage_is_disabled_by_default() {
    assert!(!Usage::default().enabled);
}

#[cfg(feature = "system")]
fn scratch(name: &str) -> (spacedeck_test_support::ScratchDir, UsageCounter) {
    let dir = spacedeck_test_support::ScratchDir::new(&format!("usage-{name}"));
    let counter = UsageCounter::at(dir.join("state").join("usage.tsv"));
    (dir, counter)
}

// 2026-09-04T12:00:00Z
#[cfg(feature = "system")]
const NOW: u64 = 1_788_523_200;

#[cfg(feature = "system")]
#[test]
fn off_by_default_and_a_missing_file_is_an_empty_tally() {
    assert!(UsageCounter::if_enabled(&Usage::default()).is_none());
    let (_dir, counter) = scratch("missing");
    let tally = counter.tally_at(NOW, 30);
    assert_eq!(tally.total, 0);
    assert!(tally.verbs.is_empty());
    assert_eq!(tally.since, "2026-08-06");
}

#[cfg(feature = "system")]
#[test]
fn a_line_is_a_date_a_face_and_a_verb_and_nothing_else() {
    let (_dir, counter) = scratch("shape");
    counter
        .note_on("2026-09-04", Face::Cli, "config sets")
        .unwrap();
    counter
        .note_on("2026-09-04", Face::Tui, "view sessions")
        .unwrap();
    let text = fs::read_to_string(counter.path()).unwrap();
    assert_eq!(
        text,
        "2026-09-04\tcli\tconfig sets\n2026-09-04\ttui\tview sessions\n"
    );
}

#[cfg(feature = "system")]
#[test]
fn the_window_counts_today_and_the_days_before_it_and_no_more() {
    let (_dir, counter) = scratch("window");
    counter.note_on("2026-08-05", Face::Cli, "status").unwrap(); // day 31: out
    counter.note_on("2026-08-06", Face::Cli, "status").unwrap(); // day 30: in
    counter.note_on("2026-09-04", Face::Mcp, "status").unwrap();
    counter
        .note_on("2026-09-04", Face::Cli, "sessions")
        .unwrap();
    let tally = counter.tally_at(NOW, 30);
    assert_eq!(tally.total, 3);
    let status = &tally.verbs["status"];
    assert_eq!(status.total, 2);
    assert_eq!(status.by_face["cli"], 1);
    assert_eq!(status.by_face["mcp"], 1);
    assert_eq!(status.last, "2026-09-04");
    assert_eq!(tally.verbs["sessions"].total, 1);
    // One day means today only.
    assert_eq!(counter.tally_at(NOW, 1).total, 2);
}

#[cfg(feature = "system")]
#[test]
fn a_line_the_reader_does_not_understand_is_counted_as_skipped_not_fatal() {
    let tally = usage::tally_lines(
        "garbage\n2026-09-04\tcli\tstatus\n2026-9-4\tcli\tx\n",
        "2026-01-01",
    );
    assert_eq!(tally.total, 1);
    assert_eq!(tally.skipped, 2);
    // Shaped like dates, and not days: they would sort after every real one.
    let tally = usage::tally_lines(
        "2026-13-01\tcli\tx\n2026-02-30\tcli\tx\n2026-04-31\tcli\tx\n2026-00-10\tcli\tx\n",
        "2026-01-01",
    );
    assert_eq!((tally.total, tally.skipped), (0, 4));
}

#[cfg(feature = "system")]
#[test]
fn calendar_dates_are_checked_by_month_and_leap_year() {
    for good in ["2024-02-29", "2000-02-29", "2026-12-31", "2026-04-30"] {
        assert!(usage::valid_date(good), "{good}");
    }
    for bad in [
        "2026-02-29",
        "1900-02-29",
        "2026-04-31",
        "2026-13-01",
        "2026-01-00",
    ] {
        assert!(!usage::valid_date(bad), "{bad}");
    }
}

#[cfg(feature = "system")]
#[test]
fn a_note_that_would_not_be_one_line_is_refused_before_writing() {
    let (_dir, counter) = scratch("refused");
    for (date, verb) in [
        ("2026-02-30", "status"),
        ("2026-09-04", ""),
        ("2026-09-04", "status\n2026-09-04\tcli\tforged"),
        ("2026-09-04", "a\tb"),
    ] {
        let error = counter.note_on(date, Face::Cli, verb).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{date} {verb:?}");
    }
    assert!(!counter.path().exists());
}

#[cfg(unix)]
#[cfg(feature = "system")]
#[test]
fn the_file_is_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let (_dir, counter) = scratch("mode");
    counter.note(Face::Cli, "status").unwrap();
    let mode = fs::metadata(counter.path()).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "usage file is readable by others");
}

/// A row with a fourth field is not "a date, a face and a verb": the tally
/// skips it and prune keeps it, as for any row it cannot read, instead of
/// folding the extra field into the verb.
#[cfg(feature = "system")]
#[test]
fn a_row_with_an_extra_field_is_skipped_and_kept_by_prune() {
    let tally = usage::tally_lines(
        "2026-09-04\tcli\tstatus\textra\n2026-09-04\tcli\tstatus\n",
        "2026-01-01",
    );
    assert_eq!((tally.total, tally.skipped), (1, 1));

    let (_dir, counter) = scratch("extra-field");
    fs::create_dir_all(counter.path().parent().unwrap()).unwrap();
    fs::write(
        counter.path(),
        "2020-01-01\tcli\tstatus\textra\n2020-01-01\tcli\tstatus\n2026-09-04\tcli\tstatus\n",
    )
    .unwrap();
    counter.prune("2026-01-01", false).unwrap();
    assert_eq!(
        fs::read_to_string(counter.path()).unwrap(),
        "2020-01-01\tcli\tstatus\textra\n2026-09-04\tcli\tstatus\n"
    );
}

#[cfg(feature = "system")]
#[test]
fn a_date_needs_its_dashes_and_its_digits_in_place() {
    assert!(usage::valid_date("2026-09-04"));
    for bad in [
        "2026x09-04",
        "2026-09x04",
        "20x6-09-04",
        "2026-09-0x",
        "2026-09-041",
    ] {
        assert!(!usage::valid_date(bad), "{bad}");
    }
}
