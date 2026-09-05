//! `run --diff`: every fold as a diff against the fleet's majority answer.
//!
//! [`crate::contract::fold_results`] groups identical answers; this picks one
//! group as the reference and renders every other as a unified diff against
//! it. The reference is the largest fold, ties broken by exit 0 and then by
//! first-seen order — clush's rule, and the one that makes `run @work --diff
//! -- cat /etc/os-release` print the drifted host and nothing else.
//!
//! The diff is stdout against stdout. Stderr and the exit code are part of the
//! fold key, so two folds can differ in those alone; a diff then has no hunk,
//! and the report carries the exit and the stderr so the reader still sees
//! why the fold is separate.
//!
//! No dependency: the diff is a line-level longest common subsequence, which
//! is quadratic in lines and what a fleet's answers to one command can afford.
//! An output longer than [`MAX_LINES`] lines is compared line for line without
//! the subsequence search, so a runaway `cat` of a log cannot make the diff
//! the slow part of the command.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::contract::Fold;

/// Above this many lines on either side, the diff degrades to a positional
/// comparison rather than searching for the best alignment.
pub const MAX_LINES: usize = 4000;

/// Lines of context around each change, as `diff -u` prints.
pub const CONTEXT: usize = 3;

/// One fold's difference from the reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldDiff {
    /// The hosts, as a rangeset.
    pub label: String,
    /// The hosts, one by one.
    pub hosts: Vec<String>,
    /// Their shared exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    /// Their shared standard error, when any.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stderr: String,
    /// How many hunks the diff has. Zero when stdout is identical and the
    /// fold is separate for its exit code or stderr.
    pub hunks: usize,
    /// The unified diff, headers included.
    pub unified: String,
}

/// The fold the others are compared against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    /// The hosts, as a rangeset.
    pub label: String,
    /// The hosts, one by one.
    pub hosts: Vec<String>,
    /// Their shared exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
}

/// The whole report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffReport {
    /// The majority answer.
    pub reference: Reference,
    /// Every other answer, as a diff against it, in first-seen order.
    pub diffs: Vec<FoldDiff>,
}

/// Picks the reference and diffs the rest against it.
///
/// `None` when there are no folds at all — nothing ran — which is the caller's
/// summary to report, not this function's.
#[must_use]
pub fn diff_folds(folds: &[Fold]) -> Option<DiffReport> {
    let reference = folds
        .iter()
        .enumerate()
        .max_by(|(ia, a), (ib, b)| {
            a.hosts
                .len()
                .cmp(&b.hosts.len())
                .then_with(|| (a.exit == Some(0)).cmp(&(b.exit == Some(0))))
                // `max_by` returns the last maximum, so an earlier index has
                // to compare greater to win the final tie.
                .then_with(|| ib.cmp(ia))
        })
        .map(|(index, _)| index)?;
    let base = &folds[reference];
    let base_label = base.label();
    let diffs = folds
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != reference)
        .map(|(_, fold)| {
            let label = fold.label();
            let (unified, hunks) = unified(&base.output, &fold.output, &base_label, &label);
            FoldDiff {
                label,
                hosts: fold.hosts.clone(),
                exit: fold.exit,
                stderr: fold.stderr.clone(),
                hunks,
                unified,
            }
        })
        .collect();
    Some(DiffReport {
        reference: Reference {
            label: base_label,
            hosts: base.hosts.clone(),
            exit: base.exit,
        },
        diffs,
    })
}

/// One edit-script step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Same,
    Del,
    Add,
}

/// Renders a unified diff of `from` to `to`, with `---`/`+++` headers naming
/// the two sides. Returns the text and the hunk count; identical inputs give
/// the headers alone and zero hunks.
#[must_use]
pub fn unified(from: &str, to: &str, from_name: &str, to_name: &str) -> (String, usize) {
    let a: Vec<&str> = from.lines().collect();
    let b: Vec<&str> = to.lines().collect();
    let ops = edit_script(&a, &b);

    let mut out = format!("--- {from_name}\n+++ {to_name}\n");
    let mut hunks = 0;

    // Walk the script, cutting hunks where a run of unchanged lines is longer
    // than twice the context.
    let mut index = 0;
    let (mut ai, mut bi) = (0usize, 0usize);
    while index < ops.len() {
        // Skip to the next change.
        while index < ops.len() && ops[index] == Op::Same {
            index += 1;
            ai += 1;
            bi += 1;
        }
        if index >= ops.len() {
            break;
        }
        // The hunk starts `CONTEXT` lines before the change.
        let lead = index.min(CONTEXT);
        let start = index - lead;
        let (mut ha, mut hb) = (ai - lead, bi - lead);
        let (hunk_a, hunk_b) = (ha, hb);
        let mut body = String::new();
        let mut cursor = start;
        // Unchanged lines taken into the hunk since the last change.
        let mut same_run = 0;
        while cursor < ops.len() {
            match ops[cursor] {
                Op::Same => {
                    if same_run == 2 * CONTEXT {
                        // Enough unchanged lines to close this hunk and open
                        // the next with its own leading context.
                        break;
                    }
                    same_run += 1;
                }
                Op::Del | Op::Add => same_run = 0,
            }
            cursor += 1;
        }
        // Trim the trailing unchanged run to `CONTEXT` lines.
        let end = cursor - same_run.saturating_sub(CONTEXT);
        for op in &ops[start..end] {
            match op {
                Op::Same => {
                    body.push(' ');
                    body.push_str(a[ha]);
                    ha += 1;
                    hb += 1;
                }
                Op::Del => {
                    body.push('-');
                    body.push_str(a[ha]);
                    ha += 1;
                }
                Op::Add => {
                    body.push('+');
                    body.push_str(b[hb]);
                    hb += 1;
                }
            }
            body.push('\n');
        }
        let (la, lb) = (ha - hunk_a, hb - hunk_b);
        let _ = writeln!(
            out,
            "@@ -{},{la} +{},{lb} @@",
            if la == 0 { hunk_a } else { hunk_a + 1 },
            if lb == 0 { hunk_b } else { hunk_b + 1 },
        );
        out.push_str(&body);
        hunks += 1;
        index = end;
        ai = ha;
        bi = hb;
    }
    (out, hunks)
}

/// The edit script from `old` to `new`, as a longest common subsequence.
fn edit_script(old: &[&str], new: &[&str]) -> Vec<Op> {
    if old.len() > MAX_LINES || new.len() > MAX_LINES {
        return positional(old, new);
    }
    // `table[row][col]` is the LCS length of `old[row..]` and `new[col..]`.
    let (rows, cols) = (old.len(), new.len());
    let width = cols + 1;
    let mut table = vec![0u32; (rows + 1) * width];
    for row in (0..rows).rev() {
        for col in (0..cols).rev() {
            table[row * width + col] = if old[row] == new[col] {
                table[(row + 1) * width + col + 1] + 1
            } else {
                table[(row + 1) * width + col].max(table[row * width + col + 1])
            };
        }
    }
    let mut ops = Vec::with_capacity(rows + cols);
    let (mut row, mut col) = (0, 0);
    while row < rows && col < cols {
        if old[row] == new[col] {
            ops.push(Op::Same);
            row += 1;
            col += 1;
        } else if table[(row + 1) * width + col] >= table[row * width + col + 1] {
            ops.push(Op::Del);
            row += 1;
        } else {
            ops.push(Op::Add);
            col += 1;
        }
    }
    ops.extend(std::iter::repeat_n(Op::Del, rows - row));
    ops.extend(std::iter::repeat_n(Op::Add, cols - col));
    ops
}

/// Line for line, for inputs too long to align properly.
fn positional(a: &[&str], b: &[&str]) -> Vec<Op> {
    let mut ops = Vec::with_capacity(a.len().max(b.len()) * 2);
    for (x, y) in a.iter().zip(b.iter()) {
        if x == y {
            ops.push(Op::Same);
        } else {
            ops.push(Op::Del);
            ops.push(Op::Add);
        }
    }
    ops.extend(std::iter::repeat_n(
        Op::Del,
        a.len().saturating_sub(b.len()),
    ));
    ops.extend(std::iter::repeat_n(
        Op::Add,
        b.len().saturating_sub(a.len()),
    ));
    ops
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::format_collect
)]
mod tests {
    use super::*;
    use crate::contract::{fold_results, HostResult};

    const RELEASE: &str = "NAME=\"Ubuntu\"\nVERSION_ID=\"24.04\"\nID=ubuntu\n";

    fn fixture() -> Vec<HostResult> {
        let mut results: Vec<HostResult> = (1..=5)
            .map(|n| HostResult::ok(format!("queue{n}"), 0, RELEASE.to_owned(), 10))
            .collect();
        results.push(HostResult::ok(
            "queue6",
            0,
            RELEASE.replace("24.04", "22.04"),
            10,
        ));
        results
    }

    #[test]
    fn five_agreeing_hosts_are_the_reference_and_the_sixth_is_one_hunk() {
        let report = diff_folds(&fold_results(&fixture())).unwrap();
        assert_eq!(report.reference.label, "queue[1-5]");
        assert_eq!(report.reference.hosts.len(), 5);
        assert_eq!(report.diffs.len(), 1);
        let diff = &report.diffs[0];
        assert_eq!(diff.label, "queue6");
        assert_eq!(diff.hunks, 1);
        assert_eq!(
            diff.unified,
            "--- queue[1-5]\n+++ queue6\n@@ -1,3 +1,3 @@\n NAME=\"Ubuntu\"\n-VERSION_ID=\"24.04\"\n+VERSION_ID=\"22.04\"\n ID=ubuntu\n"
        );
    }

    #[test]
    fn a_tie_in_size_goes_to_the_fold_that_exited_zero() {
        let results = vec![
            HostResult::ok("a", 1, "x\n".to_owned(), 1),
            HostResult::ok("b", 0, "y\n".to_owned(), 1),
        ];
        let report = diff_folds(&fold_results(&results)).unwrap();
        assert_eq!(report.reference.label, "b");
        assert_eq!(report.diffs[0].label, "a");
        assert_eq!(report.diffs[0].exit, Some(1));
    }

    #[test]
    fn a_full_tie_goes_to_the_first_seen() {
        let results = vec![
            HostResult::ok("a", 0, "x\n".to_owned(), 1),
            HostResult::ok("b", 0, "y\n".to_owned(), 1),
        ];
        let report = diff_folds(&fold_results(&results)).unwrap();
        assert_eq!(report.reference.label, "a");
    }

    #[test]
    fn a_fold_apart_only_by_stderr_has_no_hunk_and_says_why() {
        let mut odd = HostResult::ok("b", 0, "same\n".to_owned(), 1);
        odd.stderr = "warning: something\n".to_owned();
        let results = vec![HostResult::ok("a", 0, "same\n".to_owned(), 1), odd];
        let report = diff_folds(&fold_results(&results)).unwrap();
        assert_eq!(report.diffs.len(), 1);
        assert_eq!(report.diffs[0].hunks, 0);
        assert_eq!(report.diffs[0].stderr, "warning: something\n");
        assert_eq!(report.diffs[0].unified, "--- a\n+++ b\n");
    }

    #[test]
    fn no_folds_is_no_report() {
        assert!(diff_folds(&[]).is_none());
    }

    #[test]
    fn a_change_far_from_another_makes_two_hunks() {
        let from: String = (1..=20).map(|n| format!("line {n}\n")).collect();
        let to = from
            .replace("line 2\n", "line two\n")
            .replace("line 18\n", "line eighteen\n");
        let (text, hunks) = unified(&from, &to, "a", "b");
        assert_eq!(hunks, 2, "{text}");
        assert!(
            text.contains("@@ -1,5 +1,5 @@\n line 1\n-line 2\n+line two\n line 3\n"),
            "{text}"
        );
        assert!(text.contains("@@ -15,6 +15,6 @@\n"), "{text}");
    }

    #[test]
    fn an_insertion_and_a_deletion_are_marked() {
        let (text, hunks) = unified("a\nb\nc\n", "a\nc\nd\n", "x", "y");
        assert_eq!(hunks, 1);
        assert_eq!(text, "--- x\n+++ y\n@@ -1,3 +1,3 @@\n a\n-b\n c\n+d\n");
    }

    #[test]
    fn an_empty_side_is_all_one_sign() {
        let (text, hunks) = unified("", "only\n", "x", "y");
        assert_eq!(hunks, 1);
        assert_eq!(text, "--- x\n+++ y\n@@ -0,0 +1,1 @@\n+only\n");
    }

    #[test]
    fn a_very_long_output_is_still_diffed() {
        let from: String = (0..MAX_LINES + 10).map(|n| format!("{n}\n")).collect();
        let to = from.replace("\n7\n", "\nseven\n");
        let (_, hunks) = unified(&from, &to, "a", "b");
        assert_eq!(hunks, 1);
    }
}
