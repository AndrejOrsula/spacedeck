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

use crate::contract;
use crate::contract::Fold;
use std::iter;

/// Above this many lines on either side, the diff degrades to a positional
/// comparison rather than searching for the best alignment.
pub const MAX_LINES: usize = 4000;

/// Maximum bytes retained by one unified diff report.
///
/// This budget is shared by all non-reference folds in a report. It is
/// separate from the aggregate response budget because a diff contains both
/// sides' context and can be much larger than the folded answer itself.
pub const DIFF_OUTPUT_CEILING_BYTES: usize = 8 << 20;

/// Compatibility alias for callers that name limits as maxima.
pub const MAX_DIFF_OUTPUT_BYTES: usize = DIFF_OUTPUT_CEILING_BYTES;

/// Maximum dynamic-programming cells used by the LCS aligner.
///
/// The line bound alone still permits a 64 MiB `u32` table. This smaller cell
/// budget makes the computational search explicit; larger inputs use the
/// bounded positional fallback.
pub const MAX_LCS_CELLS: usize = 4_000_000;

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
    /// fold is separate for its exit code, stderr or outcome.
    pub hunks: usize,
    /// The unified diff, headers included.
    pub unified: String,
    /// Whether the shared diff budget shortened this report.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
    /// Bytes retained in `unified` and `stderr`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retained_bytes: usize,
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
    /// Whether the shared diff budget shortened one or more entries.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
    /// Bytes retained across all diff entries.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retained_bytes: usize,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(value: &usize) -> bool {
    *value == 0
}

/// The bounded result of rendering one unified diff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedDiff {
    /// The unified diff, headers included where the budget permits.
    pub text: String,
    /// Number of generated hunks.
    pub hunks: usize,
    /// Whether the input or output was shortened.
    pub truncated: bool,
    /// Bytes retained in `text`.
    pub retained_bytes: usize,
}

/// Picks the reference and diffs the rest against it.
///
/// `None` when there are no folds at all — nothing ran — which is the caller's
/// summary to report, not this function's.
#[must_use]
pub fn diff_folds(folds: &[Fold]) -> Option<DiffReport> {
    diff_folds_with_budget(folds, DIFF_OUTPUT_CEILING_BYTES)
}

/// Picks the reference and diffs the rest under one shared byte budget.
///
/// The folds are traversed in their supplied order for the returned report,
/// while budget admission is based on each fold's first host name. The latter
/// keeps a fast or slow transport from changing which diff consumes the report
/// budget.
#[must_use]
pub fn diff_folds_with_budget(folds: &[Fold], max_bytes: usize) -> Option<DiffReport> {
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
    let mut order: Vec<usize> = folds
        .iter()
        .enumerate()
        .filter_map(|(index, _)| (index != reference).then_some(index))
        .collect();
    order.sort_by(|&left, &right| {
        folds[left]
            .hosts
            .iter()
            .min()
            .cmp(&folds[right].hosts.iter().min())
            .then_with(|| left.cmp(&right))
    });

    let mut remaining = max_bytes;
    let mut by_index: Vec<Option<FoldDiff>> = (0..folds.len()).map(|_| None).collect();
    let mut truncated = base.truncated;
    for index in order {
        let fold = &folds[index];
        let label = fold.label();
        let rendered =
            unified_with_budget(&base.output, &fold.output, &base_label, &label, remaining);
        remaining = remaining.saturating_sub(rendered.retained_bytes);

        let stderr_limit = remaining.min(fold.stderr.len());
        let stderr_len = contract::utf8_prefix_len(&fold.stderr, stderr_limit);
        let stderr = fold.stderr[..stderr_len].to_owned();
        let stderr_truncated = stderr_len < fold.stderr.len();
        remaining = remaining.saturating_sub(stderr.len());
        let retained_stderr_bytes = stderr.len();

        let entry_truncated = rendered.truncated || stderr_truncated || fold.truncated;
        truncated |= entry_truncated;
        by_index[index] = Some(FoldDiff {
            label,
            hosts: fold.hosts.clone(),
            exit: fold.exit,
            stderr,
            hunks: rendered.hunks,
            unified: rendered.text,
            truncated: entry_truncated,
            retained_bytes: rendered
                .retained_bytes
                .saturating_add(retained_stderr_bytes),
        });
    }
    let diffs = by_index.into_iter().flatten().collect();
    Some(DiffReport {
        reference: Reference {
            label: base_label,
            hosts: base.hosts.clone(),
            exit: base.exit,
        },
        diffs,
        truncated,
        retained_bytes: max_bytes.saturating_sub(remaining),
    })
}

/// One edit-script step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Same,
    Del,
    Add,
}

/// Rendered unified diff text and its hunk count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnifiedDiff {
    /// The formatted unified diff text.
    pub text: String,
    /// Number of hunks in the diff.
    pub hunks: usize,
}

/// Renders a unified diff of `from` to `to`, with `---`/`+++` headers naming
/// the two sides. Returns the text and the hunk count; identical inputs give
/// the headers alone and zero hunks.
#[must_use]
pub fn unified(from: &str, to: &str, from_name: &str, to_name: &str) -> UnifiedDiff {
    let bounded = unified_with_budget(from, to, from_name, to_name, DIFF_OUTPUT_CEILING_BYTES);
    UnifiedDiff {
        text: bounded.text,
        hunks: bounded.hunks,
    }
}

/// Renders a unified diff under an explicit byte budget.
///
/// Inputs with more than [`MAX_LINES`] lines are sampled through a bounded
/// positional comparison. The omitted input is reported in the returned text
/// and by `truncated`; callers never have to infer from a short diff that the
/// comparison stopped early.
#[must_use]
pub fn unified_with_budget(
    from: &str,
    to: &str,
    from_name: &str,
    to_name: &str,
    max_bytes: usize,
) -> BoundedDiff {
    let (a, omitted_a) = bounded_lines(from);
    let (b, omitted_b) = bounded_lines(to);
    let ops = edit_script(&a, &b);

    let mut writer = BoundedWriter::new(max_bytes);
    writer.push("--- ");
    writer.push(from_name);
    writer.push("\n+++ ");
    writer.push(to_name);
    writer.push("\n");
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
                    ha += 1;
                    hb += 1;
                }
                Op::Del => {
                    ha += 1;
                }
                Op::Add => {
                    hb += 1;
                }
            }
        }
        let (la, lb) = (ha - hunk_a, hb - hunk_b);
        let mut header = String::new();
        let _ = writeln!(
            header,
            "@@ -{},{la} +{},{lb} @@",
            if la == 0 { hunk_a } else { hunk_a + 1 },
            if lb == 0 { hunk_b } else { hunk_b + 1 },
        );
        writer.push(&header);
        if !writer.truncated {
            let (mut ha, mut hb) = (hunk_a, hunk_b);
            for op in &ops[start..end] {
                match op {
                    Op::Same => {
                        writer.push_prefixed_line(' ', a[ha]);
                        ha += 1;
                        hb += 1;
                    }
                    Op::Del => {
                        writer.push_prefixed_line('-', a[ha]);
                        ha += 1;
                    }
                    Op::Add => {
                        writer.push_prefixed_line('+', b[hb]);
                        hb += 1;
                    }
                }
            }
        }
        hunks += 1;
        index = end;
        ai = ha;
        bi = hb;
    }

    if omitted_a || omitted_b {
        writer.mark_truncated();
    }
    writer.finish(hunks)
}

/// Collects at most `MAX_LINES` line references, retaining a bounded amount of
/// metadata even for a stream of millions of tiny lines.
fn bounded_lines(text: &str) -> (Vec<&str>, bool) {
    let mut lines = Vec::with_capacity(MAX_LINES.min(text.len().saturating_add(1)));
    let mut iter = text.lines();
    for line in iter.by_ref().take(MAX_LINES) {
        lines.push(line);
    }
    (lines, iter.next().is_some())
}

/// Appends UTF-8 text while reserving room for a visible truncation marker.
struct BoundedWriter {
    text: String,
    limit: usize,
    truncated: bool,
}

impl BoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
            truncated: false,
        }
    }

    fn push(&mut self, text: &str) {
        if self.truncated || text.is_empty() {
            return;
        }
        let Some(end) = self.limit.checked_sub(self.text.len()) else {
            self.mark_truncated();
            return;
        };
        if text.len() <= end {
            self.text.push_str(text);
            return;
        }
        self.truncated = true;
        self.push_marker(end);
    }

    fn push_prefixed_line(&mut self, prefix: char, line: &str) {
        if self.truncated {
            return;
        }
        let available = self.limit.saturating_sub(self.text.len());
        let required = line.len().saturating_add(2);
        if required > available {
            self.mark_truncated();
            return;
        }
        self.text.push(prefix);
        self.text.push_str(line);
        self.text.push('\n');
    }

    fn mark_truncated(&mut self) {
        if self.truncated {
            return;
        }
        self.truncated = true;
        let available = self.limit.saturating_sub(self.text.len());
        self.push_marker(available);
    }

    fn push_marker(&mut self, available: usize) {
        const MARKER_PREFIX: &str = "\n[spacedeck: diff output truncated]\n";
        if available == 0 {
            return;
        }
        if MARKER_PREFIX.len() <= available {
            self.text.push_str(MARKER_PREFIX);
            return;
        }
        // Keep the hard byte bound even when a caller deliberately supplies a
        // tiny budget. The `truncated` flag remains available in that case.
        let end = contract::utf8_prefix_len(MARKER_PREFIX, available);
        self.text.push_str(&MARKER_PREFIX[..end]);
    }

    fn finish(self, hunks: usize) -> BoundedDiff {
        BoundedDiff {
            retained_bytes: self.text.len(),
            text: self.text,
            hunks,
            truncated: self.truncated,
        }
    }
}

/// The edit script from `old` to `new`, as a longest common subsequence.
fn edit_script(old: &[&str], new: &[&str]) -> Vec<Op> {
    if too_large_to_align(old, new) {
        return positional(old, new);
    }
    let table = lcs_table(old, new);
    walk_lcs(old, new, &table)
}

/// Whether aligning the inputs would exceed the table budget. Both inputs are
/// already capped at [`MAX_LINES`] by `bounded_lines`.
fn too_large_to_align(old: &[&str], new: &[&str]) -> bool {
    old.len()
        .checked_mul(new.len())
        .is_none_or(|cells| cells > MAX_LCS_CELLS)
}

/// The LCS table, `cols + 1` cells per row.
fn lcs_table(old: &[&str], new: &[&str]) -> Vec<u32> {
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
    table
}

/// The edit script that follows the LCS table from the start of both inputs.
fn walk_lcs(old: &[&str], new: &[&str], table: &[u32]) -> Vec<Op> {
    let (rows, cols) = (old.len(), new.len());
    let width = cols + 1;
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
    ops.extend(iter::repeat_n(Op::Del, rows - row));
    ops.extend(iter::repeat_n(Op::Add, cols - col));
    ops
}

/// Line for line, for inputs too long to align properly.
fn positional(a: &[&str], b: &[&str]) -> Vec<Op> {
    let mut ops = Vec::with_capacity(a.len().max(b.len()).saturating_mul(2));
    for (x, y) in a.iter().zip(b.iter()) {
        if x == y {
            ops.push(Op::Same);
        } else {
            ops.push(Op::Del);
            ops.push(Op::Add);
        }
    }
    ops.extend(iter::repeat_n(Op::Del, a.len().saturating_sub(b.len())));
    ops.extend(iter::repeat_n(Op::Add, b.len().saturating_sub(a.len())));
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
    use crate::contract;
    use crate::contract::HostResult;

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
        let report = diff_folds(&contract::fold_results(&fixture())).unwrap();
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
        let report = diff_folds(&contract::fold_results(&results)).unwrap();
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
        let report = diff_folds(&contract::fold_results(&results)).unwrap();
        assert_eq!(report.reference.label, "a");
    }

    #[test]
    fn a_fold_apart_only_by_stderr_has_no_hunk_and_says_why() {
        let mut odd = HostResult::ok("b", 0, "same\n".to_owned(), 1);
        odd.stderr = "warning: something\n".to_owned();
        let results = vec![HostResult::ok("a", 0, "same\n".to_owned(), 1), odd];
        let report = diff_folds(&contract::fold_results(&results)).unwrap();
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
        let UnifiedDiff { text, hunks } = unified(&from, &to, "a", "b");
        assert_eq!(hunks, 2, "{text}");
        assert!(
            text.contains("@@ -1,5 +1,5 @@\n line 1\n-line 2\n+line two\n line 3\n"),
            "{text}"
        );
        assert!(text.contains("@@ -15,6 +15,6 @@\n"), "{text}");
    }

    #[test]
    fn an_insertion_and_a_deletion_are_marked() {
        let UnifiedDiff { text, hunks } = unified("a\nb\nc\n", "a\nc\nd\n", "x", "y");
        assert_eq!(hunks, 1);
        assert_eq!(text, "--- x\n+++ y\n@@ -1,3 +1,3 @@\n a\n-b\n c\n+d\n");
    }

    #[test]
    fn an_empty_side_is_all_one_sign() {
        let UnifiedDiff { text, hunks } = unified("", "only\n", "x", "y");
        assert_eq!(hunks, 1);
        assert_eq!(text, "--- x\n+++ y\n@@ -0,0 +1,1 @@\n+only\n");
    }

    #[test]
    fn a_very_long_output_is_still_diffed() {
        let from: String = (0..MAX_LINES + 10).map(|n| format!("{n}\n")).collect();
        let to = from.replace("\n7\n", "\nseven\n");
        let diff = unified(&from, &to, "a", "b");
        assert_eq!(diff.hunks, 1);
    }

    fn added_lines(text: &str) -> usize {
        text.lines()
            .filter(|line| line.starts_with('+') && !line.starts_with("+++"))
            .count()
    }

    fn numbered(count: usize) -> String {
        (0..count).map(|n| format!("line {n}\n")).collect()
    }

    #[test]
    fn inputs_within_the_alignment_budget_are_aligned_and_larger_ones_compared_by_position() {
        // MAX_LINES lines against their own last line: aligned, nothing added.
        let last = format!("line {}\n", MAX_LINES - 1);
        assert_eq!(
            added_lines(&unified(&numbered(MAX_LINES), &last, "a", "b").text),
            0
        );

        // One inserted line at the top of a table of exactly MAX_LCS_CELLS.
        let side = 2000;
        assert_eq!(side * side, MAX_LCS_CELLS);
        let shifted = format!("new\n{}", numbered(side - 1));
        assert_eq!(
            added_lines(&unified(&numbered(side), &shifted, "a", "b").text),
            1
        );

        // One more row is over the budget: every shifted line differs by position.
        let over = unified(&numbered(side + 1), &shifted, "a", "b");
        assert_eq!(added_lines(&over.text), side);
    }
}
