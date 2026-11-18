//! This machine's clock, for the timestamps the client records itself.

use std::time;
use std::time::SystemTime;

/// This machine's clock, in Unix seconds.
///
/// Only ever a *fallback*: a session's age is relative to the target's present,
/// so the target reports its own clock in the same round trip and this is what
/// is used when it could not.
pub(super) fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The current time as RFC 3339, to the second.
///
/// Hand-rolled rather than pulling a date library into the core: this is the
/// only place the client needs a timestamp, and `meta.json` pairs it with the
/// target-written `started_at` precisely so that skew between the two is
/// visible rather than authoritative.
pub(super) fn now_rfc3339() -> String {
    let secs = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let days = secs / 86_400;
    let time = secs % 86_400;
    let (year, month, day) = civil_from_days(i64::try_from(days).unwrap_or(0));
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

/// Howard Hinnant's `civil_from_days`, the standard shift-the-epoch-to-March
/// algorithm. Exact for every date this program will ever see.
#[allow(
    clippy::similar_names,
    reason = "doe/doy/yoe are the published algorithm's names"
)]
pub(super) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 { y + 1 } else { y },
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
}
