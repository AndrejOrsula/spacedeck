use std::future;
use std::io::{Error, ErrorKind};
use std::os::unix::process::ExitStatusExt as _;
use std::process::ExitStatus;
use std::time::Duration;

use tokio::time;

use super::reap_failure;

#[tokio::test]
async fn a_cancelled_child_that_was_not_reaped_names_why_and_any_kill_failure() {
    let elapsed = time::timeout(Duration::ZERO, future::pending::<()>())
        .await
        .expect_err("a pending future never finishes");

    assert_eq!(
        reap_failure(Ok(Ok(ExitStatus::from_raw(9))), None, "rsync"),
        None,
        "a reaped child needs no reason"
    );
    assert_eq!(
        reap_failure(Ok(Err(Error::other("no child"))), None, "rsync").as_deref(),
        Some("could not reap cancelled rsync: no child")
    );
    assert_eq!(
        reap_failure(
            Err(elapsed),
            Some(Error::from(ErrorKind::PermissionDenied)),
            "verify hook"
        )
        .as_deref(),
        Some(
            "could not reap cancelled verify hook within 1 second(s); \
             could not request kill: permission denied"
        )
    );
}
