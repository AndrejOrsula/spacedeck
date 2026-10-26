//! Idempotency tokens and durable submission records on the stable authority.

mod submission_record;
mod token;

// Shared validation/error paths used by the submission-record child.
use token::{authority_operation_error, validate_authority_token_identity};

const AUTHORITY_DURABILITY_MARKER: &str = "python-fsync-v1";

/// Small target-side durability helper. `probe` flushes the nearest existing
/// ancestor without creating anything. `publish` fsyncs the temporary file,
/// atomically replaces the final file, fsyncs the final file, then flushes all
/// directory entries up to the filesystem root. Walking farther than the
/// state-root boundary is intentional: the shell may have created more than
/// one ancestor with `mkdir -p`, and the helper has no safe way to infer which
/// one was already present.
const AUTHORITY_DURABILITY_HELPER: &str = r#"import hashlib,os,sys

def directory_flags():
    return os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)

def sync_directory(path):
    fd = os.open(path, directory_flags())
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def nearest_existing(path):
    path = os.path.abspath(path)
    while not os.path.isdir(path):
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("no existing directory ancestor")
        path = parent
    return path

def sync_ancestors(path, anchor):
    path = os.path.abspath(os.path.dirname(path) or ".")
    anchor = os.path.abspath(anchor)
    while True:
        sync_directory(path)
        if path == anchor:
            return
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("durability anchor is not an ancestor")
        path = parent

if len(sys.argv) < 3:
    raise SystemExit(2)
try:
    mode = sys.argv[1]
    if mode == "probe":
        anchor = nearest_existing(sys.argv[2])
        sync_directory(anchor)
        print(anchor)
    elif mode == "digest" and len(sys.argv) == 3:
        digest = hashlib.sha256()
        digest.update(b"spacedeck/submission-record/v1\0")
        with open(sys.argv[2], "rb") as stream:
            while True:
                chunk = stream.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        print(digest.hexdigest())
    elif mode == "publish" and len(sys.argv) == 5:
        temporary, final, anchor = sys.argv[2:]
        parent = os.path.dirname(final) or "."
        sync_directory(parent)
        fd = os.open(temporary, os.O_WRONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temporary, final)
        fd = os.open(final, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        sync_ancestors(final, anchor)
    else:
        raise OSError("invalid durability helper invocation")
except (OSError, ValueError):
    raise SystemExit(1)
"#;
