//! Helpers shared by the integration tests.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

/// Writes an executable script to `path`.
///
/// The file is written by a child `sh`, not by this process, so that
/// executing it cannot fail with `ETXTBSY`. Tests run in parallel threads,
/// and a process spawned by another thread while we held the file open for
/// writing would inherit that descriptor; until it `exec`s (and the
/// descriptor is closed, being close-on-exec), the kernel refuses to
/// execute the file. Opened only in the child, the descriptor is in no
/// other process, and is closed once the child exits.
pub fn write_executable(path: &Path, contents: &str) {
    let mut child = Command::new("sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(contents.as_bytes())
        .unwrap();
    let status = child.wait().unwrap();
    assert!(status.success(), "writing {}: {status}", path.display());
}
