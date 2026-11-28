//! Recognizing that the remote shell could not run the remote `stitch`
//! command, so that we can tell the user how to fix it.
//!
//! When the remote command fails, `ssh` exits with its status (and with 255
//! for failures of its own). A POSIX shell exits with 127 when it cannot
//! find a command, and with 126 when it finds one but cannot execute it.
//! The shell has already said so on stderr, which the client shows; what
//! the user is missing is that `stitch` has to be on the remote host's
//! non-interactive `PATH`, or be named by `--remote-stitch`.

use std::fmt;
use std::process::ExitStatus;

/// The shell's status for a command which was not found.
const NOT_FOUND: i32 = 127;
/// The shell's status for a command which was found but could not be run.
const NOT_EXECUTABLE: i32 = 126;

/// The default remote `stitch` command (see `--remote-stitch`).
const DEFAULT_REMOTE_STITCH: &str = "stitch";

/// `ssh` exited without a reply from the server, with a status which says
/// that the remote shell could not run the remote `stitch` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteStitchFailed {
    host: String,
    remote_stitch: String,
    status: ExitStatus,
    /// Whether the command was not found (127), rather than found but not
    /// executable (126).
    not_found: bool,
}

impl RemoteStitchFailed {
    /// Recognizes the exit `status` of `ssh` to `host`, run with the
    /// remote command `remote_stitch`, which exited without a reply.
    pub fn from_status(
        host: &str,
        remote_stitch: &str,
        status: ExitStatus,
    ) -> Option<RemoteStitchFailed> {
        let not_found = match status.code()? {
            NOT_FOUND => true,
            NOT_EXECUTABLE => false,
            _ => return None,
        };
        Some(RemoteStitchFailed {
            host: host.to_owned(),
            remote_stitch: remote_stitch.to_owned(),
            status,
            not_found,
        })
    }

    /// Advice for the user, as lines starting `hint: `.
    pub fn hint(&self) -> String {
        let host = &self.host;
        let cmd = &self.remote_stitch;
        let default = cmd == DEFAULT_REMOTE_STITCH;
        let mut lines = Vec::new();
        if self.not_found {
            if default {
                lines.push(format!(
                    "`stitch` was not found on {host} (exit status 127: command not found)."
                ));
            } else {
                lines.push(format!(
                    "the remote stitch command `{cmd}` was not found on {host} \
                     (exit status 127: command not found)."
                ));
            }
            // A command name without a `/` is looked up on the PATH.
            if !cmd.contains('/') {
                lines.push(format!(
                    "It is looked up on the PATH of a non-interactive shell on {host}, \
                     which may differ from your login PATH. To see that PATH, run:"
                ));
                lines.push(format!("    ssh {host} 'echo $PATH'"));
            }
        } else {
            lines.push(format!(
                "the remote stitch command `{cmd}` was found on {host} but could not be run \
                 (exit status 126). Check that it is executable, and built for {host}'s platform."
            ));
        }
        if default {
            lines.push(
                "Or give its location with --remote-stitch=PATH (or STITCH_REMOTE=PATH), \
                 e.g. --remote-stitch=~/.local/bin/stitch"
                    .to_owned(),
            );
        } else {
            lines.push(
                "The remote stitch command is set by --remote-stitch (or STITCH_REMOTE)."
                    .to_owned(),
            );
        }
        lines.iter().map(|l| format!("hint: {l}\n")).collect()
    }
}

impl fmt::Display for RemoteStitchFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ssh exited ({}) without a reply from the server",
            self.status
        )
    }
}

impl std::error::Error for RemoteStitchFailed {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    fn exited(code: i32) -> ExitStatus {
        ExitStatus::from_raw(code << 8)
    }

    #[test]
    fn recognizes_only_shell_failures() {
        assert!(RemoteStitchFailed::from_status("h", "stitch", exited(127)).is_some());
        assert!(RemoteStitchFailed::from_status("h", "stitch", exited(126)).is_some());
        for code in [0, 1, 2, 255] {
            assert_eq!(
                RemoteStitchFailed::from_status("h", "stitch", exited(code)),
                None
            );
        }
        // Killed by a signal.
        assert_eq!(
            RemoteStitchFailed::from_status("h", "stitch", ExitStatus::from_raw(9)),
            None
        );
    }

    #[test]
    fn display_is_the_plain_failure() {
        let e = RemoteStitchFailed::from_status("h", "stitch", exited(127)).unwrap();
        assert_eq!(
            e.to_string(),
            "ssh exited (exit status: 127) without a reply from the server"
        );
    }

    #[test]
    fn default_not_found() {
        let hint = RemoteStitchFailed::from_status("example.com", "stitch", exited(127))
            .unwrap()
            .hint();
        assert!(hint.lines().all(|l| l.starts_with("hint: ")), "{hint}");
        assert!(
            hint.contains("`stitch` was not found on example.com"),
            "{hint}"
        );
        assert!(
            hint.contains("    ssh example.com 'echo $PATH'\n"),
            "{hint}"
        );
        assert!(hint.contains("--remote-stitch=PATH"), "{hint}");
    }

    #[test]
    fn custom_not_found() {
        let hint = RemoteStitchFailed::from_status("h", "/opt/stitch", exited(127))
            .unwrap()
            .hint();
        assert!(hint.contains("`/opt/stitch` was not found on h"), "{hint}");
        // A path is not looked up on the PATH.
        assert!(!hint.contains("echo $PATH"), "{hint}");
        assert!(hint.contains("set by --remote-stitch"), "{hint}");

        // A bare name (here, after `env`) is.
        let hint = RemoteStitchFailed::from_status("h", "env X=1 stitch", exited(127))
            .unwrap()
            .hint();
        assert!(hint.contains("ssh h 'echo $PATH'"), "{hint}");
    }

    #[test]
    fn not_executable() {
        let hint = RemoteStitchFailed::from_status("h", "stitch", exited(126))
            .unwrap()
            .hint();
        assert!(hint.contains("found on h but could not be run"), "{hint}");
        assert!(!hint.contains("echo $PATH"), "{hint}");
        assert!(hint.contains("--remote-stitch=PATH"), "{hint}");
    }
}
