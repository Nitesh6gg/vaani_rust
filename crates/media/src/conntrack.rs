//! Whether the kernel's connection tracking (conntrack) follows the AudioSocket connections. When it does, every audio
//! packet costs a table lookup (2.4% of the engine's CPU in the Dec 26 profile); a `NOTRACK` rule on the media ports
//! removes it (`docs/operations/RUNBOOK.md`, "Connection tracking for audio"). Reading the table needs root; asking a
//! connection for its original destination (`SO_ORIGINAL_DST`) does not, and the kernel answers only for a tracked one.
//! TCP only: direct SIP's UDP audio can't be checked this way.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::net::TcpStream;

/// Whether conntrack tracks this (IPv4 TCP) connection. False when a `NOTRACK` rule covers it and when conntrack is not in
/// use at all; no privilege needed.
pub fn tracked(stream: &TcpStream) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: zeroed is a valid sockaddr_in; the kernel writes at most `len` bytes into it.
        let mut addr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
        let fd = stream.as_raw_fd();
        // SAFETY: `fd` is this stream's open socket, and `addr`/`len` describe a writable buffer of `len` bytes.
        unsafe { libc::getsockopt(fd, libc::SOL_IP, libc::SO_ORIGINAL_DST, (&raw mut addr).cast(), &mut len) == 0 }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = stream;
        false
    }
}

static CHECKED: AtomicBool = AtomicBool::new(false);

/// On the first AudioSocket connection after start (the first moment there is one to ask about): warns if conntrack tracks
/// the audio, else says it doesn't, so a server that lost its rule is noticed. Once per process; IPv4 only.
pub fn check_first(call_id: &str, stream: &TcpStream) {
    let Ok(local) = stream.local_addr() else { return };
    if !local.is_ipv4() || CHECKED.swap(true, Relaxed) {
        return;
    }
    let port = local.port();
    if tracked(stream) {
        tracing::warn!(
            call_id,
            event = "media.conntrack_tracked",
            port,
            "the kernel's connection tracking follows the audio connections (~2.4% CPU): add the NOTRACK rule for the media ports (RUNBOOK, \"Connection tracking for audio\")"
        );
    } else {
        tracing::info!(
            call_id,
            event = "media.conntrack_untracked",
            port,
            "audio connections are not tracked by the kernel's connection tracking"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use tokio::net::{TcpListener, TcpStream};

    fn ipt(args: &[&str]) {
        let ok = Command::new("iptables").args(args).status().map(|s| s.success()).unwrap_or(false);
        assert!(ok, "iptables {args:?} failed (needs root)");
    }

    /// Deletes the rules it was given when dropped, even if the test panics.
    struct Rules(Vec<Vec<String>>);
    impl Rules {
        fn add(&mut self, rule: &[&str]) {
            ipt(&[&["-I"], rule].concat());
            self.0.push(rule.iter().map(|s| s.to_string()).collect());
        }
    }
    impl Drop for Rules {
        fn drop(&mut self) {
            for r in &self.0 {
                let r: Vec<&str> = r.iter().map(String::as_str).collect();
                let _ = Command::new("iptables").args([&["-D"], r.as_slice()].concat()).status();
            }
        }
    }

    async fn accepted(lis: &TcpListener) -> (TcpStream, TcpStream) {
        let client = TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
        (lis.accept().await.unwrap().0, client)
    }

    #[tokio::test]
    #[ignore = "needs root: adds and removes iptables rules; run with --ignored on a test box, never on a production one"]
    async fn tracked_follows_the_notrack_rule() {
        let mut rules = Rules(Vec::new());
        // The kernel turns conntrack on only once a rule uses it (on .88 Docker's do): add one, as there.
        rules.add(&["INPUT", "-m", "conntrack", "--ctstate", "ESTABLISHED,RELATED", "-j", "ACCEPT"]);
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (ours, _client) = accepted(&lis).await;
        assert!(tracked(&ours), "with conntrack in use and no NOTRACK rule, the connection is tracked");

        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = lis.local_addr().unwrap().port().to_string();
        // The RUNBOOK's three rules (the OUTPUT --dport one matters when Asterisk is on the same machine).
        rules.add(&["PREROUTING", "-t", "raw", "-p", "tcp", "--dport", &port, "-j", "CT", "--notrack"]);
        rules.add(&["OUTPUT", "-t", "raw", "-p", "tcp", "--sport", &port, "-j", "CT", "--notrack"]);
        rules.add(&["OUTPUT", "-t", "raw", "-p", "tcp", "--dport", &port, "-j", "CT", "--notrack"]);
        let (ours, _client) = accepted(&lis).await;
        assert!(!tracked(&ours), "the NOTRACK rule covers the port: not tracked");
    }
}
