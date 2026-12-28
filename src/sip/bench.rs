//! `bench_sip_calls`: N concurrent calls over the SIP path against SIPp peers on loopback, to measure what a SIP
//! call costs. Each call is the placer's own pieces (endpoint, `invite_option`, `parse_sdp`, `media::spawn`) with
//! the agent replaced by an echo of the newest caller frame each tick (the R&D's per-call work).
//!
//! `BENCH_CALLS=1000 cargo test --release bench_sip_calls -- --ignored --nocapture` (needs `sipp` on PATH; 3.6, Debian
//! 12's, gets `-mp`). Fails if a SIPp exits at start or any call fails. `TOKIO_WORKER_THREADS` sets the runtime's
//! workers (default one per core), which the CPU follows (docs/performance/BENCHMARK.md, Dec 22).

use super::SipStack;
use super::invite::{Target, invite_option, parse_sdp, sdp_offer};
use super::peers::Peers;
use crate::agent::{
    calllog::Summary,
    extract::Finisher,
    shards::{Shards, Steppable},
};
use crate::config::{Config, Telephony};
use crate::media::call::{MediaIo, MediaMode, new_ticker};
use crate::metrics;
use rsipstack::sip::StatusCodeKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

/// One SIPp instance runs out of RTP ports at ~100 calls, so the load is split over instances of at most this many.
const PER_SIPP: usize = 90;
const CPS: u64 = 20;
const SIPP_PORT: u16 = 5200;
const OUR_RTP: u16 = 20000;

/// The R&D's per-call work: the newest caller frame back to the caller.
fn echo_newest(io: &mut MediaIo) {
    let mut newest = None;
    io.read_frames(&mut |f| newest = Some(f));
    io.emit(newest);
}

/// One bench call for a shard: its echo each tick.
struct EchoCall {
    id: String,
    io: MediaIo,
    cancel: CancellationToken,
}

impl Steppable for EchoCall {
    fn tick(&mut self) {
        echo_newest(&mut self.io);
    }
    fn done(&self) -> bool {
        self.cancel.is_cancelled() || self.io.closed.is_cancelled()
    }
    fn call_id(&self) -> &str {
        &self.id
    }
    fn finish(self: Box<Self>) -> (Summary, Finisher) {
        self.on_panic()
    }
    fn on_panic(&self) -> (Summary, Finisher) {
        (Summary::default(), Finisher::none(self.id.clone(), crate::ai::llm::LlmClient::new("http://127.0.0.1:1", "k", "m")))
    }
}

/// The value of one series in a /metrics page (0 if it isn't there).
fn series(page: &str, name: &str) -> f64 {
    page.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok()).unwrap_or(0.0)
}

/// Pacer ticks over 5 ms late and all ticks so far, from ONE render: two renders are ~50,000 ticks apart at 1,000 calls.
fn ticks() -> (f64, f64) {
    let page = metrics::render();
    let count = series(&page, "vaani_pacer_drift_ms_count");
    (count - series(&page, r#"vaani_pacer_drift_ms_bucket{le="5"}"#), count)
}

/// `sipp -v`'s major and minor version.
fn sipp_version(out: &str) -> Option<(u32, u32)> {
    let v = out.split("SIPp v").nth(1)?;
    let mut parts = v.split(|c: char| !c.is_ascii_digit()).map(str::parse);
    Some((parts.next()?.ok()?, parts.next()?.ok()?))
}

/// SIPp's RTP port arguments: the range from 3.7, only the base (`-mp`) before (Debian 12 ships 3.6.1).
fn sipp_rtp_args(version: (u32, u32), lo: usize) -> Vec<String> {
    if version >= (3, 7) {
        vec!["-min_rtp_port".into(), lo.to_string(), "-max_rtp_port".into(), (lo + 399).to_string()]
    } else {
        vec!["-mp".into(), lo.to_string()]
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "load bench: needs sipp; run with --release --ignored --nocapture"]
async fn bench_sip_calls() {
    let n: usize = std::env::var("BENCH_CALLS").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    let instances = n.div_ceil(PER_SIPP);
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/rnd/direct-sip/sipp");
    let v = std::process::Command::new("sipp").arg("-v").output().expect("sipp on PATH");
    let version = sipp_version(&String::from_utf8_lossy(&v.stdout)).expect("sipp -v names a version");
    let mut sipps = Vec::new();
    for i in 0..instances {
        let (lo, port) = (42000 + i * 400, SIPP_PORT + i as u16);
        let err = std::env::temp_dir().join(format!("bench-sipp-{i}.err"));
        sipps.push((
            tokio::process::Command::new("sipp")
                .current_dir(dir)
                .args(["-sf", "uas_pcmu.xml", "-i", "127.0.0.1", "-p", &port.to_string(), "-nostdin", "-rtp_threadtasks", "50"])
                .args(sipp_rtp_args(version, lo))
                .stdout(std::process::Stdio::null())
                .stderr(std::fs::File::create(&err).unwrap())
                .kill_on_drop(true)
                .spawn()
                .expect("sipp on PATH"),
            err,
        ));
    }
    // ponytail: SIPp has no readiness signal; a second is ample on loopback.
    tokio::time::sleep(Duration::from_secs(1)).await;
    for (sipp, err) in &mut sipps {
        if let Some(status) = sipp.try_wait().unwrap() {
            panic!("SIPp exited at start ({status}): {}", std::fs::read_to_string(err).unwrap_or_default());
        }
    }

    let mut cfg = Config::for_test("postgres://unused@127.0.0.1:1/x");
    cfg.telephony = Telephony::Sip;
    cfg.sip_bind = "127.0.0.1:5090".parse().unwrap();
    cfg.sip_public_ip = Some("127.0.0.1".parse().unwrap());
    let cfg = Arc::new(cfg);
    let stack = SipStack::start(cfg.clone(), CancellationToken::new()).await.unwrap();
    let json = (0..instances)
        .map(|i| format!(r#""s{i}": {{"host": "127.0.0.1", "port": {}, "invite_rate": 1000}}"#, SIPP_PORT + i as u16))
        .collect::<Vec<_>>()
        .join(",");
    let peers = Arc::new(Peers::from_json(&format!("{{{json}}}"), 1000).unwrap());

    let cancel = CancellationToken::new();
    let (active, failed) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let dropped0 = metrics::MEDIA_INBOUND_DROPPED.load(Relaxed);
    let (rtp_pt0, rtp_bad0) =
        (metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].load(Relaxed), metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].load(Relaxed));
    // BENCH_SHARDS=N: each call's echo is stepped by one of N shards, its RTP sent from the shard's tick (A4).
    let bench_shards: usize = std::env::var("BENCH_SHARDS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
    let shards = (bench_shards > 0).then(|| Shards::new(bench_shards));
    // BENCH_RECEIVE=1 (with BENCH_SHARDS): the shards also read each call's RTP socket (shard receive): no media task.
    let mode = match (shards.is_some(), std::env::var("BENCH_RECEIVE").is_ok_and(|v| v == "1")) {
        (false, _) => MediaMode::Tasks,
        (true, false) => MediaMode::Direct,
        (true, true) => MediaMode::Receive,
    };
    // BENCH_RTP_MEASURE=1: measure each call's RTP arrival (RTP_MEASURE).
    let measure = std::env::var("BENCH_RTP_MEASURE").is_ok_and(|v| v == "1");
    let mut pace = tokio::time::interval(Duration::from_millis(1000 / CPS));
    let mut calls = Vec::new();
    for i in 0..n {
        pace.tick().await;
        let (stack, peers, cancel, active, failed) = (stack.clone(), peers.clone(), cancel.clone(), active.clone(), failed.clone());
        let shards = shards.clone();
        calls.push(tokio::spawn(async move {
            let name = format!("s{}", i % instances);
            let (peer, _) = peers.get(&name).unwrap();
            let port = OUR_RTP + 2 * i as u16;
            let socket = UdpSocket::bind(("127.0.0.1", port)).await.unwrap();
            let id = format!("vaani-sip-bench-{i}");
            let target = Target { number: format!("98765{i:05}"), peer: name };
            let opt = invite_option(peer, &target, "7313744524", stack.local, sdp_offer(stack.local.ip(), port, i as u64)).unwrap();
            let opt = rsipstack::dialog::invitation::InviteOption { call_id: Some(id.clone()), ..opt };
            let (state_tx, _states) = stack.dialog_layer().new_dialog_state_channel();
            let (dialog, fut) = stack.dialog_layer().do_invite_future(opt, state_tx).unwrap();
            let answer = match fut.await {
                Ok((_, Some(r))) if r.status_code.kind() == StatusCodeKind::Successful => String::from_utf8_lossy(&r.body).into_owned(),
                _ => return failed.fetch_add(1, Relaxed),
            };
            let (remote, codec) = parse_sdp(&answer).unwrap();
            let call_cancel = cancel.child_token();
            let opts = super::media::RtpOpts { measure, dtmf_pt: None };
            let mut io = super::media::spawn(id.clone(), socket, remote, codec, call_cancel.clone(), mode, opts);
            active.fetch_add(1, Relaxed);
            if let Some(shards) = shards {
                shards.run_call(Box::new(EchoCall { id, io, cancel: call_cancel.clone() }), call_cancel).await;
            } else {
                let mut tick = new_ticker();
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = io.closed.cancelled() => break,
                        _ = tick.tick() => echo_newest(&mut io),
                    }
                }
            }
            active.fetch_sub(1, Relaxed);
            let _ = dialog.hangup().await;
            0
        }));
    }

    // Settle, then a 30 s window: process CPU over it, active calls sampled each second.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let (late0, ticks0) = ticks();
    let (cpu0, t0) = (metrics::proc_stats().cpu_seconds, Instant::now());
    let mut samples = Vec::new();
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        samples.push(active.load(Relaxed));
    }
    let cores = (metrics::proc_stats().cpu_seconds - cpu0) / t0.elapsed().as_secs_f64();
    let (late1, ticks1) = ticks();
    let avg = samples.iter().sum::<usize>() as f64 / samples.len() as f64;
    println!(
        "bench_sip_calls calls={n} shards={bench_shards} active_avg={avg:.0} failed={} cores={cores:.3} core_per_call={:.5} rss_mb={} inbound_dropped={} \
         late_ticks_over_5ms={} of {} rtp_dropped_pt={} rtp_dropped_malformed={}",
        failed.load(Relaxed),
        cores / avg.max(1.0),
        metrics::proc_stats().resident_bytes / (1 << 20),
        metrics::MEDIA_INBOUND_DROPPED.load(Relaxed) - dropped0,
        late1 - late0,
        ticks1 - ticks0,
        metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].load(Relaxed) - rtp_pt0,
        metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].load(Relaxed) - rtp_bad0,
    );
    cancel.cancel();
    for c in calls {
        let _ = c.await;
    }
    drop(sipps);
    assert_eq!(failed.load(Relaxed), 0, "calls failed: SIPp's errors are in {}", std::env::temp_dir().join("bench-sipp-*.err").display());
}

#[test]
fn sipp_below_3_7_gets_mp_instead_of_the_rtp_port_range() {
    assert_eq!(sipp_version(" SIPp v3.7.2-TLS-SCTP-PCAP.\n"), Some((3, 7)));
    assert_eq!(sipp_version("SIPp v3.6.1-TLS-SCTP-PCAP-RTPSTREAM.\n"), Some((3, 6)));
    assert_eq!(sipp_version("command not found"), None);
    assert_eq!(sipp_rtp_args((3, 7), 42000), ["-min_rtp_port", "42000", "-max_rtp_port", "42399"]);
    assert_eq!(sipp_rtp_args((4, 0), 42000), ["-min_rtp_port", "42000", "-max_rtp_port", "42399"]);
    assert_eq!(sipp_rtp_args((3, 6), 42000), ["-mp", "42000"]);
}
