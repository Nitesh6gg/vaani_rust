//! `bench_sip_calls`: N concurrent calls over the SIP path against SIPp peers on loopback, to measure what a SIP
//! call costs. Each call is the placer's own pieces (endpoint, `invite_option`, `parse_answer`, `media::spawn`) with
//! the agent replaced by an echo of the newest caller frame each tick (the R&D's per-call work).
//!
//! `BENCH_CALLS=1000 cargo test --release bench_sip_calls -- --ignored --nocapture` (needs `sipp` on PATH).

use super::SipStack;
use super::invite::{Target, invite_option, parse_answer, sdp_offer};
use super::peers::Peers;
use crate::config::{Config, Telephony};
use crate::media::call::new_ticker;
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

/// The value of one series in the /metrics page (0 if it isn't there).
fn series(name: &str) -> f64 {
    metrics::render().lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok()).unwrap_or(0.0)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "load bench: needs sipp; run with --release --ignored --nocapture"]
async fn bench_sip_calls() {
    let n: usize = std::env::var("BENCH_CALLS").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    let instances = n.div_ceil(PER_SIPP);
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/rnd/direct-sip/sipp");
    let mut sipps = Vec::new();
    for i in 0..instances {
        let (lo, port) = (42000 + i * 400, SIPP_PORT + i as u16);
        sipps.push(
            tokio::process::Command::new("sipp")
                .current_dir(dir)
                .args(["-sf", "uas_pcmu.xml", "-i", "127.0.0.1", "-p", &port.to_string(), "-nostdin", "-rtp_threadtasks", "50"])
                .args(["-min_rtp_port", &lo.to_string(), "-max_rtp_port", &(lo + 399).to_string()])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .expect("sipp on PATH"),
        );
    }
    // ponytail: SIPp has no readiness signal; a second is ample on loopback.
    tokio::time::sleep(Duration::from_secs(1)).await;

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
    let mut pace = tokio::time::interval(Duration::from_millis(1000 / CPS));
    let mut calls = Vec::new();
    for i in 0..n {
        pace.tick().await;
        let (stack, peers, cancel, active, failed) = (stack.clone(), peers.clone(), cancel.clone(), active.clone(), failed.clone());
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
            let (remote, codec) = parse_answer(&answer).unwrap();
            let mut io = super::media::spawn(id, socket, remote, codec, Duration::from_secs(30), cancel.child_token());
            active.fetch_add(1, Relaxed);
            let mut tick = new_ticker();
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = io.closed.cancelled() => break,
                    _ = tick.tick() => {
                        let mut newest = None;
                        while let Ok(f) = io.inbound.try_recv() {
                            newest = Some(f);
                        }
                        if let Some(f) = newest {
                            let _ = io.outbound.try_send(f);
                        }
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
    let (late0, ticks0) = (series(r#"vaani_pacer_drift_ms_bucket{le="5"}"#), series("vaani_pacer_drift_ms_count"));
    let (cpu0, t0) = (metrics::proc_stats().cpu_seconds, Instant::now());
    let mut samples = Vec::new();
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        samples.push(active.load(Relaxed));
    }
    let cores = (metrics::proc_stats().cpu_seconds - cpu0) / t0.elapsed().as_secs_f64();
    let (late1, ticks1) = (series(r#"vaani_pacer_drift_ms_bucket{le="5"}"#), series("vaani_pacer_drift_ms_count"));
    let avg = samples.iter().sum::<usize>() as f64 / samples.len() as f64;
    println!(
        "bench_sip_calls calls={n} active_avg={avg:.0} failed={} cores={cores:.3} core_per_call={:.5} rss_mb={} inbound_dropped={} \
         late_ticks_over_5ms={} of {} rtp_dropped_pt={} rtp_dropped_malformed={}",
        failed.load(Relaxed),
        cores / avg.max(1.0),
        metrics::proc_stats().resident_bytes / (1 << 20),
        metrics::MEDIA_INBOUND_DROPPED.load(Relaxed) - dropped0,
        (ticks1 - ticks0) - (late1 - late0),
        ticks1 - ticks0,
        metrics::RTP_DROPPED[metrics::RTP_DROPPED_PT].load(Relaxed) - rtp_pt0,
        metrics::RTP_DROPPED[metrics::RTP_DROPPED_MALFORMED].load(Relaxed) - rtp_bad0,
    );
    cancel.cancel();
    for c in calls {
        let _ = c.await;
    }
    drop(sipps);
}
