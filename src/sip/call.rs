//! What both directions share once a SIP call is answered: the RTP ports, the tasks shutdown waits for, and the answered
//! call itself (media, agent, BYE either way, the Dograh record).

use super::SipStack;
use super::media::{self, Codec};
use crate::agent::shards::Runner;
use crate::callagent::{CallEnd, CallInfo, PostCall, Prepared, log_summary};
use crate::campaign::runner::Probe;
use crate::config::Config;
use crate::dograh::Store;
use crate::dograh::run::RunCall;
use crate::media::call::MediaStats;
use crate::media::ports::PortAllocator;
use crate::metrics;
use anyhow::{Context, Result};
use rsipstack::dialog::dialog::{DialogState, DialogStateReceiver, TerminatedReason};
use rsipstack::dialog::invite_dialog::InviteDialog;
use rsipstack::transaction::key::TransactionRole;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// After the workflow's max duration, how long the agent's own goodbye may take before the call is torn down (as ARI's).
const BACKSTOP_GRACE: Duration = Duration::from_secs(60);

/// The SIP side of the process, shared by the dialer's calls and the peers' calls.
pub(crate) struct Shared {
    pub(super) stack: Arc<SipStack>,
    pub(super) cfg: Arc<Config>,
    pub(super) store: Store,
    post: Arc<PostCall>,
    /// RTP ports, as indexes: call `i` uses `RTP_PORT_MIN + 2i` (even ports, so a peer's RTCP to port+1 never lands on
    /// another call's RTP).
    pub(super) ports: PortAllocator,
    /// Every call from its INVITE to its record written: shutdown waits for these.
    pub(super) tracker: TaskTracker,
    /// Cancelled by shutdown: no new calls, ringing ones ended, answered ones hung up.
    pub(super) stopping: CancellationToken,
    /// The CPU guard (`LOAD_SHED_CPU_PERCENT`): a peer's new call is refused while it says overloaded.
    pub(super) overloaded: OnceLock<Probe<bool>>,
    /// How many peers' calls get their agent ready at once (`PREPARE_CONCURRENCY`).
    pub(super) prepare_sem: Semaphore,
    /// Runs the calls' agents: a task per call, or media shards (`MEDIA_SHARDS`).
    pub(super) runner: Runner,
}

/// An answered call's SIP side: its port, its dialog, and the task answering the dialog's requests. (Its RTP socket goes
/// to the media tasks: `run_live` takes it.)
pub(super) struct Live {
    pub id: String,
    pub info: CallInfo,
    pub port_index: u16,
    pub dialog: InviteDialog,
    /// Ends the call (a child of `stopping`: shutdown hangs it up too).
    pub cancel: CancellationToken,
    /// A BYE has been sent or received, so `end` sends none.
    pub bye: Arc<AtomicBool>,
    pub states: JoinHandle<()>,
    /// The telephone-event payload type agreed for this call (SIP_DTMF), else `None`.
    pub dtmf_pt: Option<u8>,
}

impl Shared {
    pub(super) fn new(stack: Arc<SipStack>, cfg: Arc<Config>, store: Store, post: Arc<PostCall>) -> Arc<Self> {
        let ports = PortAllocator::new(0, (cfg.rtp_port_max.saturating_sub(cfg.rtp_port_min) / 2).max(1));
        let cfg_prepare = cfg.prepare_concurrency.max(1);
        let (cfg_shards, cfg_profile, cfg_receive) = (cfg.media_shards, cfg.shard_profile, cfg.shard_receive);
        Arc::new(Self {
            stack,
            cfg,
            store,
            post,
            ports,
            tracker: TaskTracker::new(),
            stopping: CancellationToken::new(),
            overloaded: OnceLock::new(),
            prepare_sem: Semaphore::new(cfg_prepare),
            runner: Runner::new(cfg_shards, cfg_profile, cfg_receive),
        })
    }

    /// A free RTP port, bound: its index and socket. `Err` when none is free or the bind fails (the index is freed).
    pub(super) async fn bind_rtp(&self) -> Result<(u16, UdpSocket)> {
        let index = self.ports.alloc().context("sip: no free RTP port")?;
        metrics::MEDIA_PORTS_IN_USE.fetch_add(1, Relaxed);
        let port = self.rtp_port(index);
        match UdpSocket::bind(SocketAddr::new(self.cfg.sip_bind.ip(), port)).await {
            Ok(s) => Ok((index, s)),
            Err(e) => {
                self.free_port(index);
                Err(e).with_context(|| format!("sip: binding RTP port {port}"))
            }
        }
    }

    pub(super) fn free_port(&self, index: u16) {
        self.ports.free(index);
        metrics::MEDIA_PORTS_IN_USE.fetch_sub(1, Relaxed);
    }

    pub(super) fn rtp_port(&self, index: u16) -> u16 {
        self.cfg.rtp_port_min + 2 * index
    }

    /// The answered call's SIP side, its dialog served from now on: the peer's BYE (Terminated) ends the call at once;
    /// in-dialog re-INVITE/UPDATE/OPTIONS get 200, an offer answered with `sdp` (ours, as sent).
    pub(super) fn live(
        &self,
        id: String,
        info: CallInfo,
        port_index: u16,
        dialog: InviteDialog,
        states: DialogStateReceiver,
        sdp: String,
    ) -> Live {
        let cancel = self.stopping.child_token();
        let bye = Arc::new(AtomicBool::new(false));
        // rsipstack names a BYE by the role of whoever sent it: the peer's is the UAS's when we called, the UAC's when it did.
        let we_called = dialog.role() == TransactionRole::Client;
        let states = tokio::spawn(serve_dialog(id.clone(), states, sdp, we_called, cancel.clone(), bye.clone()));
        Live { id, info, port_index, dialog, cancel, bye, states, dtmf_pt: None }
    }

    /// The answered call is over: release it all, and BYE unless the dialog already ended (a BYE of ours that was
    /// answered, or the peer's).
    pub(super) async fn end(&self, live: &Live) {
        live.cancel.cancel();
        live.states.abort();
        self.free_port(live.port_index);
        let (dialogs, dialog) = (self.stack.dialog_layer().clone(), live.dialog.clone());
        if live.bye.load(Relaxed) {
            return dialogs.remove_dialog(&dialog.id());
        }
        // In the background (shutdown waits for it): the call's outcome doesn't wait on a peer that won't answer a BYE.
        tracing::info!(call_id = %live.id, component = "sip", event = "sip.bye", who = "vaani", "call over: BYE");
        self.tracker.spawn(async move {
            let _ = dialog.hangup().await;
            dialogs.remove_dialog(&dialog.id());
        });
    }

    /// The agent runs the answered call; then the call is released, `on_end` called with the agent's end reason, and its
    /// Dograh record written: the
    /// run the dialer made (`info.run_id`), else one created now, as over ARI.
    pub(super) async fn run_live(
        self: &Arc<Self>,
        live: Live,
        socket: UdpSocket,
        remote: SocketAddr,
        codec: Codec,
        prepared: Prepared,
        on_end: impl FnOnce(Option<&'static str>) + Send,
    ) {
        let id = live.id.clone();
        let cancel = live.cancel.clone();
        metrics::call_started(live.info.direction);
        let _active = metrics::Counted::new(&metrics::CALLS_ACTIVE);

        // The backstop, as over ARI: MAX_CALL_DURATION_SECONDS when set, else the workflow's own limit plus a grace for the
        // goodbye. The agent ends the call at its limit; this ends it if that hangup never took (a BYE lost, a peer that
        // never answers it). `end` then sends the BYE again.
        let backstop = if self.cfg.max_call_duration > Duration::ZERO {
            Some(self.cfg.max_call_duration)
        } else {
            (prepared.max_duration() > Duration::ZERO).then(|| prepared.max_duration() + BACKSTOP_GRACE)
        };
        if let Some(after) = backstop {
            let (c, call_id) = (cancel.clone(), id.clone());
            self.tracker.spawn(async move {
                tokio::select! {
                    _ = c.cancelled() => {}
                    _ = tokio::time::sleep(after) => {
                        tracing::warn!(call_id = %call_id, event = "call.max_duration_backstop", after_s = after.as_secs(), "max call duration reached; hanging up");
                        c.cancel();
                    }
                }
            });
        }

        let meta = prepared.run_meta();
        let store = self.store.clone();
        let run = match live.info.run_id {
            // The dialer's run, made before dialing (so even an unanswered call is recorded): it starts now.
            Some(run_id) => tokio::spawn(async move { store.mark_run_running(run_id).await.map(|()| run_id) }),
            None => {
                let (meta, rc) = (
                    meta.clone(),
                    RunCall {
                        call_id: id.clone(),
                        caller_number: live.info.caller_number.clone(),
                        called_number: live.info.called_number.clone(),
                    },
                );
                tokio::spawn(async move { store.start_run(&meta, &rc).await })
            }
        };

        let opts = media::RtpOpts { measure: self.cfg.rtp_measure, dtmf_pt: live.dtmf_pt };
        let media = media::spawn(id.clone(), socket, remote, codec, cancel.child_token(), self.runner.media_mode(), opts);
        tracing::info!(call_id = %id, component = "media", event = "media.started", remote = %remote, codec = ?codec, "RTP media running");
        let stats = media.stats.clone();
        if self.cfg.media_dead_timeout > Duration::ZERO {
            let quiet = self.cfg.media_dead_timeout;
            self.tracker.spawn(keepalive(id.clone(), live.dialog.clone(), stats.clone(), quiet, cancel.clone()));
        }

        let (d, c, b, hang_id) = (live.dialog.clone(), cancel.clone(), live.bye.clone(), id.clone());
        let hangup: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (d, c, b, hang_id) = (d.clone(), c.clone(), b.clone(), hang_id.clone());
            tokio::spawn(async move {
                if b.load(Relaxed) {
                    return; // the dialog is over already
                }
                tracing::info!(call_id = %hang_id, component = "sip", event = "sip.bye", who = "agent", "agent hung up: BYE");
                // Asked again (the agent's max duration with its first hangup still not taken), it sends the BYE again.
                if d.hangup().await.is_err() && d.hangup().await.is_err() {
                    tracing::warn!(call_id = %hang_id, event = "call.hangup_failed", "the BYE failed twice; the max duration backstop ends the call");
                    return;
                }
                b.store(true, Relaxed);
                c.cancel();
            });
        });
        let (agent_cfg, io) = prepared.into_agent(&self.cfg, &id, media, hangup, None);
        let started = std::time::Instant::now();
        let (summary, finisher) = self.runner.run(agent_cfg, io, cancel.clone()).await;
        let duration = started.elapsed();
        self.end(&live).await;
        crate::telemetry::end_call(&id);
        log_summary(&id, duration, &summary, &stats);
        rtp_summary(&id, &stats, self.cfg.rtp_measure);
        on_end(summary.end_reason);
        self.post.record(&id, CallEnd { meta, run, summary, finisher, duration }).await;
        crate::telemetry::forget_call(&id);
    }
}

/// Per-call RTP health, logged and added to the metrics when the call ends: what arrived and, with RTP_MEASURE (`measured`),
/// how (there is no jitter buffer, `sip::arrival` measures what one would have to absorb).
fn rtp_summary(id: &str, stats: &MediaStats, measured: bool) {
    if !measured {
        tracing::info!(call_id = %id, component = "media", event = "rtp.summary", packets_in = stats.packets_in.load(Relaxed),
            gaps = stats.rtp_gaps.load(Relaxed), dropped_pt = stats.rtp_dropped_pt.load(Relaxed), malformed = stats.malformed.load(Relaxed),
            dropped_source = stats.rtp_dropped_source.load(Relaxed), "RTP received");
        return;
    }
    // Whose clock timed the packets: the kernel's (shard receive) or the reader task's, which adds its wake-up delay.
    let times = if stats.rtp_kernel_times.load(Relaxed) > 0 { "kernel" } else { "reader" };
    let ms = |c: &std::sync::atomic::AtomicU64| c.load(Relaxed) as f64 / 1000.0;
    let late = stats.rtp_late.each_ref().map(|c| c.load(Relaxed));
    let (lost, jitter_ms) = (stats.rtp_lost.load(Relaxed), ms(&stats.rtp_jitter_us));
    tracing::info!(call_id = %id, component = "media", event = "rtp.summary", packets_in = stats.packets_in.load(Relaxed),
        gaps = stats.rtp_gaps.load(Relaxed), dropped_pt = stats.rtp_dropped_pt.load(Relaxed), malformed = stats.malformed.load(Relaxed),
        dropped_source = stats.rtp_dropped_source.load(Relaxed), lost, reordered = stats.rtp_reordered.load(Relaxed),
        duplicates = stats.rtp_duplicates.load(Relaxed), pauses = stats.rtp_pauses.load(Relaxed), jitter_ms,
        jitter_max_ms = ms(&stats.rtp_jitter_max_us), late_20 = late[0], late_40 = late[1], late_80 = late[2], times,
        "RTP received");
    metrics::RTP_LOST.fetch_add(lost, Relaxed);
    for (total, n) in metrics::RTP_LATE.iter().zip(late) {
        total.fetch_add(n, Relaxed);
    }
    if stats.packets_in.load(Relaxed) > 1 {
        metrics::RTP_JITTER_MS.observe(jitter_ms);
    }
}

/// The answered dialog's events: Terminated (the peer's BYE, or ours completing) ends the call at once; re-INVITE
/// and UPDATE get 200, with our offer as sent when they carry an offer (same o= session id and version, RFC 3264 8),
/// OPTIONS 200.
async fn serve_dialog(
    id: String,
    mut states: DialogStateReceiver,
    sdp: String,
    we_called: bool,
    cancel: CancellationToken,
    bye: Arc<AtomicBool>,
) {
    use rsipstack::sip::{Header, Method, StatusCode};
    while let Some(st) = states.recv().await {
        match st {
            DialogState::Terminated(_, reason) => {
                bye.store(true, Relaxed);
                let by_peer =
                    if we_called { matches!(reason, TerminatedReason::UasBye) } else { matches!(reason, TerminatedReason::UacBye) };
                if by_peer {
                    tracing::info!(call_id = %id, component = "sip", event = "sip.bye", who = "peer", reason = ?reason, "the peer hung up");
                }
                cancel.cancel();
                return;
            }
            DialogState::Updated(_, req, h) => {
                // An offer gets our SDP as the answer: a re-INVITE always (one without SDP asks us for an offer), an
                // UPDATE when it carries one (RFC 3311).
                let (headers, body) = if req.method == Method::Invite || !req.body.is_empty() {
                    (Some(vec![Header::ContentType("application/sdp".into())]), Some(sdp.clone().into_bytes()))
                } else {
                    (None, None)
                };
                let _ = h.respond(StatusCode::OK, headers, body).await;
            }
            DialogState::Options(_, _, h) => {
                let _ = h.reply(StatusCode::OK).await;
            }
            DialogState::Info(_, _, h) | DialogState::Notify(_, _, h) | DialogState::Message(_, _, h) => {
                let _ = h.reply(StatusCode::OK).await;
            }
            DialogState::Refer(_, _, h) | DialogState::Publish(_, _, h) => {
                let _ = h.reply(StatusCode::NotImplemented).await;
            }
            _ => {}
        }
    }
}

/// How long the peer gets to answer the keep-alive's OPTIONS (over UDP it is resent meanwhile, from 0.5 s).
const KEEPALIVE_WAIT: Duration = if cfg!(test) { Duration::from_secs(2) } else { Duration::from_secs(8) };

/// Whether the peer still has the call, asked only when it has sent no RTP for `quiet` (MEDIA_DEAD_TIMEOUT_SECONDS): an
/// in-dialog OPTIONS, again every `quiet` while it stays quiet. A peer with silence suppression sends no RTP while the
/// caller is quiet (.230 did, Dec 23), so no RTP alone never ends a call: any answer but 481/408 is a yes and the call goes
/// on (its silence is the agent's to handle). No answer, 481 or 408: the peer is gone, and the call ends.
async fn keepalive(
    id: String,
    dialog: InviteDialog,
    stats: Arc<crate::media::call::MediaStats>,
    quiet: Duration,
    cancel: CancellationToken,
) {
    use rsipstack::sip::{Method, StatusCode};
    loop {
        let since = Duration::from_millis(stats.caller_audio().end_gap_ms);
        let wait = quiet.saturating_sub(since);
        if !wait.is_zero() {
            tokio::select! { _ = cancel.cancelled() => return, _ = tokio::time::sleep(wait) => continue }
        }
        let answer = tokio::select! {
            _ = cancel.cancelled() => return,
            r = tokio::time::timeout(KEEPALIVE_WAIT, dialog.request(Method::Options, None, None)) => r,
        };
        let code = match answer {
            Ok(Ok(Some(r))) => Some(r.status_code),
            _ => None,
        };
        match code {
            Some(c) if !matches!(c, StatusCode::CallTransactionDoesNotExist | StatusCode::RequestTimeout) => {
                tracing::debug!(call_id = %id, component = "sip", event = "sip.keepalive", quiet_ms = since.as_millis() as u64,
                    answer = c.code(), "no RTP, but the peer still has the call");
                tokio::select! { _ = cancel.cancelled() => return, _ = tokio::time::sleep(quiet) => {} }
            }
            _ => {
                let answer = code.map_or_else(|| "none".to_string(), |c| c.code().to_string());
                tracing::warn!(call_id = %id, component = "sip", event = "sip.peer_gone", quiet_ms = since.as_millis() as u64, answer,
                    "no RTP and the peer no longer answers for the call; ending it");
                metrics::MEDIA_WATCHDOG_TIMEOUTS.fetch_add(1, Relaxed);
                cancel.cancel();
                return;
            }
        }
    }
}

/// Drops every datagram waiting on `socket`; returns how many.
pub(super) fn discard_queued(socket: &UdpSocket) -> usize {
    let mut buf = [0u8; 2048];
    let mut n = 0;
    while socket.try_recv_from(&mut buf).is_ok() {
        n += 1;
    }
    n
}
