//! The Stasis event loop: answers a call, wires it to an AudioSocket
//! externalMedia channel and a bridge, runs the agent for its duration, and
//! tears everything down on hangup.
//!
//! Per-call flow:
//! 1. `StasisStart` (caller) -> load its Dograh workflow and open the STT FIRST, then answer (the caller
//!    rings meanwhile, and is hung up as congestion past `ANSWER_WAIT_SECONDS`); take a port from the pool; BIND and
//!    LISTEN on it (invariant #9: before Asterisk is told the address -- an
//!    address with nothing listening broke production once); create the
//!    externalMedia channel pointed at `MEDIA_IP:port`.
//! 2. That channel's own `StasisStart` -> create a mixing bridge, add both.
//! 3. Accept Asterisk's TCP connection; run the agent (already prepared) until the call ends.
//! 4. `StasisEnd` on either leg -> teardown (idempotent: resources are taken
//!    exactly once, so a double StasisEnd can't double-free a port).
//!
//! Every ARI-facing step runs off the event loop in its own task, so a slow
//! REST call or database read for one call never stalls another's events.

use super::{
    Ari, Event,
    outbound::{OUTBOUND_APP_ARG, OutboundCall},
    uuid_v4,
};
use crate::{
    agent::{
        handler::{ConnectFn, TransferFn},
        shards::Runner,
    },
    callagent::{self, CallEnd, CallInfo, PostCall, log_summary},
    campaign::runner::Probe,
    config::Config,
    dograh::{Store, run::RunCall},
    media::{call as media_call, ports::PortAllocator},
    metrics,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

mod answer;
mod call;
mod teardown;
mod transfer;

#[cfg(test)]
mod tests;

/// The first Stasis argument on a transfer destination's channel, so `on_event` can tell it
/// apart from a new inbound call. (Dograh tags its ARI transfer legs the same way.)
const TRANSFER_APP_ARG: &str = "transfer";
/// Added to the ring timeout for our own wait, so Asterisk's timeout (which hangs the
/// ringing channel up and yields a clear ChannelDestroyed cause) normally fires first.
const TRANSFER_ANSWER_SLACK: Duration = Duration::from_secs(5);

/// How long to wait for Asterisk to open the AudioSocket TCP connection after the bridge is up.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);

/// Past the workflow's max_call_duration, how long the agent gets to say goodbye and hang up before the backstop
/// tears the call down itself.
const BACKSTOP_GRACE: Duration = Duration::from_secs(60);

/// A caller who waited longer than `ANSWER_WAIT_SECONDS` to be answered.
#[derive(Debug)]
struct AnswerWaitExpired;
impl std::fmt::Display for AnswerWaitExpired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("waited too long to be answered")
    }
}
impl std::error::Error for AnswerWaitExpired {}

#[derive(Default)]
struct Res {
    port: Option<u16>,
    listener: Option<TcpListener>,
    bridge: Option<String>,
    external_requested: bool,
    counted_active: bool,
    /// The caller has been answered (an unanswered caller is refused with a SIP reason, not just hung up).
    answered: bool,
    /// An inbound call's workflow and open STT, ready before it was answered; `run_media` takes it.
    prepared: Option<callagent::Prepared>,
    ended: bool,
    /// The transfer destination's channel once a transfer has connected: from then
    /// on the call is caller <-> destination, and teardown hangs that channel up too.
    transferred: Option<String>,
}

struct Call {
    info: CallInfo,
    external_id: String,
    cancel: CancellationToken,
    /// Set for a call Vaani dialed.
    out: Option<Arc<OutboundCall>>,
    /// Scopes the media plane and the agent (a child of `cancel`). A transfer
    /// cancels it to take the agent out of a call that carries on without it.
    media_cancel: CancellationToken,
    /// Cancelled when the externalMedia channel enters Stasis: the setup timeout stops waiting for it.
    arrived: CancellationToken,
    /// When the call was staged (answered): `vaani_call_duration_seconds` runs from here to teardown.
    started: std::time::Instant,
    res: Mutex<Res>,
}

pub struct Manager {
    pub(super) ari: Ari,
    cfg: Arc<Config>,
    ports: PortAllocator,
    store: Store,
    /// Keyed by BOTH channel ids, so a hangup of either leg finds the call.
    calls: Mutex<HashMap<String, Arc<Call>>>,
    /// Transfer destinations that are ringing, by channel id.
    transfers: Mutex<HashMap<String, mpsc::Sender<TransferSignal>>>,
    /// Calls Vaani dialed, by channel id, from dialing until over.
    pub(super) outbound: Mutex<HashMap<String, Arc<OutboundCall>>>,
    pub(super) tracker: TaskTracker,
    /// Says the machine is too busy for another call (the CPU guard); set once, before `run`.
    overloaded: OnceLock<Probe<bool>>,
    setup_sem: Arc<Semaphore>,
    prepare_sem: Arc<Semaphore>,
    /// Ended calls finishing their Dograh record (`POST_CALL_WORKERS` at once).
    pub(super) post: PostCall,
    /// Runs the calls' agents: a task per call, or media shards (`MEDIA_SHARDS`).
    runner: Runner,
}

/// What happened to a ringing transfer destination.
enum TransferSignal {
    Answered,
    /// Destroyed without answering: busy, rejected, no answer (the hangup cause).
    Failed(String),
}

impl Manager {
    pub fn new(ari: Ari, cfg: Arc<Config>, store: Store) -> Arc<Self> {
        let ports = PortAllocator::new(cfg.media_port_base, cfg.media_port_count);
        let (setup_concurrency, prepare_concurrency) = (cfg.setup_concurrency, cfg.prepare_concurrency);
        Arc::new(Self {
            ari,
            post: PostCall::new(cfg.clone(), store.clone()),
            runner: Runner::new(cfg.media_shards, cfg.shard_profile, cfg.shard_receive),
            cfg,
            ports,
            store,
            calls: Mutex::new(HashMap::new()),
            transfers: Mutex::new(HashMap::new()),
            outbound: Mutex::new(HashMap::new()),
            tracker: TaskTracker::new(),
            overloaded: OnceLock::new(),
            setup_sem: Arc::new(Semaphore::new(setup_concurrency)),
            prepare_sem: Arc::new(Semaphore::new(prepare_concurrency)),
        })
    }

    /// Refuses new inbound calls while `f` says the machine is overloaded (the CPU guard).
    pub fn set_overloaded(&self, f: Probe<bool>) {
        let _ = self.overloaded.set(f);
    }

    /// How many answered calls are staged and not yet bridged.
    pub fn setting_up(&self) -> usize {
        let calls = self.calls.lock().unwrap();
        // Each call is in the map under both its channel ids: count it once, under its caller's.
        calls
            .iter()
            .filter(|(id, c)| {
                **id == c.info.id && {
                    let r = c.res.lock().unwrap();
                    !r.ended && !r.counted_active
                }
            })
            .count()
    }

    /// Whether Vaani knows channel `id`: a call being set up or bridged (either leg, or a transfer
    /// destination), a transfer ringing, or a call it dialed.
    pub(super) fn tracks(&self, id: &str) -> bool {
        self.calls.lock().unwrap().contains_key(id)
            || self.transfers.lock().unwrap().contains_key(id)
            || self.outbound.lock().unwrap().contains_key(id)
    }

    /// Every `ORPHAN_SWEEP_SECONDS`, hangs up the channels of this ARI app that Vaani lost track of.
    async fn sweep_loop(self: Arc<Self>, cancel: CancellationToken) {
        let mut tick = tokio::time::interval(self.cfg.orphan_sweep);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.tick().await;
        loop {
            tokio::select! { _ = cancel.cancelled() => return, _ = tick.tick() => {} }
            if !metrics::ARI_CONNECTED.load(Relaxed) {
                continue;
            }
            if let Err(e) = super::sweep::sweep_once(&self.ari, &self.cfg.ari_app, jiff::Timestamp::now(), |id| self.tracks(id)).await {
                tracing::warn!(event = "channel.sweep_failed", error = %format!("{e:#}"), "orphan channel sweep failed");
            }
        }
    }

    /// Dispatches events until `cancel`, then tears every call down and waits
    /// (bounded) for the calls' cleanup.
    pub async fn run(self: Arc<Self>, mut events: mpsc::UnboundedReceiver<Event>, cancel: CancellationToken) {
        if !self.cfg.orphan_sweep.is_zero() {
            self.tracker.spawn(self.clone().sweep_loop(cancel.clone()));
        }
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                ev = events.recv() => match ev {
                    Some(ev) => {
                        metrics::ARI_EVENT_QUEUE.store(events.len() as u64, Relaxed);
                        self.on_event(ev);
                        metrics::CALLS_SETTING_UP.store(self.setting_up() as u64, Relaxed);
                    }
                    None => break,
                },
            }
        }
        self.hangup_ringing_outbound();
        self.teardown_all();
        self.tracker.close();
        // Calls ending now are still writing their Dograh records (recordings upload, costs): wait for them, as
        // long as SHUTDOWN_WAIT_SECONDS allows, and no longer than they need.
        let wait = self.cfg.shutdown_wait;
        if tokio::time::timeout(wait, self.tracker.wait()).await.is_err() {
            tracing::warn!(
                event = "shutdown.incomplete",
                waited_s = wait.as_secs(),
                records_running = metrics::POST_CALL_RUNNING.load(Relaxed),
                records_waiting = metrics::POST_CALL_WAITING.load(Relaxed),
                "shutdown: calls and records still being written after the wait; giving up on them"
            );
        }
    }

    fn on_event(self: &Arc<Self>, ev: Event) {
        match ev {
            Event::StasisStart { channel, args } => {
                // A transfer destination we dialed has answered; it enters this same Stasis
                // app, so it must not be mistaken for a new inbound call.
                if args.first().is_some_and(|a| a == TRANSFER_APP_ARG) {
                    return self.on_transfer_answered(&channel.id);
                }
                // A call we dialed has been answered.
                if args.first().is_some_and(|a| a == OUTBOUND_APP_ARG) {
                    return self.on_outbound_answered(channel);
                }
                let found = self.calls.lock().unwrap().get(&channel.id).cloned();
                match found {
                    // The externalMedia leg arriving: complete the bridge.
                    Some(call) if call.external_id == channel.id => {
                        call.arrived.cancel();
                        let m = self.clone();
                        self.tracker.spawn(async move { m.complete_bridge(call).await });
                    }
                    Some(_) => {} // the caller leg again; nothing to do
                    // A media channel of ours that no call is waiting for (its call was already torn down or
                    // timed out) is not a new caller: hang it up.
                    None if channel.name.starts_with("AudioSocket/") => {
                        tracing::warn!(event = "call.media_orphan", channel_id = %channel.id, name = %channel.name,
                            "media channel entered Stasis but its call is gone; hanging it up");
                        let (m, id) = (self.clone(), channel.id);
                        self.tracker.spawn(async move {
                            let _ = m.ari.hangup(&id).await;
                        });
                    }
                    None => self.start_call(channel),
                }
            }
            Event::StasisEnd { channel } => {
                let call = self.calls.lock().unwrap().get(&channel.id).cloned();
                if let Some(call) = call {
                    let leg = if channel.id == call.info.id { "caller" } else { "externalMedia" };
                    tracing::info!(call_id = %call.info.id, event = "call.hangup", leg, channel_id = %channel.id, "call ended by leg");
                    self.teardown(&call);
                }
            }
            // StasisEnd alone doesn't say WHY a channel left; the hangup cause
            // tells a normal clearing (16) from carrier drops and Asterisk-side kicks.
            Event::ChannelDestroyed { channel, cause, cause_txt } => {
                let call_id = self.calls.lock().unwrap().get(&channel.id).map(|c| c.info.id.clone()).unwrap_or_else(|| channel.id.clone());
                tracing::info!(call_id = %call_id, event = "channel.destroyed", channel_id = %channel.id, cause, cause_txt, "channel destroyed");
                // A ringing transfer destination that went away without answering.
                if let Some(tx) = self.transfers.lock().unwrap().get(&channel.id) {
                    let _ = tx.try_send(TransferSignal::Failed(format!("{cause_txt}, cause {cause}")));
                }
                self.on_outbound_destroyed(&channel.id, cause, &cause_txt);
            }
            // Events during the gap, StasisEnd above all, are unrecoverable: any
            // call spanning it may be over without us knowing -- a billable
            // channel and a leaked port. Tearing down is the conservative
            // recovery (a blip sacrifices healthy calls too).
            // Only the caller's own keys: our externalMedia leg (or a transfer leg) carrying the same tones would log them twice.
            Event::ChannelDtmfReceived { channel, digit, duration_ms } => {
                let call = self.calls.lock().unwrap().get(&channel.id).cloned();
                match call {
                    Some(call) if call.info.id == channel.id => {
                        metrics::KEYPRESSES[metrics::KEY_SOURCE_ARI].fetch_add(1, Relaxed);
                        tracing::info!(call_id = %call.info.id, event = "dtmf.key", digit = %digit, source = "ari", duration_ms,
                            "the caller pressed a key");
                    }
                    _ => tracing::debug!(channel_id = %channel.id, digit = %digit, event = "dtmf.key_ignored",
                        "a key on a channel that isn't a call's caller"),
                }
            }
            Event::Reconnected => {
                if !self.calls.lock().unwrap().is_empty() {
                    tracing::warn!("ari websocket reconnected after a drop; tearing down all calls (events during the gap were lost)");
                    self.teardown_all();
                }
            }
        }
    }
}
