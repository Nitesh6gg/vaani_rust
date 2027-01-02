//! Vaani (Rust): real-time voice agent. Asterisk ARI + AudioSocket media plane,
//! Sarvam STT/TTS, an OpenAI-compatible LLM, Earshot VAD for barge-in, and agent
//! configuration read per call from a self-hosted Dograh's Postgres.

mod ari;
mod assets;
mod callagent;
mod campaign;
mod config;
mod dograh;
mod load;
mod runtime;
mod sip;

// The workspace's library crates (crates/), under the module names the code uses (`crate::agent::...`).
use vaani_agent as agent;
use vaani_ai as ai;
use vaani_media as media;
use vaani_metrics as metrics;
use vaani_telemetry as telemetry;
#[cfg(test)]
use vaani_testkit as testkit;

use anyhow::{Context, Result};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

/// Logs to stderr, and over OTLP too when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (see `telemetry`).
fn init_logging() -> telemetry::Telemetry {
    use tracing_subscriber::{EnvFilter, Layer, fmt, layer::SubscriberExt, util::SubscriberInitExt};
    let level = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "info".into());
    // One filter per log layer (not a global one): the span layer must see the call spans whatever LOG_LEVEL is.
    let filter = || EnvFilter::try_new(&level).unwrap_or_else(|_| EnvFilter::new("info"));
    let (tel, otlp, failed) = match telemetry::start() {
        Ok((tel, otlp)) => (tel, otlp, None),
        Err(e) => (telemetry::Telemetry::off(), None, Some(format!("{e:#}"))),
    };
    let stderr = if std::env::var("LOG_FORMAT").is_ok_and(|f| f == "json") { fmt::layer().json().boxed() } else { fmt::layer().boxed() };
    tracing_subscriber::registry()
        .with(stderr.with_filter(filter()))
        .with(otlp.map(|l| l.with_filter(filter())))
        .with(tel.span_layer())
        .init();
    if let Some(e) = failed {
        tracing::warn!(event = "telemetry.disabled", error = %e, "otlp export disabled; could not configure it");
    } else if tel.enabled() {
        tracing::info!(event = "telemetry.enabled", "otlp export on");
    }
    tel
}

fn main() -> Result<()> {
    // `.env` first, before tokio's runtime and its worker threads exist: TOKIO_WORKER_THREADS and TOKIO_ALT_TIMER set
    // there then apply, and load_dotenv's set_var really runs on the only thread.
    config::load_dotenv();
    let alt_timer = runtime::alt_timer_from_env();
    runtime::build(alt_timer).context("starting the tokio runtime")?.block_on(run(alt_timer))
}

async fn run(alt_timer: bool) -> Result<()> {
    // reqwest and tokio-tungstenite both use rustls; pick the provider explicitly, before anything (the OTLP
    // exporter's HTTP client, built by `init_logging`) builds a TLS config.
    crate::ai::crypto_provider().install_default().map_err(|_| anyhow::anyhow!("rustls crypto provider already installed"))?;
    let telemetry = init_logging();
    if alt_timer && !runtime::alt_timer_available() {
        tracing::warn!(
            event = "runtime.alt_timer_unavailable",
            "TOKIO_ALT_TIMER=1 but this build lacks --cfg tokio_unstable: default timer"
        );
    }
    tracing::info!(
        event = "runtime.started",
        alt_timer = alt_timer && runtime::alt_timer_available(),
        workers = tokio::runtime::Handle::current().metrics().num_workers(),
        "tokio runtime started"
    );
    load::raise_open_files();

    let cfg = Arc::new(config::Config::load()?);
    if cfg.shard_receive && cfg.media_shards == 0 {
        tracing::warn!(
            event = "config.shard_receive_ignored",
            "SHARD_RECEIVE=1 needs MEDIA_SHARDS > 0: ignored, calls keep their media tasks"
        );
    }
    tracing::info!(
        event = "media.mode",
        media_shards = cfg.media_shards,
        shard_receive = cfg.shard_receive && cfg.media_shards > 0,
        rtp_measure = cfg.rtp_measure,
        ari_dtmf = cfg.ari_dtmf,
        sip_dtmf = cfg.sip_dtmf,
        narrowband = %cfg.narrowband,
        recording_sample_rate = cfg.recording_sample_rate,
        "call media"
    );
    if let Some(a) = &cfg.amd {
        tracing::info!(event = "amd.config", mode = ?a.mode, window_s = a.window.as_secs(), llm = a.llm.is_some(),
            llm_timeout_ms = a.llm.as_ref().map(|l| l.timeout.as_millis() as u64), "answering-machine detection on outbound calls");
    }
    let cancel = CancellationToken::new();

    let mut store = dograh::Store::open_with(&cfg.dograh_db_url, cfg.dograh_db_max_conns, cfg.dograh_db_wait).await?;
    match cfg.storage() {
        Some(storage) => store.use_storage(storage),
        None => tracing::warn!("MINIO_ENDPOINT not set: recordings and transcripts won't be uploaded and recorded clips can't be played"),
    }
    store.cache_workflows(cfg.workflow_cache);
    tracing::info!(workflow_id = cfg.dograh_workflow_id, workflow_cache_s = cfg.workflow_cache.as_secs(), "connected to dograh's database");

    metrics::init_series();
    tokio::spawn(metrics::serve(cfg.metrics_addr.clone()));

    // TELEPHONY=sip: outbound calls straight to the SIP peers and their INVITEs answered, no Asterisk; otherwise ARI,
    // as always.
    let (manager, sip_placer, placer): (_, _, Arc<dyn campaign::runner::CallPlacer>) = match cfg.telephony {
        config::Telephony::Ari => {
            let ari = ari::Ari::new(&cfg.ari_url, &cfg.ari_user, &cfg.ari_pass, &cfg.ari_app);
            let url = ari::events_url(&cfg.ari_url, &cfg.ari_app, &cfg.ari_user, &cfg.ari_pass).context("ari")?;
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (conn_tx, mut conn_rx) = watch::channel(false);
            tokio::spawn(ari::run_events(url, ev_tx, conn_tx, cancel.clone()));
            tokio::spawn(async move {
                while conn_rx.changed().await.is_ok() {
                    metrics::ARI_CONNECTED.store(*conn_rx.borrow(), std::sync::atomic::Ordering::Relaxed);
                }
            });
            let manager = ari::manager::Manager::new(ari, cfg.clone(), store.clone());
            (Some((manager.clone(), ev_rx)), None, Arc::new(manager) as _)
        }
        config::Telephony::Sip => {
            metrics::SIP_MODE.store(true, std::sync::atomic::Ordering::Relaxed);
            let placer = sip::start(cfg.clone(), store.clone()).await?;
            (None, Some(placer.clone()), Arc::new(placer) as _)
        }
    };

    // Over LOAD_SHED_CPU_PERCENT: no new calls, in or out (calls up are kept).
    let guard = load::Guard::new(cfg.load_shed_cpu_percent, cfg.load_resume_percent).map(Arc::new);
    let overloaded: Option<campaign::runner::Probe<bool>> =
        guard.clone().map(|g| Arc::new(move || g.overloaded()) as campaign::runner::Probe<bool>);
    if let Some(g) = guard {
        tokio::spawn({
            let cancel = cancel.clone();
            async move { g.run(cancel).await }
        });
    }
    if let (Some(f), Some((m, _))) = (overloaded.clone(), &manager) {
        m.set_overloaded(f);
    }
    // The SIP peers' calls are refused while overloaded, as ARI's inbound callers are.
    if let (Some(f), Some(p)) = (overloaded.clone(), &sip_placer) {
        p.set_overloaded(f);
    }
    // SIGHUP re-reads SIP_PEERS (`kill -HUP <pid>`); a bad file is logged and the old peers stay.
    if let Some(p) = sip_placer.clone() {
        let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).context("SIGHUP handler")?;
        tokio::spawn(async move {
            while hup.recv().await.is_some() {
                if let Err(e) = p.reload_peers() {
                    tracing::error!(event = "sip.peers_reload_failed", error = %format!("{e:#}"), "SIP_PEERS reload failed; the old peers stay");
                }
            }
        });
    }
    // One test call needs the store and the placer only (no Redis limiter), so it runs with campaigns off too.
    if !cfg.outbound_test_call.is_empty() {
        let tc = campaign::testcall::parse(&cfg.outbound_test_call)?;
        let (st, ring, placer) = (store.clone(), cfg.outbound_ring_timeout, placer.clone());
        tokio::spawn(async move {
            if let Err(e) = campaign::testcall::run(st, placer, tc, ring).await {
                tracing::error!(error = %format!("{e:#}"), "outbound test call failed");
            }
        });
    }
    let runner = if cfg.campaigns_enabled {
        let lim = campaign::limiter::Limiter::connect_with(&cfg.redis_url, cfg.outbound_max_calls, cfg.redis_pool_size).await?;
        let rcfg = campaign::runner::RunnerConfig {
            poll: cfg.campaign_poll,
            default_org_limit: cfg.outbound_default_org_concurrency,
            ring_timeout: cfg.outbound_ring_timeout,
            workers: cfg.campaign_dial_workers,
            overloaded,
            // SIP calls take no setup turn at Asterisk.
            setting_up: manager.as_ref().map(|(m, _)| {
                let m = m.clone();
                Arc::new(move || m.setting_up()) as campaign::runner::Probe<usize>
            }),
            max_setting_up: cfg.outbound_max_setup,
        };
        let runner = campaign::runner::Runner::new(store.clone(), lim, placer.clone(), rcfg, cancel.clone());
        tracing::info!(
            poll_s = cfg.campaign_poll.as_secs(),
            max_calls = cfg.outbound_max_calls,
            dial_workers = cfg.campaign_dial_workers,
            "outbound campaigns enabled"
        );
        Some(tokio::spawn(runner.run()))
    } else {
        None
    };
    let run = manager.map(|(m, ev_rx)| tokio::spawn(m.run(ev_rx, cancel.clone())));

    match cfg.telephony {
        config::Telephony::Ari => tracing::info!(ari = %cfg.ari_url, app = %cfg.ari_app, media_ip = %cfg.media_ip,
            ports = format!("{}..{}", cfg.media_port_base, cfg.media_port_base + cfg.media_port_count), "vaani ready"),
        config::Telephony::Sip => tracing::info!(telephony = "sip", sip_bind = %cfg.sip_bind, peers = %cfg.sip_peers_path,
            rtp_ports = format!("{}..{}", cfg.rtp_port_min, cfg.rtp_port_max), "vaani ready"),
    }
    shutdown_signal().await;
    tracing::info!("shutting down");
    cancel.cancel();
    if let Some(run) = run {
        run.await.context("manager")?;
    }
    if let Some(p) = sip_placer {
        p.shutdown().await;
    }
    if let Some(r) = runner {
        r.await.context("campaign runner")?;
    }
    // Flush the batched logs and spans: the last lines are the ones about the shutdown.
    tokio::task::spawn_blocking(move || telemetry.shutdown()).await.context("telemetry shutdown")?;
    Ok(())
}

async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}
