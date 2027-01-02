//! Process configuration from the environment (a `.env` in the working dir or
//! any parent is loaded first; real env vars win). Same variable names as the
//! Go server. Model/provider settings are NOT here: they come from Dograh.

use crate::agent::amd::{Amd, AmdLlm, AmdMode};
use crate::agent::talker::{GateMode, TalkerGate};
use crate::agent::vad::{Loudness, VadModel};
use anyhow::{Context, Result, bail};
use std::net::{IpAddr, SocketAddr};
use std::{env, time::Duration};

#[derive(Debug, Clone)]
pub struct Config {
    pub ari_url: String,
    pub ari_user: String,
    pub ari_pass: String,
    pub ari_app: String,
    pub media_ip: String,
    pub media_port_base: u16,
    pub media_port_count: u16,
    pub dograh_db_url: String,
    pub dograh_db_max_conns: usize,
    /// How long a caller waits for a free Postgres connection before failing (DOGRAH_DB_WAIT_MS, default 5000).
    pub dograh_db_wait: Duration,
    pub dograh_workflow_id: i32,
    pub barge_in_enabled: bool,
    pub barge_in_min_speech: Duration,
    pub barge_in_guard: Duration,
    pub post_cut_silence: Duration,
    pub ack_filter: bool,
    pub ack_end_margin: Duration,
    /// Earshot's speech probability threshold (0..1).
    pub vad_threshold: f32,
    /// Which model judges barge-in speech (VAD_MODEL: earshot2, the default, or earshot12).
    pub vad_model: VadModel,
    /// A hop the model calls speech must also be this loud (VAD_MIN_DBFS) and/or this far above the line's
    /// background (VAD_MIN_SNR_DB); unset = off.
    pub vad_loudness: Loudness,
    /// Ask the STT to finalize once the VAD has heard this much quiet after the caller
    /// spoke, instead of waiting for Sarvam's own end-of-speech (~0.6-0.7s). 0 = off.
    pub stt_flush_after: Duration,
    /// Send the STT only the caller's speech (Sarvam bills the audio sent).
    pub stt_speech_only: bool,
    pub stt_preroll: Duration,
    pub stt_hangover: Duration,
    /// A frame at least this loud also opens the gate (media::rms units). 0 = off.
    pub stt_gate_rms_floor: f64,
    pub metrics_addr: String,
    /// Dial Dograh's campaigns for organizations whose media engine is "vaani" (needs `redis_url`).
    pub campaigns_enabled: bool,
    /// **Dograh's** Redis: the organizations' rate and concurrency counters live there, so limits hold across both engines.
    pub redis_url: String,
    /// Campaign calls this Vaani may have up at once (its own key, not Dograh's fleet cap). 0 = org limits only.
    pub outbound_max_calls: u32,
    /// The concurrent-call limit of an organization with none set (Dograh's default).
    pub outbound_default_org_concurrency: i32,
    pub campaign_poll: Duration,
    /// Contacts of one campaign dialed at the same time (CAMPAIGN_DIAL_WORKERS, default 10; 1 = one at a time).
    pub campaign_dial_workers: usize,
    /// The dialer places no call while this many answered calls are still being set up (staged, not yet
    /// bridged): it never dials faster than Vaani and Asterisk can set calls up. 0 = no cap.
    pub outbound_max_setup: usize,
    /// How often Asterisk's channels are listed and those of this ARI app that Vaani lost track of are
    /// hung up (ORPHAN_SWEEP_SECONDS, default 30; 0 = off). Needs this Vaani to be the only one on its ARI app name.
    pub orphan_sweep: Duration,
    /// How long a workflow read from Dograh is reused by the next calls (WORKFLOW_CACHE_SECONDS, default 0 = read per
    /// call, as before). A publish in Dograh applies within this long; a campaign's start always reads it fresh.
    pub workflow_cache: Duration,
    /// How many ended calls finish their Dograh record at once (POST_CALL_WORKERS, default 32): the
    /// last extraction, the run's completion, the recording and transcript uploads, the cost. The rest wait
    /// (their recordings stay in memory), so a burst of hang-ups can't open hundreds of uploads and LLM calls at once.
    pub post_call_workers: usize,
    /// How long a shutdown (SIGTERM) waits for calls still cleaning up and records still being written before
    /// giving up (SHUTDOWN_WAIT_SECONDS, default 60). It returns as soon as they are done.
    pub shutdown_wait: Duration,
    /// Connections to Redis for the campaign dialer (REDIS_POOL_SIZE, default 4, 1 to 64): commands are spread
    /// over them, so one stalled reply doesn't hold up every dial worker.
    pub redis_pool_size: usize,
    /// How long an inbound caller may wait to be answered (ANSWER_WAIT_SECONDS, default 10, 0 = no limit): the time
    /// to load its workflow, open its STT and get a turn at Asterisk. Past it the caller is hung up as congestion
    /// (SIP 503, so the trunk can try another server) instead of being answered late -- by then they have often gone.
    pub answer_wait: Duration,
    /// Call setups (answer, externalMedia, bridge) running against Asterisk at once (SETUP_CONCURRENCY, default 16): a burst
    /// waits its turn in Vaani instead of piling onto Asterisk.
    pub setup_concurrency: usize,
    /// Workflow loads + STT handshakes for callers not yet answered, at once (PREPARE_CONCURRENCY, default 32): the rest of a
    /// burst waits, inside its answer deadline, instead of hitting Postgres and Sarvam all together.
    pub prepare_concurrency: usize,
    /// A staged call whose media channel doesn't enter Stasis within this long is hung up (SETUP_TIMEOUT_SECONDS, default 15).
    pub setup_timeout: Duration,
    /// While the machine's CPU (a 5-second average, Asterisk included) is at or over this percent, new
    /// calls are refused -- inbound ones hung up as congestion before they are answered, and campaigns
    /// don't dial -- so the calls already up don't get jitter. Calls in progress are never dropped.
    /// 0 = off. It must stay under for 10 seconds below `load_resume_percent` before calls are taken again.
    pub load_shed_cpu_percent: u32,
    pub load_resume_percent: u32,
    pub outbound_ring_timeout: Duration,
    /// "<number>,<org id>,<workflow id>": dial once at startup, outside any campaign.
    pub outbound_test_call: String,
    /// Dograh's MinIO (its own MINIO_* settings, which live in its environment, not its database);
    /// without an endpoint recordings and transcripts aren't uploaded.
    pub minio_endpoint: String,
    pub minio_access_key: String,
    pub minio_secret_key: String,
    pub minio_bucket: String,
    pub minio_secure: bool,
    /// Override Sarvam's WebSocket endpoints (mock servers in tests and load runs).
    pub stt_ws_url: String,
    pub tts_ws_url: String,
    pub max_call_duration: Duration,
    pub media_dead_timeout: Duration,
    /// After the agent's first reply, this long without one audible frame from the caller ends the call as dead air
    /// (`no_caller_audio`), with no "are you there?" turns. 0 = off.
    pub no_caller_audio: Duration,
    pub llm_retries: u32,
    pub llm_retry_max_wait: Duration,
    pub llm_max_failed_turns: u32,
    pub llm_fallback_text: String,
    /// How calls are placed (TELEPHONY): `ari` (Asterisk, the default) or `sip` (Vaani's outbound calls straight to the SIP peers).
    pub telephony: Telephony,
    /// The SIP listen address (SIP_BIND, default 0.0.0.0:5060).
    pub sip_bind: SocketAddr,
    /// The address put in Via/Contact and in the SDP (SIP_PUBLIC_IP; required with TELEPHONY=sip).
    pub sip_public_ip: Option<IpAddr>,
    /// The RTP port range (RTP_PORT_MIN/RTP_PORT_MAX, default 20000-40000).
    pub rtp_port_min: u16,
    pub rtp_port_max: u16,
    /// The peers file (SIP_PEERS, JSON; required with TELEPHONY=sip).
    pub sip_peers_path: String,
    /// INVITEs per second to one peer (SIP_PEER_INVITE_RATE, default 20); a peer's `invite_rate` overrides it.
    pub sip_peer_invite_rate: u32,
    /// MEDIA_SHARDS: 0 (default) = two media tasks per call; N = each call's audio stepped by one of N shards from one 20 ms
    /// clock (A4); "auto" = 4 × the tokio workers.
    pub media_shards: usize,
    /// SHARD_PROFILE=1: time the parts of every shard call step, for the slow-tick counters (a diagnostic; default 0).
    pub shard_profile: bool,
    /// SHARD_RECEIVE=1: with MEDIA_SHARDS, each shard reads its calls' sockets on its tick, so a call has no media task
    /// (shard receive). Ignored, with a warning at start, when MEDIA_SHARDS=0. Default 0.
    pub shard_receive: bool,
    /// RTP_MEASURE=1: measure how each SIP call's RTP arrives (jitter, loss, lateness; `sip::arrival`), with the kernel's
    /// receive times in shard receive, logged in `rtp.summary`. Default 0: no per-packet measuring.
    pub rtp_measure: bool,
    /// ARI_DTMF=1: Asterisk call bridges are `mixing,dtmf_events`, and the caller's key presses are logged (`dtmf.key`).
    /// Default 0: plain `mixing` bridges, as before.
    pub ari_dtmf: bool,
    /// SIP_DTMF=1: direct-SIP calls accept RFC 4733 telephone-event, and the caller's key presses are logged
    /// (`dtmf.key`). Default 0: the SDP answer and RTP handling as before.
    pub sip_dtmf: bool,
    /// NARROWBAND: which network legs carry 8 kHz instead of 16 kHz (empty, the default: none). The engine stays 16 kHz
    /// inside and resamples at the edge.
    pub narrowband: Narrowband,
    /// BARGE_IN_TALKER_GATE: `None` (off, the default) or the talker gate, which judges speech over the agent and its
    /// transcript against this caller's own level (`agent::talker`).
    pub talker_gate: Option<TalkerGate>,
    /// AMD (+ AMD_LLM, AMD_WINDOW_SECONDS, AMD_LLM_TIMEOUT_MS): answering-machine detection on outbound calls; `None` (off,
    /// the default). Its `act` and classifier prompt are each workflow's, from Dograh (`callagent`).
    pub amd: Option<Amd>,
    /// RECORD_CALLER_DIR: also save each call's caller-only audio there as `<call_id>-caller.wav` (for the lab; empty =
    /// off, the default).
    pub record_caller_dir: String,
    /// RECORDING_SAMPLE_RATE: 16000 (the default) or 8000, the call recording uploaded to MinIO. 8000 halves its size;
    /// the callers are 8 kHz phone audio. The recorder itself and the caller-only lab track stay 16 kHz.
    pub recording_sample_rate: u32,
}

/// RECORDING_SAMPLE_RATE: 16000 (unset) or 8000.
fn parse_recording_rate(v: &str) -> Result<u32> {
    match v.trim() {
        "" | "16000" => Ok(16000),
        "8000" => Ok(8000),
        other => bail!("config: RECORDING_SAMPLE_RATE must be 16000 or 8000, got {other:?}"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Telephony {
    Ari,
    Sip,
}

impl std::str::FromStr for Telephony {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ari" => Ok(Telephony::Ari),
            "sip" => Ok(Telephony::Sip),
            _ => bail!("config: TELEPHONY must be ari or sip, got {s:?}"),
        }
    }
}

fn get(key: &str, default: &str) -> String {
    env::var(key).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string())
}

fn get_num<T: std::str::FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(key).ok().filter(|v| !v.is_empty()) {
        None => Ok(default),
        Some(v) => v.trim().parse().with_context(|| format!("config: {key}={v:?} is not a valid number")),
    }
}

fn opt_num(key: &str) -> Result<Option<f32>> {
    env::var(key).ok().filter(|v| !v.is_empty()).map(|_| get_num(key, 0.0)).transpose()
}

fn ms(key: &str, default: u64) -> Result<Duration> {
    Ok(Duration::from_millis(get_num(key, default)?))
}

fn secs(key: &str, default: u64) -> Result<Duration> {
    Ok(Duration::from_secs(get_num(key, default)?))
}

/// Minimal `.env` loader: KEY=VALUE lines, `#` comments, optional quotes.
/// Never overrides a variable that is already set.
pub fn load_dotenv() {
    let Ok(mut dir) = env::current_dir() else { return };
    loop {
        if let Ok(data) = std::fs::read_to_string(dir.join(".env")) {
            for line in data.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=') {
                    let (k, v) = (k.trim(), v.trim().trim_matches(['"', '\'']));
                    if env::var_os(k).is_none() {
                        // SAFETY: called once at startup, before any other thread exists.
                        unsafe { env::set_var(k, v) };
                    }
                }
            }
            return;
        }
        if !dir.pop() {
            return;
        }
    }
}

impl Config {
    /// Dograh's MinIO, if configured.
    pub fn storage(&self) -> Option<crate::dograh::storage::Storage> {
        (!self.minio_endpoint.is_empty()).then(|| crate::dograh::storage::Storage {
            endpoint: self.minio_endpoint.clone(),
            access_key: self.minio_access_key.clone(),
            secret_key: self.minio_secret_key.clone(),
            bucket: self.minio_bucket.clone(),
            secure: self.minio_secure,
        })
    }

    pub fn load() -> Result<Self> {
        let c = Config {
            ari_url: get("ARI_URL", "http://localhost:8088/ari"),
            ari_user: get("ARI_USER", "vaani"),
            ari_pass: get("ARI_PASS", "vaani"),
            ari_app: get("ARI_APP", "vaani"),
            media_ip: get("MEDIA_IP", "127.0.0.1"),
            media_port_base: get_num("MEDIA_PORT_BASE", 20000)?,
            media_port_count: get_num("MEDIA_PORT_COUNT", 256)?,
            dograh_db_url: get("DOGRAH_DB_URL", ""),
            dograh_db_max_conns: get_num("DOGRAH_DB_MAX_CONNS", 40)?,
            dograh_db_wait: ms("DOGRAH_DB_WAIT_MS", 5000)?,
            dograh_workflow_id: get_num("DOGRAH_WORKFLOW_ID", 0)?,
            barge_in_enabled: get("BARGE_IN_ENABLED", "1") == "1",
            barge_in_min_speech: ms("BARGE_IN_MIN_SPEECH_MS", 200)?,
            barge_in_guard: ms("BARGE_IN_GUARD_MS", 300)?,
            post_cut_silence: ms("BARGE_IN_POST_CUT_SILENCE_MS", 1200)?,
            ack_filter: get("BARGE_IN_ACK_FILTER", "1") == "1",
            ack_end_margin: ms("ACK_END_MARGIN_MS", 300)?,
            metrics_addr: get("METRICS_ADDR", "0.0.0.0:9091"),
            campaigns_enabled: get("CAMPAIGNS_ENABLED", "0") == "1",
            redis_url: get("REDIS_URL", ""),
            outbound_max_calls: get_num("OUTBOUND_MAX_CALLS", 20)?,
            outbound_default_org_concurrency: get_num("OUTBOUND_DEFAULT_ORG_CONCURRENCY", 2)?,
            campaign_poll: secs("CAMPAIGN_POLL_SECONDS", 5)?,
            campaign_dial_workers: get_num("CAMPAIGN_DIAL_WORKERS", 10)?,
            outbound_max_setup: get_num("OUTBOUND_MAX_SETUP", 30)?,
            orphan_sweep: secs("ORPHAN_SWEEP_SECONDS", 30)?,
            workflow_cache: secs("WORKFLOW_CACHE_SECONDS", 0)?,
            post_call_workers: get_num("POST_CALL_WORKERS", 32)?,
            shutdown_wait: secs("SHUTDOWN_WAIT_SECONDS", 60)?,
            redis_pool_size: get_num("REDIS_POOL_SIZE", 4)?,
            setup_concurrency: get_num("SETUP_CONCURRENCY", 16)?,
            prepare_concurrency: get_num("PREPARE_CONCURRENCY", 32)?,
            setup_timeout: secs("SETUP_TIMEOUT_SECONDS", 15)?,
            answer_wait: secs("ANSWER_WAIT_SECONDS", 10)?,
            load_shed_cpu_percent: get_num("LOAD_SHED_CPU_PERCENT", 90)?,
            load_resume_percent: get_num("LOAD_SHED_RESUME_PERCENT", 80)?,
            outbound_ring_timeout: secs("OUTBOUND_RING_TIMEOUT_SECONDS", 30)?,
            outbound_test_call: get("OUTBOUND_TEST_CALL", ""),
            minio_endpoint: get("MINIO_ENDPOINT", ""),
            minio_access_key: get("MINIO_ACCESS_KEY", ""),
            minio_secret_key: get("MINIO_SECRET_KEY", ""),
            minio_bucket: get("MINIO_BUCKET", "voice-audio"),
            minio_secure: get("MINIO_SECURE", "false").eq_ignore_ascii_case("true"),
            stt_ws_url: get("SARVAM_STT_WS_URL", ""),
            tts_ws_url: get("SARVAM_TTS_WS_URL", ""),
            vad_threshold: get_num("VAD_THRESHOLD", 0.5)?,
            vad_model: get("VAD_MODEL", "earshot2").parse().map_err(anyhow::Error::msg)?,
            vad_loudness: Loudness { floor_db: opt_num("VAD_MIN_DBFS")?, snr_db: opt_num("VAD_MIN_SNR_DB")? },
            stt_flush_after: ms("STT_FLUSH_AFTER_MS", 400)?,
            stt_speech_only: get("STT_SPEECH_ONLY", "0") == "1",
            stt_preroll: ms("STT_PREROLL_MS", 1000)?,
            stt_hangover: ms("STT_HANGOVER_MS", 700)?,
            stt_gate_rms_floor: get_num("STT_GATE_RMS_FLOOR", 400.0)?,
            max_call_duration: secs("MAX_CALL_DURATION_SECONDS", 0)?,
            media_dead_timeout: secs("MEDIA_DEAD_TIMEOUT_SECONDS", 30)?,
            no_caller_audio: secs("NO_CALLER_AUDIO_SECONDS", 10)?,
            llm_retries: get_num("LLM_RETRIES", 2)?,
            llm_retry_max_wait: ms("LLM_RETRY_MAX_WAIT_MS", 2000)?,
            llm_max_failed_turns: get_num("LLM_MAX_FAILED_TURNS", 3)?,
            llm_fallback_text: get("LLM_FALLBACK_TEXT", ""),
            telephony: get("TELEPHONY", "ari").parse()?,
            sip_bind: get("SIP_BIND", "0.0.0.0:5060").parse().context("config: SIP_BIND must be ip:port")?,
            sip_public_ip: match get("SIP_PUBLIC_IP", "") {
                v if v.is_empty() => None,
                v => Some(v.parse().with_context(|| format!("config: SIP_PUBLIC_IP={v:?} is not an IP address"))?),
            },
            rtp_port_min: get_num("RTP_PORT_MIN", RTP_PORT_MIN)?,
            rtp_port_max: get_num("RTP_PORT_MAX", RTP_PORT_MAX)?,
            sip_peers_path: get("SIP_PEERS", ""),
            sip_peer_invite_rate: get_num("SIP_PEER_INVITE_RATE", 20)?,
            media_shards: parse_media_shards(&get("MEDIA_SHARDS", "0"), worker_threads(), cpus())?,
            shard_profile: get("SHARD_PROFILE", "0") == "1",
            shard_receive: parse_shard_receive(&get("SHARD_RECEIVE", SHARD_RECEIVE_DEFAULT)),
            rtp_measure: parse_rtp_measure(&get("RTP_MEASURE", RTP_MEASURE_DEFAULT)),
            ari_dtmf: parse_on(&get("ARI_DTMF", ARI_DTMF_DEFAULT)),
            sip_dtmf: parse_on(&get("SIP_DTMF", SIP_DTMF_DEFAULT)),
            record_caller_dir: get("RECORD_CALLER_DIR", ""),
            narrowband: parse_narrowband(&get("NARROWBAND", ""))?,
            recording_sample_rate: parse_recording_rate(&get("RECORDING_SAMPLE_RATE", ""))?,
            talker_gate: parse_talker_gate(
                &get("BARGE_IN_TALKER_GATE", "off"),
                get_num("BARGE_IN_TALKER_DB", 12.0)?,
                get_num("BARGE_IN_TALKER_FLOOR_DBFS", -38.0)?,
                get_num("BARGE_IN_TALKER_CEILING_DBFS", -22.0)?,
            )?,
            amd: parse_amd(
                &get("AMD", "off"),
                &get("AMD_LLM", "off"),
                get_num("AMD_WINDOW_SECONDS", 12)?,
                get_num("AMD_LLM_TIMEOUT_MS", 2000)?,
            )?,
        };
        c.validate()?;
        c.check_ports(ephemeral_ports())?;
        Ok(c)
    }

    /// Our media ports must be outside Linux's ephemeral range (`ip_local_port_range`), which outgoing connections and
    /// DNS lookups take ports from: an audio port taken there fails its call's bind. `None` (not Linux): no check.
    fn check_ports(&self, ephemeral: Option<(u16, u16)>) -> Result<()> {
        let Some((lo, hi)) = ephemeral else { return Ok(()) };
        let (names, first, last) = match self.telephony {
            Telephony::Ari => {
                ("MEDIA_PORT_BASE/MEDIA_PORT_COUNT", self.media_port_base, self.media_port_base + (self.media_port_count - 1))
            }
            Telephony::Sip => ("RTP_PORT_MIN/RTP_PORT_MAX", self.rtp_port_min, self.rtp_port_max),
        };
        if first <= hi && last >= lo {
            bail!(
                "config: {names} ({first}-{last}) overlaps Linux's ephemeral ports ({lo}-{hi}, net.ipv4.ip_local_port_range), which \
                 outgoing connections use: keep the media ports below {lo}, or move Linux's range above them"
            );
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        if self.media_port_count == 0 {
            bail!("config: MEDIA_PORT_COUNT must be positive");
        }
        if self.media_port_base < 1024 {
            bail!("config: MEDIA_PORT_BASE must be >= 1024, got {}", self.media_port_base);
        }
        if u32::from(self.media_port_base) + u32::from(self.media_port_count) > 65535 {
            bail!("config: MEDIA_PORT_BASE + MEDIA_PORT_COUNT must be <= 65535");
        }
        // A hangover shorter than the flush wait would close the gate before the flush's reply.
        if self.stt_speech_only && !self.stt_flush_after.is_zero() && self.stt_hangover <= self.stt_flush_after {
            bail!(
                "config: STT_HANGOVER_MS ({}) must exceed STT_FLUSH_AFTER_MS ({}), or the gate closes before the flush's reply",
                self.stt_hangover.as_millis(),
                self.stt_flush_after.as_millis()
            );
        }
        if self.campaigns_enabled && self.redis_url.is_empty() {
            bail!("config: CAMPAIGNS_ENABLED=1 needs REDIS_URL (Dograh's Redis)");
        }
        if !(5..=300).contains(&self.outbound_ring_timeout.as_secs()) {
            bail!("config: OUTBOUND_RING_TIMEOUT_SECONDS must be 5-300, got {}", self.outbound_ring_timeout.as_secs());
        }
        if self.outbound_default_org_concurrency < 1 || self.campaign_poll.is_zero() {
            bail!("config: OUTBOUND_DEFAULT_ORG_CONCURRENCY and CAMPAIGN_POLL_SECONDS must be at least 1");
        }
        if self.post_call_workers < 1 || self.shutdown_wait.is_zero() || !(1..=64).contains(&self.redis_pool_size) {
            bail!(
                "config: POST_CALL_WORKERS and SHUTDOWN_WAIT_SECONDS must be at least 1, REDIS_POOL_SIZE 1 to 64, got {}, {}, {}",
                self.post_call_workers,
                self.shutdown_wait.as_secs(),
                self.redis_pool_size
            );
        }
        if self.campaign_dial_workers < 1 {
            bail!("config: CAMPAIGN_DIAL_WORKERS must be at least 1, got {}", self.campaign_dial_workers);
        }
        if self.load_shed_cpu_percent > 100
            || (self.load_shed_cpu_percent > 0 && !(1..self.load_shed_cpu_percent).contains(&self.load_resume_percent))
        {
            bail!(
                "config: LOAD_SHED_CPU_PERCENT must be 0 (off) to 100, and LOAD_SHED_RESUME_PERCENT from 1 to below it, got {} and {}",
                self.load_shed_cpu_percent,
                self.load_resume_percent
            );
        }
        if !self.outbound_test_call.is_empty() {
            crate::campaign::testcall::parse(&self.outbound_test_call)?;
        }
        if self.dograh_db_url.is_empty() {
            bail!("config: DOGRAH_DB_URL is required (agent config is read from Dograh's Postgres)");
        }
        if self.setup_concurrency == 0 || self.prepare_concurrency == 0 || self.setup_timeout.is_zero() {
            bail!("config: SETUP_CONCURRENCY, PREPARE_CONCURRENCY and SETUP_TIMEOUT_SECONDS must be at least 1");
        }
        if self.dograh_db_wait.is_zero() {
            bail!("config: DOGRAH_DB_WAIT_MS must be at least 1");
        }
        if self.dograh_db_max_conns == 0 {
            bail!("config: DOGRAH_DB_MAX_CONNS must be at least 1");
        }
        if self.telephony == Telephony::Sip {
            if self.sip_public_ip.is_none() {
                bail!("config: TELEPHONY=sip needs SIP_PUBLIC_IP (the address the peers send SIP and RTP to)");
            }
            if self.sip_peers_path.is_empty() {
                bail!("config: TELEPHONY=sip needs SIP_PEERS (the peers file)");
            }
            if self.rtp_port_min < 1024 || self.rtp_port_min >= self.rtp_port_max {
                bail!("config: RTP_PORT_MIN must be >= 1024 and below RTP_PORT_MAX, got {}-{}", self.rtp_port_min, self.rtp_port_max);
            }
            if self.sip_peer_invite_rate < 1 {
                bail!("config: SIP_PEER_INVITE_RATE must be at least 1");
            }
        }
        Ok(())
    }
}

/// The default RTP range: below Linux's default ephemeral range (32768-60999), about 6,380 calls.
const RTP_PORT_MIN: u16 = 20000;
const RTP_PORT_MAX: u16 = 32766;

/// Linux's ephemeral port range, from `/proc/sys/net/ipv4/ip_local_port_range`.
fn ephemeral_ports() -> Option<(u16, u16)> {
    parse_port_range(&std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").ok()?)
}

fn parse_port_range(s: &str) -> Option<(u16, u16)> {
    let mut it = s.split_whitespace().map(str::parse);
    Some((it.next()?.ok()?, it.next()?.ok()?))
}

const SHARD_RECEIVE_DEFAULT: &str = "0";
const RTP_MEASURE_DEFAULT: &str = "0";
const ARI_DTMF_DEFAULT: &str = "0";
const SIP_DTMF_DEFAULT: &str = "0";

/// An on/off setting: "1" is on, anything else off.
fn parse_on(v: &str) -> bool {
    v.trim() == "1"
}

/// RTP_MEASURE: "1" is on, anything else off.
fn parse_rtp_measure(v: &str) -> bool {
    v.trim() == "1"
}

/// SHARD_RECEIVE: "1" is on, anything else off.
fn parse_shard_receive(v: &str) -> bool {
    v.trim() == "1"
}

/// MEDIA_SHARDS: "0", a number of shards, or "auto" (4 × the tokio workers: `workers`, else the CPUs).
fn parse_media_shards(v: &str, workers: Option<usize>, cpus: usize) -> Result<usize> {
    match v.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(4 * workers.unwrap_or(cpus).max(1)),
        n => n.parse().map_err(|_| anyhow::anyhow!("config: MEDIA_SHARDS must be 0, a number or auto, got {v:?}")),
    }
}

/// NARROWBAND's legs (`docs/superpowers/specs/2026-12-29-narrowband-design.md`): `asterisk`, AudioSocket `slin` (8 kHz)
/// instead of `slin16`; `tts`, Sarvam TTS at 8 kHz μ-law instead of 16 kHz linear16.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Narrowband {
    pub asterisk: bool,
    pub tts: bool,
}

impl std::fmt::Display for Narrowband {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let legs: Vec<&str> = [(self.asterisk, "asterisk"), (self.tts, "tts")].into_iter().filter(|l| l.0).map(|l| l.1).collect();
        f.write_str(&legs.join(","))
    }
}

/// NARROWBAND: empty or a comma list of `asterisk`, `tts`. `stt` (and `all`, which would include it) is Stage 2, not built.
fn parse_narrowband(v: &str) -> Result<Narrowband> {
    let mut n = Narrowband::default();
    for leg in v.split(',').map(|l| l.trim().to_ascii_lowercase()).filter(|l| !l.is_empty()) {
        match leg.as_str() {
            "asterisk" => n.asterisk = true,
            "tts" => n.tts = true,
            "stt" | "all" => bail!("config: NARROWBAND={v:?}: the stt leg is Stage 2 and not built yet; use asterisk and/or tts"),
            _ => bail!("config: NARROWBAND must list asterisk and/or tts, got {v:?}"),
        }
    }
    Ok(n)
}

/// BARGE_IN_TALKER_GATE ("off", "shadow" or "on") with its offset and clamp (dB, dBFS).
fn parse_talker_gate(mode: &str, offset_db: f32, floor_db: f32, ceiling_db: f32) -> Result<Option<TalkerGate>> {
    let mode = match mode.trim().to_ascii_lowercase().as_str() {
        "" | "off" => return Ok(None),
        "shadow" => GateMode::Shadow,
        "on" => GateMode::On,
        _ => bail!("config: BARGE_IN_TALKER_GATE must be off, shadow or on, got {mode:?}"),
    };
    if floor_db > ceiling_db {
        bail!("config: BARGE_IN_TALKER_FLOOR_DBFS ({floor_db}) must not be above BARGE_IN_TALKER_CEILING_DBFS ({ceiling_db})");
    }
    Ok(Some(TalkerGate { mode, offset_db, floor_db, ceiling_db }))
}

/// AMD ("off", "shadow" or "on"), AMD_LLM ("off" or "on": the classifier), AMD_WINDOW_SECONDS (4-30) and
/// AMD_LLM_TIMEOUT_MS (500-5000).
fn parse_amd(mode: &str, llm: &str, window_secs: u64, timeout_ms: u64) -> Result<Option<Amd>> {
    let mode = match mode.trim().to_ascii_lowercase().as_str() {
        "" | "off" => return Ok(None),
        "shadow" => AmdMode::Shadow,
        "on" => AmdMode::On,
        _ => bail!("config: AMD must be off, shadow or on, got {mode:?}"),
    };
    let llm = match llm.trim().to_ascii_lowercase().as_str() {
        "" | "off" => false,
        "on" => true,
        _ => bail!("config: AMD_LLM must be off or on, got {llm:?}"),
    };
    if !(4..=30).contains(&window_secs) {
        bail!("config: AMD_WINDOW_SECONDS must be 4 to 30, got {window_secs}");
    }
    if !(500..=5000).contains(&timeout_ms) {
        bail!("config: AMD_LLM_TIMEOUT_MS must be 500 to 5000, got {timeout_ms}");
    }
    let llm = llm.then_some(AmdLlm { timeout: Duration::from_millis(timeout_ms), prompt: None });
    Ok(Some(Amd { mode, window: Duration::from_secs(window_secs), act: false, llm }))
}

/// TOKIO_WORKER_THREADS as tokio reads it (unset or not a number: tokio's default).
fn worker_threads() -> Option<usize> {
    env::var("TOKIO_WORKER_THREADS").ok().and_then(|v| v.trim().parse().ok())
}

fn cpus() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

#[cfg(test)]
impl Config {
    /// A config for tests: loopback media on a small port range, no caps.
    pub fn for_test(db_url: &str) -> Self {
        Config {
            ari_url: "http://127.0.0.1:1/ari".into(),
            ari_user: "u".into(),
            ari_pass: "p".into(),
            ari_app: "vaani".into(),
            media_ip: "127.0.0.1".into(),
            // Tests run in parallel and bind real sockets: each config gets its own range.
            media_port_base: 30000 + (rand::random::<u16>() % 2000) * 16,
            media_port_count: 8,
            dograh_db_url: db_url.into(),
            dograh_db_max_conns: 4,
            dograh_db_wait: Duration::from_secs(5),
            dograh_workflow_id: 42,
            barge_in_enabled: true,
            barge_in_min_speech: Duration::from_millis(200),
            barge_in_guard: Duration::from_millis(300),
            post_cut_silence: Duration::from_millis(1200),
            ack_filter: true,
            ack_end_margin: Duration::from_millis(300),
            metrics_addr: String::new(),
            campaigns_enabled: false,
            redis_url: String::new(),
            outbound_max_calls: 20,
            outbound_default_org_concurrency: 2,
            campaign_poll: Duration::from_secs(5),
            campaign_dial_workers: 1,
            outbound_max_setup: 0,
            orphan_sweep: Duration::ZERO,
            workflow_cache: Duration::ZERO,
            post_call_workers: 32,
            shutdown_wait: Duration::from_secs(10),
            redis_pool_size: 4,
            setup_concurrency: 16,
            prepare_concurrency: 32,
            setup_timeout: Duration::from_secs(15),
            answer_wait: Duration::from_secs(10),
            load_shed_cpu_percent: 0,
            load_resume_percent: 80,
            outbound_ring_timeout: Duration::from_secs(30),
            outbound_test_call: String::new(),
            minio_endpoint: String::new(),
            minio_access_key: String::new(),
            minio_secret_key: String::new(),
            minio_bucket: "voice-audio".into(),
            minio_secure: false,
            stt_ws_url: String::new(),
            tts_ws_url: String::new(),
            vad_threshold: 0.5,
            vad_model: VadModel::Earshot2,
            vad_loudness: Loudness::default(),
            stt_flush_after: Duration::ZERO,
            stt_speech_only: false,
            stt_preroll: Duration::from_millis(1000),
            stt_hangover: Duration::from_millis(700),
            stt_gate_rms_floor: 400.0,
            max_call_duration: Duration::ZERO,
            media_dead_timeout: Duration::from_secs(5),
            no_caller_audio: Duration::ZERO,
            llm_retries: 0,
            llm_retry_max_wait: Duration::from_millis(50),
            llm_max_failed_turns: 3,
            llm_fallback_text: String::new(),
            telephony: Telephony::Ari,
            sip_bind: "127.0.0.1:0".parse().unwrap(),
            sip_public_ip: None,
            rtp_port_min: RTP_PORT_MIN,
            rtp_port_max: RTP_PORT_MAX,
            sip_peers_path: String::new(),
            sip_peer_invite_rate: 20,
            media_shards: 0,
            shard_profile: false,
            shard_receive: false,
            rtp_measure: false,
            ari_dtmf: false,
            sip_dtmf: false,
            narrowband: Narrowband::default(),
            talker_gate: None,
            amd: None,
            record_caller_dir: String::new(),
            recording_sample_rate: 16000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Config {
        Config::for_test("postgres://x")
    }

    #[test]
    fn dtmf_settings_parse_and_default_off() {
        assert!(!parse_on(ARI_DTMF_DEFAULT) && !parse_on(SIP_DTMF_DEFAULT), "unset: off");
        assert!(parse_on("1") && parse_on(" 1 "));
        assert!(!parse_on("0") && !parse_on("yes"));
    }

    #[test]
    fn recording_sample_rate_takes_16000_or_8000() {
        assert_eq!(parse_recording_rate("").unwrap(), 16000, "unset: today's 16 kHz");
        assert_eq!(parse_recording_rate("16000").unwrap(), 16000);
        assert_eq!(parse_recording_rate(" 8000 ").unwrap(), 8000);
        assert!(parse_recording_rate("44100").is_err());
        assert!(parse_recording_rate("abc").is_err());
    }

    #[test]
    fn rtp_measure_parses_and_defaults_off() {
        assert!(!parse_rtp_measure(RTP_MEASURE_DEFAULT), "unset: off");
        assert!(parse_rtp_measure("1"));
        assert!(!parse_rtp_measure("0"));
    }

    #[test]
    fn shard_receive_parses_and_defaults_off() {
        assert!(!parse_shard_receive(SHARD_RECEIVE_DEFAULT), "unset: off");
        assert!(parse_shard_receive("1"));
        assert!(!parse_shard_receive("0"));
        assert!(parse_shard_receive(" 1 "));
    }

    #[test]
    fn amd_parses_its_four_settings() {
        assert_eq!(parse_amd("off", "on", 12, 2000).unwrap(), None);
        assert_eq!(parse_amd("", "", 12, 2000).unwrap(), None);
        let a = parse_amd(" Shadow ", "off", 12, 2000).unwrap().unwrap();
        assert_eq!((a.mode, a.window, a.act, a.llm), (AmdMode::Shadow, Duration::from_secs(12), false, None));
        let a = parse_amd("on", "ON", 20, 1500).unwrap().unwrap();
        assert_eq!((a.mode, a.llm.map(|l| l.timeout)), (AmdMode::On, Some(Duration::from_millis(1500))));
        for (m, l, w, t) in [
            ("x", "off", 12, 2000),
            ("on", "yes", 12, 2000),
            ("on", "off", 3, 2000),
            ("on", "off", 31, 2000),
            ("on", "on", 12, 499),
            ("on", "on", 12, 5001),
        ] {
            assert!(parse_amd(m, l, w, t).is_err(), "{m} {l} {w} {t}");
        }
    }

    #[test]
    fn talker_gate_parses_off_shadow_on() {
        use crate::agent::talker::{GateMode, TalkerGate};
        assert_eq!(parse_talker_gate("", 12.0, -38.0, -22.0).unwrap(), None);
        assert_eq!(parse_talker_gate("off", 12.0, -38.0, -22.0).unwrap(), None);
        let shadow = TalkerGate { mode: GateMode::Shadow, offset_db: 12.0, floor_db: -38.0, ceiling_db: -22.0 };
        assert_eq!(parse_talker_gate("shadow", 12.0, -38.0, -22.0).unwrap(), Some(shadow));
        assert_eq!(parse_talker_gate(" ON ", 9.0, -40.0, -20.0).unwrap().map(|g| (g.mode, g.offset_db)), Some((GateMode::On, 9.0)));
        assert!(parse_talker_gate("x", 12.0, -38.0, -22.0).is_err());
        assert!(parse_talker_gate("on", 12.0, -20.0, -30.0).is_err(), "a floor above the ceiling");
    }

    #[test]
    fn media_shards_parses_0_auto_and_numbers() {
        assert_eq!(parse_media_shards("0", Some(4), 8).unwrap(), 0);
        assert_eq!(parse_media_shards("8", Some(4), 8).unwrap(), 8);
        assert_eq!(parse_media_shards("auto", Some(4), 8).unwrap(), 16, "4 × TOKIO_WORKER_THREADS");
        assert_eq!(parse_media_shards("auto", None, 8).unwrap(), 32, "4 × the CPUs when TOKIO_WORKER_THREADS is unset");
        assert_eq!(parse_media_shards(" AUTO ", Some(2), 8).unwrap(), 8);
        for bad in ["x", "-1", "1.5"] {
            assert!(parse_media_shards(bad, Some(4), 8).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_cpu_guard_and_the_dial_workers_are_validated() {
        let mut c = valid();
        assert!(c.validate().is_ok());
        c.load_shed_cpu_percent = 90;
        c.load_resume_percent = 80;
        assert!(c.validate().is_ok());
        for (limit, resume) in [(101, 80), (90, 90), (90, 0), (90, 95)] {
            (c.load_shed_cpu_percent, c.load_resume_percent) = (limit, resume);
            assert!(c.validate().is_err(), "{limit}/{resume}");
        }
        c.load_shed_cpu_percent = 0; // off: the resume level doesn't matter
        c.load_resume_percent = 0;
        assert!(c.validate().is_ok());
        c.campaign_dial_workers = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn the_post_call_pool_shutdown_wait_and_redis_pool_are_validated() {
        let mut c = valid();
        assert!(c.validate().is_ok());
        for (workers, wait, pool) in [(0, 60, 4), (32, 0, 4), (32, 60, 0), (32, 60, 65)] {
            (c.post_call_workers, c.shutdown_wait, c.redis_pool_size) = (workers, Duration::from_secs(wait), pool);
            assert!(c.validate().is_err(), "{workers}/{wait}/{pool}");
        }
        (c.post_call_workers, c.shutdown_wait, c.redis_pool_size) = (8, Duration::from_secs(120), 64);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn linuxs_port_range_is_read_from_proc() {
        assert_eq!(parse_port_range("32768\t60999\n"), Some((32768, 60999)));
        assert_eq!(parse_port_range("1024 65535"), Some((1024, 65535)));
        assert_eq!(parse_port_range("junk"), None);
    }

    #[test]
    fn media_ports_must_be_below_linuxs_ephemeral_range() {
        let linux = Some((32768, 60999));
        let mut c = valid();
        (c.media_port_base, c.media_port_count) = (20000, 256);
        assert!(c.check_ports(linux).is_ok());
        (c.media_port_base, c.media_port_count) = (32700, 100);
        let err = c.check_ports(linux).unwrap_err().to_string();
        assert!(err.contains("MEDIA_PORT_BASE") && err.contains("32768-60999"), "{err}");
        assert!(c.check_ports(Some((40000, 60999))).is_ok(), "Linux's range moved up");
        assert!(c.check_ports(None).is_ok(), "no /proc: no check");

        c.telephony = Telephony::Sip;
        (c.rtp_port_min, c.rtp_port_max) = (RTP_PORT_MIN, RTP_PORT_MAX);
        assert!(c.check_ports(linux).is_ok(), "the defaults fit, whatever the ARI range says");
        c.rtp_port_max = 40000;
        let err = c.check_ports(linux).unwrap_err().to_string();
        assert!(err.contains("RTP_PORT_MAX") && err.contains("32768-60999"), "{err}");
        c.rtp_port_max = 32768;
        assert!(c.check_ports(linux).is_err(), "32768 itself is Linux's");
    }

    #[test]
    fn sip_needs_a_public_ip_and_peers() {
        let mut c = valid();
        assert_eq!(c.telephony, Telephony::Ari);
        assert_eq!("sip".parse::<Telephony>().unwrap(), Telephony::Sip);
        assert_eq!("ari".parse::<Telephony>().unwrap(), Telephony::Ari);
        assert!("pjsip".parse::<Telephony>().is_err());
        c.telephony = Telephony::Sip;
        c.sip_peers_path = "/etc/vaani/peers.json".into();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("SIP_PUBLIC_IP"), "{err}");
        c.sip_public_ip = Some("192.168.26.88".parse().unwrap());
        assert!(c.validate().is_ok());
        c.sip_peers_path.clear();
        assert!(c.validate().unwrap_err().to_string().contains("SIP_PEERS"));
        c.sip_peers_path = "p.json".into();
        (c.rtp_port_min, c.rtp_port_max) = (40000, 20000);
        assert!(c.validate().is_err());
        (c.rtp_port_min, c.rtp_port_max) = (20000, 40000);
        c.sip_peer_invite_rate = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn narrowband_parses_the_stage_1_legs() {
        assert_eq!(parse_narrowband("").unwrap(), Narrowband::default());
        assert_eq!(parse_narrowband("asterisk").unwrap(), Narrowband { asterisk: true, tts: false });
        assert_eq!(parse_narrowband(" tts , ASTERISK ").unwrap(), Narrowband { asterisk: true, tts: true });
        assert_eq!(Narrowband { asterisk: true, tts: true }.to_string(), "asterisk,tts");
        assert_eq!(Narrowband { asterisk: false, tts: true }.to_string(), "tts");
        assert_eq!(Narrowband::default().to_string(), "");
        for refused in ["stt", "all", "asterisk,stt"] {
            assert!(parse_narrowband(refused).unwrap_err().to_string().contains("Stage 2"), "{refused}");
        }
        assert!(parse_narrowband("asterix").is_err());
    }
}
