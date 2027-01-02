//! End-to-end tests of the agent task against mock Sarvam STT/TTS WebSocket
//! servers and a mock OpenAI-compatible LLM: no network, real protocol.

use super::{
    handler::{AgentConfig, AgentIo, PANIC_CALL, run, run_guarded},
    vad::VoteDetector,
    workflow::{Node, Workflow},
};
use crate::{
    ai::{
        llm::LlmClient,
        stt::{SttClient, SttConfig},
        tts::TtsConfig,
    },
    media::{
        FRAME_SIZE, Frame, SILENCE,
        call::{Input, MediaIo, MediaStats, Output},
    },
    testkit::*,
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct Rig {
    inbound: mpsc::Sender<Frame>,
    outbound: mpsc::Receiver<Frame>,
    stt_tx: mpsc::UnboundedSender<String>,
    stt_audio: Arc<AtomicUsize>,
    stt_flushes: Arc<AtomicUsize>,
    tts: Arc<TtsLog>,
    llm_reqs: Arc<Mutex<Vec<serde_json::Value>>>,
    cancel: CancellationToken,
    hangups: Arc<AtomicUsize>,
    done: tokio::task::JoinHandle<(super::calllog::Summary, super::extract::Finisher)>,
}

async fn rig(tts_frames: usize, allow_interrupt: bool, llm_text: &'static str) -> Rig {
    rig_mode(tts_frames, allow_interrupt, llm_text, false).await
}

/// How a rig's call runs: its own task, through a media shard (`Shards::new(1)`), or through a shard that reads and writes
/// a real AudioSocket connection (shard receive; the rig's `inbound`/`outbound` are bridged to the far end).
#[derive(Clone, Copy, PartialEq)]
enum RigMedia {
    Run,
    Shards,
    Receive,
    /// `Receive` with `NARROWBAND=asterisk,tts`: the far end speaks 8 kHz AudioSocket, and the TTS sends 8 kHz μ-law.
    ReceiveNarrow,
}

/// `rig`, with the agent run through a media shard (`Shards::new(1)`) when `via_shards`.
async fn rig_mode(tts_frames: usize, allow_interrupt: bool, llm_text: &'static str, via_shards: bool) -> Rig {
    rig_media(tts_frames, allow_interrupt, llm_text, if via_shards { RigMedia::Shards } else { RigMedia::Run }).await
}

async fn rig_media(tts_frames: usize, allow_interrupt: bool, llm_text: &'static str, via: RigMedia) -> Rig {
    let wf = Workflow {
        start: 0,
        nodes: vec![Node { name: "start".into(), prompt: "You are an agent.".into(), allow_interrupt, ..Default::default() }],
    };
    rig_full(wf, tts_frames, move |_| sse(llm_text), |_| {}, via).await
}

async fn rig_wf(wf: Workflow, tts_frames: usize, llm_reply: impl Fn(&serde_json::Value) -> String + Send + Sync + 'static) -> Rig {
    rig_tuned(wf, tts_frames, llm_reply, |_| {}).await
}

async fn rig_tuned(
    wf: Workflow,
    tts_frames: usize,
    llm_reply: impl Fn(&serde_json::Value) -> String + Send + Sync + 'static,
    tune: impl FnOnce(&mut AgentConfig),
) -> Rig {
    rig_full(wf, tts_frames, llm_reply, tune, RigMedia::Run).await
}

async fn rig_full(
    wf: Workflow,
    tts_frames: usize,
    llm_reply: impl Fn(&serde_json::Value) -> String + Send + Sync + 'static,
    tune: impl FnOnce(&mut AgentConfig),
    via: RigMedia,
) -> Rig {
    let (tts_url, tts) = mock_tts(tts_frames).await;
    let (stt_url, stt_tx, stt_audio, stt_flushes) = mock_stt().await;
    let (llm_url, llm_reqs) = mock_llm(llm_reply).await;
    let cancel = CancellationToken::new();

    let (stt, stt_events) = SttClient::connect(
        "t",
        SttConfig { ws_url: stt_url, api_key: "k".into(), model: "m".into(), language: "hi-IN".into(), flush_signal: false },
        cancel.clone(),
    )
    .await
    .unwrap();

    let (in_tx, in_rx) = mpsc::channel(crate::media::call::INBOUND_QUEUE);
    let (out_tx, out_rx) = mpsc::channel(5);
    let narrow = via == RigMedia::ReceiveNarrow;
    let media = if via == RigMedia::Receive || narrow {
        receive_media(in_rx, out_tx, narrow).await
    } else {
        MediaIo::new(Input::Queue(in_rx), Output::Queue(out_tx), CancellationToken::new(), Arc::new(MediaStats::default()), Duration::ZERO)
    };
    let hangups = Arc::new(AtomicUsize::new(0));
    let h = hangups.clone();

    let mut cfg = AgentConfig {
        call_id: "t".into(),
        workflow: Arc::new(wf),
        llm: LlmClient::new(&llm_url, "k", "m"),
        tts: TtsConfig {
            ws_url: tts_url,
            api_key: "k".into(),
            model: "bulbul:v3".into(),
            voice: "v".into(),
            language: "hi-IN".into(),
            narrowband: narrow,
        },
        // Fake hop verdict: loud samples are speech; tone (1000) is below.
        vad: Box::new(VoteDetector::new(Box::new(|h| h.iter().all(|s| s.abs() > 5000)))),
        barge_in_enabled: true,
        barge_in_min_speech: Duration::ZERO,
        barge_in_guard: Duration::ZERO,
        talker_gate: None,
        amd: None,
        record_caller: false,
        post_cut_silence: Duration::from_millis(100),
        stt_flush_after: Duration::ZERO,
        stt_gate: None,
        ack_filter: true,
        ack_end_margin: Duration::from_millis(300),
        idle_timeout: Duration::ZERO,
        no_caller_audio: Duration::ZERO,
        max_duration: Duration::ZERO,
        llm_max_failed_turns: 3,
        llm_fallback_text: String::new(),
        hangup: Arc::new(move || {
            h.fetch_add(1, SeqCst);
        }),
        transfer: None,
        hold_audio: tone_pcm(HOLD_TONE, 10),
        beep_audio: tone_pcm(BEEP_TONE, 3),
    };
    tune(&mut cfg);
    let io = AgentIo { media, stt, stt_events };
    let done = if via != RigMedia::Run {
        let c = cancel.clone();
        tokio::spawn(async move { super::shards::Shards::new(1).run(cfg, io, c).await })
    } else {
        tokio::spawn(run_guarded(cfg, io, cancel.clone()))
    };
    Rig { inbound: in_tx, outbound: out_rx, stt_tx, stt_audio, stt_flushes, tts, llm_reqs, cancel, hangups, done }
}

/// The TTS mock's tone: exactly `TONE`, or within μ-law and resampling error of it on a narrowband rig. Read mid-frame: on a
/// narrowband rig the resampling filters delay the audio by a few dozen samples, so a frame's first sample can still be the
/// silence before the tone.
fn is_tone(f: &Frame) -> bool {
    (i16::from_le_bytes([f[320], f[321]]) - TONE).abs() < 100
}

/// Drains outbound until `n` tone frames were seen (or `max` elapsed).
async fn collect_tone(r: &mut Rig, n: usize, max: Duration) -> usize {
    let mut seen = 0;
    let _ = tokio::time::timeout(max, async {
        while let Some(f) = r.outbound.recv().await {
            if is_tone(&f) {
                seen += 1;
                if seen >= n {
                    break;
                }
            }
        }
    })
    .await;
    seen
}

/// Drains outbound until no tone frame has come for `quiet` (the reply is paused, or over); `false` if it never went quiet in `max`.
async fn wait_for_pause(r: &mut Rig, quiet: Duration, max: Duration) -> bool {
    let (start, mut last_tone) = (std::time::Instant::now(), std::time::Instant::now());
    while start.elapsed() < max {
        match tokio::time::timeout(Duration::from_millis(10), r.outbound.recv()).await {
            Ok(Some(f)) if is_tone(&f) => last_tone = std::time::Instant::now(),
            Ok(None) => return false,
            _ => {}
        }
        if last_tone.elapsed() >= quiet {
            return true;
        }
    }
    false
}

/// Talks over the reply until it is paused (its audio stops). How many loud frames the vote needs depends on timing, so this
/// keeps sending them, a burst at a time, and looks at what comes out -- a test that only sends a fixed few can't tell a reply
/// that resumed from one that was never paused.
async fn pause_by_talking(r: &mut Rig) -> bool {
    for _ in 0..6 {
        for _ in 0..8 {
            r.inbound.send(loud()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if wait_for_pause(r, Duration::from_millis(120), Duration::from_millis(400)).await {
            return true;
        }
    }
    false
}

fn loud() -> Frame {
    let mut f = SILENCE;
    for c in f.chunks_exact_mut(2) {
        c.copy_from_slice(&9000i16.to_le_bytes());
    }
    f
}

#[tokio::test]
async fn llm_opening_is_spoken_in_full_then_agent_listens() {
    llm_opening_case(false).await;
}

#[tokio::test]
async fn llm_opening_is_spoken_in_full_then_agent_listens_via_shards() {
    llm_opening_case(true).await;
}

async fn llm_opening_case(via_shards: bool) {
    let mut r = rig_mode(10, true, "Hello caller. How are you?", via_shards).await;
    // Two sentences -> two TTS requests of 10 frames each.
    let seen = collect_tone(&mut r, 20, Duration::from_secs(5)).await;
    assert_eq!(seen, 20, "both sentences must play in full");
    assert_eq!(r.tts.connections.load(SeqCst), 1, "one TTS connection reused");
    assert_eq!(*r.tts.texts.lock().unwrap(), ["Hello caller.", " How are you?"]);
    assert!(r.stt_audio.load(SeqCst) > 0, "caller audio is fed to the STT continuously");

    // After playout the reply is in history: a caller turn's request carries it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"mujhe madad chahiye"}}"#.into()).unwrap();
    let _ = collect_tone(&mut r, 20, Duration::from_secs(5)).await;
    let reqs = r.llm_reqs.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    let msgs = reqs[1]["messages"].as_array().unwrap();
    let roles: Vec<_> = msgs.iter().map(|m| m["role"].as_str().unwrap()).collect();
    assert_eq!(roles, ["system", "assistant", "user"]);
    assert_eq!(msgs[1]["content"], "Hello caller. How are you?");
    assert_eq!(r.hangups.load(SeqCst), 0);

    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!(s.user_turns, 1);
    assert_eq!(s.errors.get("audio_missing"), None, "every reply was heard: {:?}", s.errors);
}

#[tokio::test]
async fn confirmed_barge_in_pauses_then_cuts_all_five() {
    barge_in_case(false).await;
}

#[tokio::test]
async fn confirmed_barge_in_pauses_then_cuts_all_five_via_shards() {
    barge_in_case(true).await;
}

async fn barge_in_case(via_shards: bool) {
    let mut r = rig_mode(100, true, "One long sentence here.", via_shards).await; // 2s of audio
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "reply is playing");

    // Caller talks over the agent: detected -> paused, nothing is cut yet.
    for _ in 0..8 {
        r.inbound.send(loud()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Drain what the writer already had queued, then expect silence only.
    tokio::time::sleep(Duration::from_millis(150)).await;
    while r.outbound.try_recv().is_ok() {}
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut during_pause = 0;
    while let Ok(f) = r.outbound.try_recv() {
        if is_tone(&f) {
            during_pause += 1;
        }
    }
    assert_eq!(during_pause, 0, "paused: no reply audio plays");
    assert_eq!(r.tts.closed.load(SeqCst), 0, "a pause is not a cut: TTS connection stays open");

    // Past the post-cut silence window, a real transcript confirms: all cuts.
    tokio::time::sleep(Duration::from_millis(150)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"ruko mujhe kuch aur poochna hai"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;

    assert_eq!(r.tts.closed.load(SeqCst), 1, "cut #3: the TTS connection was closed");
    // Cut #2/#4: a new LLM turn was started for the caller's words.
    let reqs = r.llm_reqs.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    let msgs = reqs[1]["messages"].as_array().unwrap();
    assert_eq!(msgs.last().unwrap()["content"], "ruko mujhe kuch aur poochna hai");
    // The interrupted reply hadn't been heard past its first sentence: the
    // history keeps that sentence (it started playing) and the new turn
    // opened a fresh TTS connection.
    assert!(msgs.iter().any(|m| m["role"] == "assistant" && m["content"] == "One long sentence here."));
    assert_eq!(r.tts.connections.load(SeqCst), 2, "a fresh connection for the next turn");

    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!(s.barge_ins, 1);
}

#[tokio::test]
async fn backchannel_over_a_paused_reply_resumes_it() {
    let mut r = rig(60, true, "Please hold on a moment.").await; // 1.2s
    assert!(collect_tone(&mut r, 3, Duration::from_secs(5)).await >= 3);
    assert!(pause_by_talking(&mut r).await, "the loud frames paused the reply");
    tokio::time::sleep(Duration::from_millis(250)).await; // past post-cut silence
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"जी"}}"#.into()).unwrap();
    // The reply carries on (replayed from the sentence start): tone returns.
    assert!(collect_tone(&mut r, 30, Duration::from_secs(5)).await >= 30, "reply resumed after an acknowledgement");
    assert_eq!(r.tts.closed.load(SeqCst), 0);
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 1, "no new turn: it was only an acknowledgement");
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!((s.barge_ins, s.false_interruptions), (0, 1));
}

#[tokio::test]
async fn an_acknowledgement_inside_the_post_cut_window_resumes_the_reply() {
    // The transcript of the very sound that paused the reply lands within the post-cut silence window. It used
    // to be ignored, leaving the agent silent until the next transcript. The window is widened here so the test
    // can wait for the pause to be seen and still be inside it, however busy the machine is.
    let wf = Workflow {
        start: 0,
        nodes: vec![Node { name: "start".into(), prompt: "You are an agent.".into(), allow_interrupt: true, ..Default::default() }],
    };
    let mut r = rig_tuned(wf, 60, |_| sse("Please hold on a moment."), |c| c.post_cut_silence = Duration::from_millis(3000)).await; // 1.2s
    assert!(collect_tone(&mut r, 3, Duration::from_secs(5)).await >= 3);
    assert!(pause_by_talking(&mut r).await, "the loud frames paused the reply");
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"जी"}}"#.into()).unwrap();
    assert!(collect_tone(&mut r, 30, Duration::from_secs(5)).await >= 30, "reply resumed after an early acknowledgement");
    assert_eq!(r.tts.closed.load(SeqCst), 0);
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 1, "no new turn: it was only an acknowledgement");
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!((s.barge_ins, s.false_interruptions), (0, 1));
}

#[tokio::test]
async fn a_pause_with_no_transcript_resumes_after_about_a_second() {
    let mut r = rig(60, true, "Please hold on a moment.").await; // 1.2s
    assert!(collect_tone(&mut r, 3, Duration::from_secs(5)).await >= 3);
    // Noise only: no transcript. It must play on well before the old 2 s of quiet.
    assert!(pause_by_talking(&mut r).await, "the loud frames paused the reply");
    let paused = std::time::Instant::now();
    assert!(collect_tone(&mut r, 3, Duration::from_millis(3000)).await >= 3, "the reply resumed");
    assert!(paused.elapsed() < Duration::from_millis(1900), "resumed {:?} after the noise, not the old 2 s", paused.elapsed());
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!((s.barge_ins, s.false_interruptions), (0, 1));
}

#[tokio::test]
async fn a_confirmed_barge_in_logs_when_the_stt_heard_speech_after_the_pause() {
    // The shared capture (`testkit::logs`), keyed by call id: a thread-local subscriber missed this line whenever another
    // test logged the same line at the same moment on another thread.
    logs::install();
    const ID: &str = "cap-barge-log";
    let wf = Workflow {
        start: 0,
        nodes: vec![Node { name: "start".into(), prompt: "You are an agent.".into(), allow_interrupt: true, ..Default::default() }],
    };
    let mut r = rig_full(wf, 100, |_| sse("One long sentence here."), |c| c.call_id = ID.into(), RigMedia::Run).await; // 2s
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5);
    assert!(pause_by_talking(&mut r).await, "the loud frames paused the reply");
    tokio::time::sleep(Duration::from_millis(200)).await;
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"START_SPEECH"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"ruko mujhe kuch aur poochna hai"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.barge_ins, 1);

    let line = logs::wait_for(ID, "agent.barge_in.confirmed").await;
    let num = |k: &str| -> f64 { line.get(k).and_then(|v| v.parse().ok()).unwrap_or_else(|| panic!("{k}: {line:?}")) };
    assert!(num("stt_speech_ms") >= 150.0, "START_SPEECH came ~200ms into the pause, logged {line:?}");
    assert!(num("speech_db") > -100.0 && num("background_db") <= num("speech_db"), "the pause's levels are logged: {line:?}");
}

/// Rough capacity probe, not a unit test: `BENCH_CALLS=500 cargo test --release bench_concurrent_agents -- --ignored --nocapture`.
/// N agents run against shared mock providers (so the figures include the mocks'
/// own work in this process -- an upper bound). Prints RSS and CPU time per call
/// and the worst 20ms tick lateness seen by one probe agent.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bench_concurrent_agents() {
    fn rss_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| s.lines().find(|l| l.starts_with("VmRSS:"))?.split_whitespace().nth(1)?.parse().ok())
            .unwrap_or(0)
    }
    fn cpu_secs() -> f64 {
        let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
        let f: Vec<&str> = s.rsplit(") ").next().unwrap_or("").split_whitespace().collect();
        (f.get(11).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0) + f.get(12).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0))
            / 100.0
    }

    let n: usize = std::env::var("BENCH_CALLS").ok().and_then(|v| v.parse().ok()).unwrap_or(200);
    let secs: u64 = std::env::var("BENCH_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
    let (tts_url, _tts) = mock_tts(10).await;
    let (stt_url, stt_audio) = mock_stt_multi().await;
    let (llm_url, _reqs) = mock_llm(|_| sse("Namaste. Main aapki kya madad kar sakti hoon?")).await;
    let cancel = CancellationToken::new();

    let (rss0, cpu0) = (rss_kb(), cpu_secs());
    for i in 0..n {
        let (stt, stt_events) = SttClient::connect(
            "b",
            SttConfig { ws_url: stt_url.clone(), api_key: "k".into(), model: "m".into(), language: "hi-IN".into(), flush_signal: false },
            cancel.clone(),
        )
        .await
        .unwrap();
        let (in_tx, in_rx) = mpsc::channel(5);
        let (out_tx, mut out_rx) = mpsc::channel(5);
        let media = MediaIo::new(
            Input::Queue(in_rx),
            Output::Queue(out_tx),
            CancellationToken::new(),
            Arc::new(MediaStats::default()),
            Duration::ZERO,
        );
        // Stand-in for the writer task: drain agent frames, as the AudioSocket writer would.
        tokio::spawn(async move { while out_rx.recv().await.is_some() {} });
        let wf =
            Workflow { start: 0, nodes: vec![Node { name: "s".into(), prompt: "p".into(), allow_interrupt: true, ..Default::default() }] };
        let cfg = AgentConfig {
            call_id: format!("b{i}"),
            workflow: Arc::new(wf),
            llm: LlmClient::new(&llm_url, "k", "m"),
            tts: TtsConfig {
                ws_url: tts_url.clone(),
                api_key: "k".into(),
                model: "bulbul:v3".into(),
                voice: "v".into(),
                language: "hi-IN".into(),
                narrowband: false,
            },
            vad: Box::new(VoteDetector::earshot(Default::default(), 0.5)),
            barge_in_enabled: true,
            barge_in_min_speech: Duration::from_millis(200),
            barge_in_guard: Duration::from_millis(300),
            talker_gate: None,
            amd: None,
            record_caller: false,
            post_cut_silence: Duration::from_millis(1200),
            stt_flush_after: Duration::ZERO,
            stt_gate: None,
            ack_filter: true,
            ack_end_margin: Duration::from_millis(300),
            idle_timeout: Duration::ZERO,
            no_caller_audio: Duration::ZERO,
            max_duration: Duration::ZERO,
            llm_max_failed_turns: 3,
            llm_fallback_text: String::new(),
            hangup: Arc::new(|| {}),
            transfer: None,
            hold_audio: tone_pcm(HOLD_TONE, 10),
            beep_audio: tone_pcm(BEEP_TONE, 3),
        };
        let c = cancel.clone();
        tokio::spawn(async move {
            let h = tokio::spawn(run(cfg, AgentIo { media, stt, stt_events }, c));
            // Caller side: a steady stream of (silent) frames at 20ms.
            let mut t = crate::media::call::new_ticker();
            while !h.is_finished() {
                t.tick().await;
                let _ = in_tx.try_send(SILENCE);
            }
        });
    }

    // Probe: how late does a 20ms tick fire while all of that runs?
    let mut t = crate::media::call::new_ticker();
    let (mut worst, mut last) = (Duration::ZERO, tokio::time::Instant::now());
    let end = tokio::time::Instant::now() + Duration::from_secs(secs);
    t.tick().await;
    while tokio::time::Instant::now() < end {
        t.tick().await;
        let now = tokio::time::Instant::now();
        worst = worst.max((now - last).saturating_sub(Duration::from_millis(20)));
        last = now;
    }
    let (rss1, cpu1) = (rss_kb(), cpu_secs());
    println!(
        "calls={n} over {secs}s: RSS {:.1} MB ({:.0} KB/call), CPU {:.2}s ({:.1}% of one core, {:.3}% per call), worst tick lateness {:?}, stt msgs {}",
        (rss1 - rss0) as f64 / 1024.0,
        (rss1 - rss0) as f64 / n as f64,
        cpu1 - cpu0,
        (cpu1 - cpu0) / secs as f64 * 100.0,
        (cpu1 - cpu0) / secs as f64 * 100.0 / n as f64,
        worst,
        stt_audio.load(SeqCst),
    );
    cancel.cancel();
}

// ------------------------------------------------------ recorded clips ---

use super::workflow::{Clip, Edge};
use crate::ai::llm::FunctionDef;

const CLIP_TONE: i16 = 2000;

fn clip(id: &str, frames: usize, transcript: &str) -> Arc<Clip> {
    let pcm: Vec<u8> = (0..frames * FRAME_SIZE / 2).flat_map(|_| CLIP_TONE.to_le_bytes()).collect();
    Arc::new(Clip { id: id.into(), pcm: Arc::new(pcm), transcript: transcript.into() })
}

fn is_clip(f: &Frame) -> bool {
    f[..2] == CLIP_TONE.to_le_bytes()
}

/// Drains outbound until `n` frames of the given kind were seen; returns the
/// order the two kinds of audio were heard in ('c' clip, 't' tts tone).
async fn heard(r: &mut Rig, clip_frames: usize, tts_frames: usize, max: Duration) -> String {
    let (mut order, mut c, mut t) = (String::new(), 0, 0);
    let _ = tokio::time::timeout(max, async {
        while let Some(f) = r.outbound.recv().await {
            let kind = if is_clip(&f) {
                'c'
            } else if is_tone(&f) {
                't'
            } else {
                continue;
            };
            if !order.ends_with(kind) {
                order.push(kind);
            }
            (c, t) = (c + usize::from(kind == 'c'), t + usize::from(kind == 't'));
            if c >= clip_frames && t >= tts_frames {
                break;
            }
        }
    })
    .await;
    order
}

fn start_node() -> Node {
    Node { name: "start".into(), prompt: "You are an agent.".into(), allow_interrupt: true, ..Default::default() }
}

#[tokio::test]
async fn a_recorded_greeting_plays_without_tts_and_is_remembered_as_its_transcript() {
    recorded_greeting_case(false).await;
}

#[tokio::test]
async fn a_recorded_greeting_plays_without_tts_and_is_remembered_as_its_transcript_via_shards() {
    recorded_greeting_case(true).await;
}

async fn recorded_greeting_case(via_shards: bool) {
    let wf = Workflow { start: 0, nodes: vec![Node { greeting_clip: Some(clip("hello", 6, "Namaste!")), ..start_node() }] };
    let mut r = rig_full(wf, 10, |_| sse("ok."), |_| {}, if via_shards { RigMedia::Shards } else { RigMedia::Run }).await;
    let order = heard(&mut r, 6, 0, Duration::from_secs(5)).await;
    assert_eq!(order, "c", "only the recording plays");
    assert!(r.tts.texts.lock().unwrap().is_empty(), "nothing was synthesized");
    assert!(r.llm_reqs.lock().unwrap().is_empty(), "the LLM isn't asked to open the call");

    // The greeting is in history as the agent's own turn: the caller's turn sees it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"hello"}}"#.into()).unwrap();
    let _ = heard(&mut r, 0, 10, Duration::from_secs(5)).await;
    let msgs = r.llm_reqs.lock().unwrap()[0]["messages"].clone();
    assert_eq!(msgs[1]["content"], "Namaste!");
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!(s.tts_chars, 3, "only the LLM turn's \"ok.\" is billed; the recorded greeting costs no TTS characters");
}

#[tokio::test]
async fn the_llm_can_answer_with_a_recording_or_with_speech() {
    let mut clips = std::collections::HashMap::new();
    clips.insert("offer_01".to_string(), clip("offer_01", 6, "Our offer is great."));
    let wf = Workflow { start: 0, nodes: vec![Node { clips: Some(Arc::new(clips)), ..start_node() }] };
    // First reply: a recording, then (a second marker is dropped). Second: speech.
    let mut r = rig_wf(wf, 10, |req| {
        let asked_before = req["messages"].as_array().unwrap().iter().any(|m| m["role"] == "user" && m["content"] != "You are an agent.");
        if asked_before { sse("▸ Sure, here you go.") } else { sse("● offer_01 Our offer is great.") }
    })
    .await;
    assert_eq!(heard(&mut r, 6, 0, Duration::from_secs(5)).await, "c");
    assert!(r.tts.texts.lock().unwrap().is_empty(), "the clip's transcript is not synthesized");

    tokio::time::sleep(Duration::from_millis(100)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"tell me more"}}"#.into()).unwrap();
    assert_eq!(heard(&mut r, 0, 10, Duration::from_secs(5)).await, "t");
    assert_eq!(*r.tts.texts.lock().unwrap(), ["Sure, here you go."], "the marker is stripped before TTS");

    // The LLM's history keeps "● id transcript" (the format it must follow); the log has only what was said.
    let reqs = r.llm_reqs.lock().unwrap().clone();
    let assistant = reqs[1]["messages"].as_array().unwrap().iter().find(|m| m["role"] == "assistant").unwrap();
    assert_eq!(assistant["content"], "● offer_01 Our offer is great.");
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    let said: Vec<_> =
        s.events.iter().filter(|e| e.kind == "rtf-bot-text").map(|e| e.payload["text"].as_str().unwrap().to_string()).collect();
    assert_eq!(said, ["Our offer is great.", "Sure, here you go."]);
}

#[tokio::test]
async fn a_missing_recording_is_spoken_instead_of_silence() {
    let wf = Workflow { start: 0, nodes: vec![Node { clips: Some(Arc::new(Default::default())), ..start_node() }] };
    let mut r = rig_wf(wf, 10, |_| sse("● gone_01 Please hold on.")).await;
    assert_eq!(heard(&mut r, 0, 10, Duration::from_secs(5)).await, "t");
    assert_eq!(*r.tts.texts.lock().unwrap(), ["Please hold on."]);
    r.cancel.cancel();
}

#[tokio::test]
async fn a_transition_clip_plays_before_the_next_nodes_reply() {
    let edge = Edge {
        def: FunctionDef { name: "go_next".into(), description: "when ready".into(), parameters: None },
        speech: String::new(),
        speech_clip: Some(clip("bridge", 6, "Let us begin.")),
        to: 1,
    };
    let wf = Workflow {
        start: 0,
        nodes: vec![
            Node { edges: vec![edge], ..start_node() },
            Node { name: "main".into(), prompt: "Ask the questions.".into(), allow_interrupt: true, ..Default::default() },
        ],
    };
    let mut r = rig_wf(wf, 10, |req| {
        // The second round runs at the next node: its own system prompt.
        if req["messages"][0]["content"] == "Ask the questions." {
            sse("First question?")
        } else {
            format!("data: {}\n\ndata: [DONE]\n\n", serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"go_next","arguments":""}}]}}]}))
        }
    })
    .await;
    assert_eq!(heard(&mut r, 6, 10, Duration::from_secs(6)).await, "ct", "the clip first, then the LLM's reply");
    assert_eq!(*r.tts.texts.lock().unwrap(), ["First question?"]);
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    assert_eq!(s.nodes_visited, ["start", "main"]);
}

// ---------------------------------------------------------- extraction ---

use super::workflow::{Extraction, ExtractionVar};

fn extraction(var: &str) -> Option<Arc<Extraction>> {
    Some(Arc::new(Extraction {
        prompt: String::new(),
        vars: vec![ExtractionVar { name: var.into(), kind: "string".into(), prompt: Some(format!("the {var}")) }],
    }))
}

#[tokio::test]
async fn variables_are_extracted_when_leaving_a_node_and_when_the_call_ends() {
    let edge = Edge {
        def: FunctionDef { name: "go_next".into(), description: "when ready".into(), parameters: None },
        speech: String::new(),
        speech_clip: None,
        to: 1,
    };
    let wf = Workflow {
        start: 0,
        nodes: vec![
            Node { edges: vec![edge], extraction: extraction("party"), ..start_node() },
            Node {
                name: "main".into(),
                prompt: "Ask the questions.".into(),
                allow_interrupt: true,
                extraction: extraction("vote"),
                ..Default::default()
            },
        ],
    };
    let mut r = rig_wf(wf, 10, |req| {
        let first = req["messages"][0]["content"].as_str().unwrap_or("");
        let user = req["messages"][1]["content"].as_str().unwrap_or("");
        if first.contains("extracting structured data") {
            // Leaving node 1 extracts the party; the call's end extracts the vote.
            let body = if user.contains("- party") {
                r#"{"party": "BJP", "zeta": 1}"#
            } else {
                "```json\n{\"vote\": \"yes\", \"party\": \"NOTA\"}\n```"
            };
            return sse(body);
        }
        if first == "Ask the questions." {
            return sse("First question?");
        }
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"go_next","arguments":""}}]}}]})
        )
    })
    .await;
    assert_eq!(heard(&mut r, 0, 10, Duration::from_secs(6)).await, "t");
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    assert!(s.extracted.is_none(), "nothing is extracted until the finisher runs (after teardown)");
    fin.finish(&mut s).await;

    let ex = s.extracted.expect("variables were extracted");
    // Later extractions win a conflict (the end-of-call one overwrote "party"); keys keep arrival order.
    assert_eq!(serde_json::Value::Object(ex), serde_json::json!({"party": "NOTA", "zeta": 1, "vote": "yes"}));
    assert_eq!(s.extracted_keys, ["party", "zeta", "vote"]);
}

// ------------------------------------------------- STT gate and flush ---

use super::sttgate::GateConfig;

async fn feed_frames(r: &Rig, f: Frame, n: usize) {
    for _ in 0..n {
        r.inbound.send(f).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn the_gate_sends_the_stt_only_speech_with_its_preroll() {
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Hi.".into(), ..start_node() }] };
    let mut r = rig_tuned(
        wf,
        2,
        |_| sse("ok."),
        |c| {
            c.stt_gate = Some(GateConfig { preroll: Duration::from_millis(200), hangover: Duration::from_millis(200), rms_floor: 0.0 });
        },
    )
    .await;
    // Let the greeting play out, then 1s of quiet: the gate is closed, the STT is sent nothing.
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = r.stt_audio.load(SeqCst);
    feed_frames(&r, SILENCE, 50).await;
    assert!(r.stt_audio.load(SeqCst) - before <= 2, "quiet frames are not sent ({} were)", r.stt_audio.load(SeqCst) - before);

    // Speech opens it: the 200ms pre-roll (10 frames) goes first, then the live frames.
    let before = r.stt_audio.load(SeqCst);
    feed_frames(&r, loud(), 10).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let sent = r.stt_audio.load(SeqCst) - before;
    assert!((18..=26).contains(&sent), "expected ~10 pre-roll + ~10 live frames, got {sent}");

    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert!(s.stt_gated);
    assert!(s.stt_seconds < 2.0, "billed audio is far below the call's length: {}s", s.stt_seconds);
}

#[tokio::test]
async fn the_stt_is_asked_to_finalize_once_the_vad_hears_quiet_after_speech() {
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Hi.".into(), ..start_node() }] };
    let mut r = rig_tuned(wf, 2, |_| sse("ok."), |c| c.stt_flush_after = Duration::from_millis(200)).await;
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    // The STT reports speech starting; the (fake) VAD hears it; then the caller goes quiet.
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"START_SPEECH"}}"#.into()).unwrap();
    feed_frames(&r, loud(), 10).await;
    assert_eq!(r.stt_flushes.load(SeqCst), 0, "no flush while they are still talking");
    feed_frames(&r, SILENCE, 20).await; // 400ms of quiet > 200ms
    assert_eq!(r.stt_flushes.load(SeqCst), 1, "one flush, sent once the quiet was long enough");
    feed_frames(&r, SILENCE, 20).await;
    assert_eq!(r.stt_flushes.load(SeqCst), 1, "at most once per utterance");
    r.cancel.cancel();
}

#[tokio::test]
async fn the_callers_wait_is_timed_from_their_last_speech_not_the_stts_end_of_speech() {
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Hi.".into(), ..start_node() }] };
    let mut r = rig_tuned(wf, 2, |_| sse("ok."), |c| c.stt_flush_after = Duration::from_millis(200)).await;
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"START_SPEECH"}}"#.into()).unwrap();
    feed_frames(&r, loud(), 10).await;
    feed_frames(&r, SILENCE, 20).await; // 400ms of quiet: the flush goes out after 200ms of it
    assert_eq!(r.stt_flushes.load(SeqCst), 1);
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"END_SPEECH"}}"#.into()).unwrap();
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"hello"}}"#.into()).unwrap();
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;

    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!((s.caller_waits_ms.len(), s.reply_latencies_ms.len()), (1, 1), "one reply, timed both ways");
    // The caller's wait includes the ~400ms of quiet before END_SPEECH that the STT-based latency leaves out.
    assert!(
        s.caller_waits_ms[0] >= s.reply_latencies_ms[0] + 300,
        "wait {}ms vs latency {}ms",
        s.caller_waits_ms[0],
        s.reply_latencies_ms[0]
    );
    let hist = crate::metrics::render();
    let count: u64 =
        hist.lines().find_map(|l| l.strip_prefix("vaani_caller_wait_ms_count ")?.trim().parse().ok()).expect("the histogram is exported");
    assert!(count >= 1, "the wait is counted in vaani_caller_wait_ms");
}

/// The transcript line says where in the call's recording its speech was (from the STT's start and end of speech), so the
/// lab can line Sarvam's transcripts up with a `RECORD_CALLER_DIR` recording without anyone listening to it.
#[tokio::test]
async fn the_transcript_line_gives_the_speechs_place_in_the_recording() {
    logs::install();
    const ID: &str = "cap-speech-place";
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Hi.".into(), ..start_node() }] };
    let mut r = rig_full(wf, 2, |_| sse("ok."), |c| c.call_id = ID.into(), RigMedia::Run).await;
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;
    feed_frames(&r, SILENCE, 25).await; // ~0.5 s of quiet, so the speech starts well into the recording

    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"START_SPEECH"}}"#.into()).unwrap();
    feed_frames(&r, loud(), 30).await; // ~0.6 s
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"END_SPEECH"}}"#.into()).unwrap();
    feed_frames(&r, SILENCE, 10).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"hello"}}"#.into()).unwrap();
    let line = logs::wait_for(ID, "stt.transcript").await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();

    let num = |k: &str| -> f64 { line.get(k).and_then(|v| v.parse().ok()).unwrap_or_else(|| panic!("{k}: {line:?}")) };
    let (from, to) = (num("speech_from_s"), num("speech_to_s"));
    let recorded = s.recording.pcm_len() as f64 / 32_000.0;
    assert!(from >= 0.5, "the speech began after the greeting and the quiet, logged at {from} s");
    assert!((0.4..=1.0).contains(&(to - from)), "about 0.6 s of speech, logged {from}..{to} s");
    assert!(to < recorded, "inside the recording ({recorded} s): {from}..{to} s");
}

// ------------------------------------------------------------ transfer ---

use super::{
    handler::{ConnectFn, TransferFn},
    workflow::{Tool, ToolKind},
};

const HOLD_TONE: i16 = 3000;
const BEEP_TONE: i16 = 4000;

fn tone_pcm(v: i16, frames: usize) -> Arc<Vec<u8>> {
    Arc::new((0..frames * FRAME_SIZE / 2).flat_map(|_| v.to_le_bytes()).collect())
}

/// A workflow whose start node has a transfer tool (with a spoken message).
fn transfer_workflow() -> Workflow {
    let tool = Tool {
        def: FunctionDef { name: "transfer_to_support".into(), description: "hand over".into(), parameters: None },
        kind: ToolKind::Transfer { destination: "PJSIP/100@pbx".into(), timeout: Duration::from_secs(5) },
        message: "Please hold.".into(),
        message_clip: None,
    };
    Workflow { start: 0, nodes: vec![Node { tools: vec![tool], ..start_node() }] }
}

fn transfer_call_sse() -> String {
    format!(
        "data: {}\n\ndata: [DONE]\n\n",
        serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"transfer_to_support","arguments":""}}]}}]})
    )
}

/// Collects the audio kinds heard until `max` elapses: 'm' TTS message, 'h' hold loop, 'b' beep.
async fn heard_kinds(r: &mut Rig, max: Duration) -> String {
    let mut order = String::new();
    let _ = tokio::time::timeout(max, async {
        while let Some(f) = r.outbound.recv().await {
            let first = [f[0], f[1]];
            let kind = match first {
                x if x == TONE.to_le_bytes() => 'm',
                x if x == HOLD_TONE.to_le_bytes() => 'h',
                x if x == BEEP_TONE.to_le_bytes() => 'b',
                _ => continue,
            };
            if !order.ends_with(kind) {
                order.push(kind);
            }
        }
    })
    .await;
    order
}

#[tokio::test]
async fn a_transfer_rings_with_hold_audio_beeps_and_hands_the_call_over() {
    let connected = Arc::new(AtomicUsize::new(0));
    type Dialed = Arc<Mutex<Vec<(String, Duration)>>>;
    let (dialed, cancel_slot): (Dialed, Arc<Mutex<Option<CancellationToken>>>) = Default::default();
    let transfer: TransferFn = {
        let (connected, dialed, cancel_slot) = (connected.clone(), dialed.clone(), cancel_slot.clone());
        Arc::new(move |dest, timeout| {
            let (connected, dialed, cancel_slot) = (connected.clone(), dialed.clone(), cancel_slot.clone());
            Box::pin(async move {
                dialed.lock().unwrap().push((dest, timeout));
                tokio::time::sleep(Duration::from_millis(400)).await; // ringing
                let connect: ConnectFn = Box::new(move || {
                    Box::pin(async move {
                        connected.fetch_add(1, SeqCst);
                        // Like the manager: the media token is cancelled, which ends the agent.
                        cancel_slot.lock().unwrap().take().unwrap().cancel();
                        Ok(())
                    })
                });
                Ok(connect)
            })
        })
    };
    let mut r = rig_tuned(transfer_workflow(), 6, |_| transfer_call_sse(), move |c| c.transfer = Some(transfer)).await;
    *cancel_slot.lock().unwrap() = Some(r.cancel.clone());

    let order = heard_kinds(&mut r, Duration::from_secs(3)).await;
    assert_eq!(order, "mhb", "the message first, then the hold loop while ringing, then the beep");
    assert_eq!(*dialed.lock().unwrap(), [("PJSIP/100@pbx".to_string(), Duration::from_secs(5))]);
    assert_eq!(connected.load(SeqCst), 1);
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 1, "after a transfer the LLM isn't asked again");
    assert_eq!(r.hangups.load(SeqCst), 0, "the agent doesn't hang up: the caller is with the destination");

    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, Some("transfer_call"));
}

#[tokio::test]
async fn a_failed_transfer_tells_the_llm_and_the_call_carries_on() {
    let transfer: TransferFn =
        Arc::new(|_, _| Box::pin(async { Err(anyhow::anyhow!("transfer destination did not answer (Busy, cause 17)")) }));
    let mut r = rig_tuned(
        transfer_workflow(),
        6,
        |req| {
            let failed = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool" && m["content"].as_str().is_some_and(|c| c.contains("Busy")));
            if failed { sse("Sorry, nobody is available.") } else { transfer_call_sse() }
        },
        |c| c.transfer = Some(transfer),
    )
    .await;
    let order = heard_kinds(&mut r, Duration::from_secs(3)).await;
    assert!(order.starts_with('m') && order.ends_with('m'), "message, then the apology: {order}");
    assert!(!order.ends_with('h'), "no hold loop remains");
    assert_eq!(*r.tts.texts.lock().unwrap(), ["Please hold. ", "Sorry, nobody is available."]);
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, None, "a failed transfer doesn't end the call");
}

/// Caller audio that arrives in a clump (the call starting up, Asterisk catching up after a stall) all
/// reaches the STT: the agent takes every frame waiting on a tick, not one. Taking one per tick could
/// never catch up, and what overflowed the queue was the caller's first words.
#[tokio::test]
async fn a_clump_of_caller_audio_all_reaches_the_stt() {
    let r = rig(10, false, "ok").await;
    tokio::time::sleep(Duration::from_millis(100)).await; // the agent is ticking
    let before = r.stt_audio.load(SeqCst);
    for _ in 0..30 {
        r.inbound.try_send(crate::media::SILENCE).expect("the queue holds a second of audio");
    }
    // 30 frames are 600 ms of audio; at one frame per tick only ~5 would be through after 100 ms.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let got = r.stt_audio.load(SeqCst) - before;
    assert!(got >= 30, "all 30 frames of the clump were heard at once, got {got}");
    assert!(got <= 40, "and nothing was sent twice, got {got}");
}

/// Drains the agent's audio (so it never backs up) until `done` holds or `max` passes.
async fn drain_until(r: &mut Rig, max: Duration, done: impl Fn(&Rig) -> bool) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < max && !done(r) {
        let _ = tokio::time::timeout(Duration::from_millis(10), r.outbound.recv()).await;
    }
    done(r)
}

/// Dec 2: the agent said goodbye to a silent caller and hung up while Asterisk was refusing ARI requests; the hangup
/// was lost and the calls stayed up 13 minutes, one talking on for 14 replies after its goodbye. Once the agent has
/// hung up, a transcript starts no turn, and max duration sends the hangup again.
#[tokio::test]
async fn after_its_hangup_the_agent_takes_no_turns_and_max_duration_hangs_up_again() {
    let wf =
        Workflow { start: 0, nodes: vec![Node { name: "start".into(), prompt: "p".into(), allow_interrupt: true, ..Default::default() }] };
    let mut r = rig_tuned(
        wf,
        5,
        |_| sse("Hello."),
        |c| {
            c.idle_timeout = Duration::from_millis(200);
            c.max_duration = Duration::from_secs(3);
        },
    )
    .await;
    // Opening, then silent twice: the goodbye, and the hangup.
    assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.hangups.load(SeqCst) == 1).await, "silent twice: the agent hangs up");
    let turns = r.llm_reqs.lock().unwrap().len();

    // The hangup was lost: the caller is still there, and speaks.
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"haan boliye"}}"#.into()).unwrap();
    drain_until(&mut r, Duration::from_millis(500), |_| false).await;
    assert_eq!(r.llm_reqs.lock().unwrap().len(), turns, "no turn after the agent's own hangup");

    assert!(drain_until(&mut r, Duration::from_secs(4), |r| r.hangups.load(SeqCst) == 2).await, "max duration hangs up again");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

/// Feeds the agent one frame of `level` (±, alternating samples) every 20 ms until cancelled, as a line does.
fn feed(r: &Rig, level: i16) -> CancellationToken {
    let (tx, stop) = (r.inbound.clone(), CancellationToken::new());
    let mut f = SILENCE;
    for (i, c) in f.chunks_exact_mut(2).enumerate() {
        c.copy_from_slice(&(if i % 2 == 0 { level } else { -level }).to_le_bytes());
    }
    let s = stop.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        while !s.is_cancelled() {
            tick.tick().await;
            let _ = tx.try_send(f);
        }
    });
    stop
}

/// A dead line from the start: nothing but digital silence after the greeting (as Asterisk sends when the caller's
/// audio never reaches it; over SIP, no packets at all, which the agent hears as the same zeros). The call ends after
/// `no_caller_audio` with no "are you there?" turns, even though the idle timer is shorter.
#[tokio::test]
async fn a_caller_who_sends_no_audio_is_hung_up_without_idle_turns() {
    let wf =
        Workflow { start: 0, nodes: vec![Node { name: "start".into(), prompt: "p".into(), allow_interrupt: true, ..Default::default() }] };
    let mut r = rig_tuned(
        wf,
        5,
        |_| sse("Hello."),
        |c| {
            c.idle_timeout = Duration::from_millis(150);
            c.no_caller_audio = Duration::from_millis(400);
        },
    )
    .await;
    let stop = feed(&r, 0);
    assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.hangups.load(SeqCst) == 1).await, "a dead line is hung up");
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 1, "the greeting only: no LLM turn spent on a dead line");
    stop.cancel();
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, Some("no_caller_audio"));
}

/// A live line carries background noise even when nobody speaks (-65 to -70 dBFS on real calls): that is a quiet
/// caller, not dead air. The idle prompts handle them as before.
#[tokio::test]
async fn a_quiet_caller_on_a_live_line_gets_the_idle_prompts_not_dead_air() {
    let wf =
        Workflow { start: 0, nodes: vec![Node { name: "start".into(), prompt: "p".into(), allow_interrupt: true, ..Default::default() }] };
    let mut r = rig_tuned(
        wf,
        5,
        |_| sse("Hello."),
        |c| {
            c.idle_timeout = Duration::from_millis(300);
            c.no_caller_audio = Duration::from_millis(200);
        },
    )
    .await;
    let stop = feed(&r, 20); // about -64 dBFS
    assert!(drain_until(&mut r, Duration::from_secs(4), |r| r.hangups.load(SeqCst) == 1).await, "silent twice: the agent hangs up");
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 3, "the greeting, \"are you there?\" and the goodbye");
    stop.cancel();
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, Some(super::calllog::CALLER_SILENT));
}

/// E1: a reply that played to its end but sent the caller no sound (the TTS returned nothing, or silence) is our own
/// fault, never the line's: it is counted as an error of the call (`audio_missing`), and logged.
#[tokio::test]
async fn a_reply_that_sent_no_sound_is_counted_as_audio_missing() {
    let mut r = rig(0, true, "Hello caller.").await; // the TTS answers every text with no audio
    assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.llm_reqs.lock().unwrap().len() == 1).await);
    // The caller speaks and gets a turn: the first reply had ended (a transcript during it would be ignored).
    tokio::time::sleep(Duration::from_millis(300)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"hello?"}}"#.into()).unwrap();
    assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.llm_reqs.lock().unwrap().len() == 2).await, "the caller's turn");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert!(s.errors.get("audio_missing").is_some_and(|n| *n >= 1), "{:?}", s.errors);
}

/// Sends a final transcript and waits until the agent has had time to take it.
async fn say(r: &mut Rig, text: &str) {
    r.stt_tx.send(format!(r#"{{"type":"data","data":{{"transcript":"{text}"}}}}"#)).unwrap();
    drain_until(r, Duration::from_millis(150), |_| false).await;
}

/// The LLM's own `end_call` with a voicemail reason (Dograh's tool description suggests "voicemail_detected") is recorded
/// as `voicemail_detected`, for the dialer to retry under `retry_on_voicemail`; any other reason stays `end_call_tool`.
#[tokio::test]
async fn an_end_call_for_voicemail_is_recorded_as_voicemail_detected() {
    for (reason, expected) in [("voicemail_detected", super::calllog::VOICEMAIL), ("issue_resolved", super::calllog::END_CALL_TOOL)] {
        let tool = Tool {
            def: FunctionDef { name: "end_call".into(), description: "end".into(), parameters: None },
            kind: ToolKind::EndCall,
            message: String::new(),
            message_clip: None,
        };
        let wf = Workflow { start: 0, nodes: vec![Node { tools: vec![tool], ..start_node() }] };
        let args = serde_json::json!({ "reason": reason }).to_string();
        let mut r = rig_tuned(
            wf,
            10,
            move |_| {
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"e1","function":{"name":"end_call","arguments":args}}]}}]})
                )
            },
            |_| {},
        )
        .await;
        say(&mut r, "आपका कॉल रिकॉर्ड किया जा रहा है").await;
        assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.hangups.load(SeqCst) == 1).await, "{reason}: the call ends");
        r.cancel.cancel();
        let (s, _) = r.done.await.unwrap();
        assert_eq!(s.end_reason, Some(expected), "{reason}");
    }
}

/// E3: "hello? hello? hello?" after the agent has really spoken (2.4 s of audible greeting here) is a caller who
/// can't hear it: the call ends, as `caller_cannot_hear`, whatever the agent was doing.
#[tokio::test]
async fn three_hellos_after_the_agent_spoke_end_the_call_as_caller_cannot_hear() {
    let mut r = rig(120, true, "Namaste, main Vaani bol rahi hoon.").await;
    assert_eq!(collect_tone(&mut r, 120, Duration::from_secs(5)).await, 120, "the greeting plays");
    say(&mut r, "हेलो?").await;
    say(&mut r, "Hello? Hello?").await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| r.hangups.load(SeqCst) == 1).await, "three hellos: the agent hangs up");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, Some("caller_cannot_hear"));
}

#[tokio::test]
async fn saying_the_agent_cant_be_heard_ends_the_call() {
    let mut r = rig(120, true, "Namaste.").await;
    assert_eq!(collect_tone(&mut r, 120, Duration::from_secs(5)).await, 120);
    say(&mut r, "आवाज़ नहीं आ रही").await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| r.hangups.load(SeqCst) == 1).await);
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.end_reason, Some("caller_cannot_hear"));
}

/// Before the agent has been audible for 2 s, "hello?" is how a caller answers the phone, and an answer between hellos
/// starts the count over.
#[tokio::test]
async fn hellos_before_the_agent_was_heard_or_between_answers_dont_end_the_call() {
    let mut r = rig(10, true, "Namaste.").await; // 0.2 s of audible speech per reply
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(5)).await, 10);
    for t in ["हेलो?", "हेलो?", "हेलो?"] {
        say(&mut r, t).await;
    }
    assert_eq!(r.hangups.load(SeqCst), 0, "the agent was never audible for long: these hellos are no sign");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();

    let mut r = rig(120, true, "Namaste.").await;
    assert_eq!(collect_tone(&mut r, 120, Duration::from_secs(5)).await, 120);
    for t in ["हेलो?", "हेलो?", "हाँ बोलिए", "हेलो?"] {
        say(&mut r, t).await;
    }
    drain_until(&mut r, Duration::from_millis(300), |_| false).await;
    assert_eq!(r.hangups.load(SeqCst), 0, "an answer resets the count");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

/// `vaani_agent_errors_total{stage="panic"}` as rendered.
fn panics_counted() -> f64 {
    crate::metrics::render()
        .lines()
        .find_map(|l| l.strip_prefix("vaani_agent_errors_total{stage=\"panic\"} ")?.trim().parse().ok())
        .unwrap_or(0.0)
}

#[tokio::test]
async fn a_panicking_agent_returns_the_agent_error_ending_and_cancels_the_call() {
    // Keyed by call id: the other tests' rigs ("t") never panic.
    *PANIC_CALL.lock().unwrap() = Some("panic-test".into());
    let before = panics_counted();
    let wf = Workflow { start: 0, nodes: vec![Node { name: "start".into(), prompt: "p".into(), ..Default::default() }] };
    let r = rig_tuned(wf, 10, |_| sse("hello"), |c| c.call_id = "panic-test".into()).await;
    let (summary, finisher) = tokio::time::timeout(Duration::from_secs(5), r.done).await.expect("run_guarded returned").unwrap();
    assert_eq!(summary.end_reason, Some(super::calllog::AGENT_ERROR));
    assert!(finisher.pending.is_empty() && finisher.last.is_none(), "nothing left to extract from a call that panicked");
    assert!(r.cancel.is_cancelled(), "the call is ended, not left running");
    assert!(panics_counted() > before, "vaani_agent_errors_total{{stage=\"panic\"}}");
}

/// One scripted call (opening, one caller turn, its reply, hang-up) in the given mode; its summary.
async fn scripted_call(via: RigMedia) -> super::calllog::Summary {
    let mut r = rig_media(10, true, "Hello caller.", via).await;
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(5)).await, 10, "the opening plays");
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"mujhe madad chahiye"}}"#.into()).unwrap();
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(5)).await, 10, "the reply plays");
    tokio::time::sleep(Duration::from_millis(100)).await;
    r.cancel.cancel();
    let (mut s, fin) = r.done.await.unwrap();
    fin.finish(&mut s).await;
    s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shard_mode_summary_matches_run_mode() {
    // Both at once, so the script's own timing is the same for both.
    let (run, shard) = tokio::join!(scripted_call(RigMedia::Run), scripted_call(RigMedia::Shards));
    assert_eq!(run.end_reason, shard.end_reason);
    assert_eq!((run.user_turns, run.agent_replies, run.barge_ins), (shard.user_turns, shard.agent_replies, shard.barge_ins));
    assert_eq!(run.nodes_visited, shard.nodes_visited);
    let kinds = |s: &super::calllog::Summary| s.events.iter().map(|e| e.kind.clone()).collect::<Vec<_>>();
    assert_eq!(kinds(&run), kinds(&shard), "the same events in the same order");
    let offsets = |s: &super::calllog::Summary| {
        let t0 = s.events.iter().map(super::calllog::event_sort_time).min().unwrap_or(0);
        s.events.iter().map(|e| super::calllog::event_sort_time(e) - t0).collect::<Vec<_>>()
    };
    for (i, (a, b)) in offsets(&run).iter().zip(offsets(&shard)).enumerate() {
        // The two modes' 20 ms clocks start at unrelated phases: the same audio can play a tick apart, plus scheduling jitter.
        assert!((a - b).abs() <= 40, "event {i} ({}) at {a} ms in run mode, {b} ms through a shard", run.events[i].kind);
    }
}

#[tokio::test]
async fn a_transcript_between_ticks_is_acted_on_in_shard_mode() {
    // The shard drains the STT's events on every tick: a transcript must not wait for anything else to happen.
    let mut r = rig_mode(10, true, "Hello caller.", true).await;
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(5)).await, 10);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let asked = r.llm_reqs.lock().unwrap().len();
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"mujhe madad chahiye"}}"#.into()).unwrap();
    let t = std::time::Instant::now();
    while r.llm_reqs.lock().unwrap().len() == asked {
        assert!(t.elapsed() < Duration::from_millis(500), "the transcript was not acted on within 500 ms");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

/// A Receive-mode call's media over a real loopback AudioSocket connection, with the rig's `inbound` written to the far end
/// as frames and the far end's audio frames read into `outbound`. `narrow`: the far end speaks 8 kHz (kind 0x10, 320 bytes)
/// as a `format: "slin"` Asterisk does, resampled to and from the rig's 16 kHz frames.
async fn receive_media(mut inbound: mpsc::Receiver<Frame>, outbound: mpsc::Sender<Frame>, narrow: bool) -> MediaIo {
    use crate::media::audiosocket;
    use crate::media::g711::{Downsampler, Upsampler};
    let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let far = tokio::net::TcpStream::connect(lis.local_addr().unwrap()).await.unwrap();
    let (ours, _) = lis.accept().await.unwrap();
    let media = crate::media::call::spawn(
        "t".into(),
        ours,
        Duration::ZERO,
        CancellationToken::new(),
        crate::media::call::MediaMode::Receive,
        narrow,
    );
    let (mut rd, mut wr) = far.into_split();
    tokio::spawn(async move {
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
        let mut down = Downsampler::new();
        while let Some(f) = inbound.recv().await {
            let written = if narrow {
                audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN, &down.frame(&f)).await
            } else {
                audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN16, &f).await
            };
            if written.is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        let mut up = Upsampler::new();
        while let Ok(frame) = audiosocket::read_frame(&mut rd, narrow).await {
            let f = match frame {
                audiosocket::Inbound::Audio(f) => f,
                audiosocket::Inbound::Audio8(n) => up.frame(&n),
                _ => continue,
            };
            if outbound.send(f).await.is_err() {
                return;
            }
        }
    });
    media
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receive_mode_summary_matches_run_mode() {
    // The A4 equality test with the call's media a real AudioSocket connection the shard reads (shard receive).
    let (run, recv) = tokio::join!(scripted_call(RigMedia::Run), scripted_call(RigMedia::Receive));
    assert_eq!(run.end_reason, recv.end_reason);
    assert_eq!((run.user_turns, run.agent_replies, run.barge_ins), (recv.user_turns, recv.agent_replies, recv.barge_ins));
    assert_eq!(run.nodes_visited, recv.nodes_visited);
    let kinds = |s: &super::calllog::Summary| s.events.iter().map(|e| e.kind.clone()).collect::<Vec<_>>();
    assert_eq!(kinds(&run), kinds(&recv), "the same events in the same order");
    let offsets = |s: &super::calllog::Summary| {
        let t0 = s.events.iter().map(super::calllog::event_sort_time).min().unwrap_or(0);
        s.events.iter().map(|e| super::calllog::event_sort_time(e) - t0).collect::<Vec<_>>()
    };
    for (i, (a, b)) in offsets(&run).iter().zip(offsets(&recv)).enumerate() {
        assert!((a - b).abs() <= 40, "event {i} ({}) at {a} ms in run mode, {b} ms with shard receive", run.events[i].kind);
    }
}

#[tokio::test]
async fn a_frame_written_between_ticks_is_heard_at_the_next_tick() {
    // With the STT gate on, the STT is sent nothing while the line is quiet: loud frames written to the connection between
    // two ticks reach it as soon as the next tick reads them. (Three frames: the STT client sends audio three frames at a
    // time.)
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Hi.".into(), ..start_node() }] };
    let mut r = rig_full(
        wf,
        2,
        |_| sse("ok."),
        |c| c.stt_gate = Some(GateConfig { preroll: Duration::from_millis(200), hangover: Duration::from_millis(200), rms_floor: 0.0 }),
        RigMedia::Receive,
    )
    .await;
    let _ = heard(&mut r, 0, 2, Duration::from_secs(3)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = r.stt_audio.load(SeqCst);
    for _ in 0..3 {
        r.inbound.send(loud()).await.unwrap();
    }
    let t = std::time::Instant::now();
    while r.stt_audio.load(SeqCst) < before + 3 {
        // Two ticks plus the STT's WebSocket hop, with room for a loaded test runner; never reading them would never pass.
        assert!(t.elapsed() < Duration::from_millis(100), "the frames were not heard at the next tick");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

/// A rig with the talker gate in `mode` and a VAD that also hears quiet speech (hops louder than 500, about -36 dBFS),
/// so a TV-level voice can pause the reply as it would on a real line.
async fn talker_rig(mode: super::talker::GateMode, tts_frames: usize) -> Rig {
    let wf =
        Workflow { start: 0, nodes: vec![Node { name: "start".into(), prompt: "p".into(), allow_interrupt: true, ..Default::default() }] };
    rig_tuned(
        wf,
        tts_frames,
        |_| sse("Hello caller."),
        move |c| {
            c.talker_gate = Some(super::talker::TalkerGate { mode, offset_db: 12.0, floor_db: -38.0, ceiling_db: -22.0 });
            c.vad = Box::new(VoteDetector::new(Box::new(|h| h.iter().all(|s| s.abs() > 500))));
        },
    )
    .await
}

/// A frame of a constant amplitude (9000 ≈ -11 dBFS, the caller; 1500 ≈ -27 dBFS, a TV).
fn level_frame(a: i16) -> Frame {
    let mut f = SILENCE;
    for c in f.chunks_exact_mut(2) {
        c.copy_from_slice(&a.to_le_bytes());
    }
    f
}

/// `n` frames of amplitude `a`, one every 20 ms.
async fn speak(r: &Rig, a: i16, n: usize) {
    for _ in 0..n {
        r.inbound.send(level_frame(a)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_turn_said_while_the_agent_listens_teaches_the_callers_level() {
    let mut r = talker_rig(super::talker::GateMode::Shadow, 10).await;
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(5)).await, 10, "the opening plays");
    tokio::time::sleep(Duration::from_millis(200)).await; // the agent is listening
    speak(&r, 9000, 25).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"मुझे मदद चाहिए"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    let learned = s.talker_ref_db.expect("a turn said while the agent listened is learned");
    assert!((learned - -11.2).abs() < 2.0, "{learned}");
}

#[tokio::test]
async fn speech_over_the_agent_does_not_teach_the_callers_level() {
    let mut r = talker_rig(super::talker::GateMode::Shadow, 100).await; // 2 s of reply
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "the reply is playing");
    speak(&r, 9000, 25).await; // over the agent: pauses it
    tokio::time::sleep(Duration::from_millis(150)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"रुकिए एक मिनट"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.talker_ref_db, None, "speech over the agent may be someone else: it never teaches the level");
}

/// `vaani_talker_gate_total{at, verdict}` as rendered.
fn talker_count(at: &str, verdict: &str) -> f64 {
    let key = format!("vaani_talker_gate_total{{at=\"{at}\",verdict=\"{verdict}\"}} ");
    crate::metrics::render().lines().find_map(|l| l.strip_prefix(&key)?.trim().parse().ok()).unwrap_or(0.0)
}

/// A talker rig (3 s replies) whose caller has said one turn at 9000 (≈ -11 dBFS) while the agent listened, and whose
/// reply to it has started playing.
async fn learned_rig(mode: super::talker::GateMode) -> Rig {
    let mut r = talker_rig(mode, 150).await;
    assert_eq!(collect_tone(&mut r, 150, Duration::from_secs(10)).await, 150, "the opening plays in full");
    tokio::time::sleep(Duration::from_millis(200)).await;
    speak(&r, 9000, 25).await;
    // The transcript comes after the speech, as on a real line (Sarvam: ~0.7 s): sent at once, a slow runner can still be
    // hearing the turn's last frames when the reply starts, pause it on them and resume it 2 s later from its start.
    tokio::time::sleep(Duration::from_millis(300)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"मुझे मदद चाहिए"}}"#.into()).unwrap();
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "the reply to it is playing");
    // Clear of the caller's turn: an utterance is measured from 300 ms before its speech start.
    tokio::time::sleep(Duration::from_millis(400)).await;
    r
}

#[tokio::test]
async fn shadow_mode_logs_a_block_but_still_pauses() {
    let before = talker_count("pause", "block");
    let mut r = learned_rig(super::talker::GateMode::Shadow).await;
    speak_utterance(&r, 1500, 15).await; // a TV, 16 dB below the caller
    assert!(wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_secs(2)).await, "shadow changes nothing: it pauses");
    assert!(talker_count("pause", "block") > before, "vaani_talker_gate_total{{at=\"pause\",verdict=\"block\"}}");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

#[tokio::test]
async fn without_a_reference_the_verdict_is_no_ref() {
    let before = talker_count("pause", "no_ref");
    let mut r = talker_rig(super::talker::GateMode::Shadow, 100).await;
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "the opening is playing");
    speak_utterance(&r, 1500, 15).await;
    assert!(wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_secs(2)).await);
    assert!(talker_count("pause", "no_ref") > before, "no turn learned yet: no_ref");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

#[tokio::test]
async fn a_tv_level_voice_neither_pauses_nor_is_answered() {
    let mut r = learned_rig(super::talker::GateMode::On).await;
    let asked = r.llm_reqs.lock().unwrap().len();
    speak_utterance(&r, 1500, 15).await; // a TV, 16 dB below the caller
    assert!(!wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_millis(600)).await, "the reply plays on");
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"अगले दिन सुबह तक"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await; // past the reply's end
    assert_eq!(r.llm_reqs.lock().unwrap().len(), asked, "the TV's words are not answered");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.barge_ins, 0);
}

#[tokio::test]
async fn the_callers_own_interruption_still_cuts() {
    let mut r = learned_rig(super::talker::GateMode::On).await;
    speak_utterance(&r, 9000, 15).await;
    assert!(wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_secs(2)).await, "the caller pauses the reply");
    tokio::time::sleep(Duration::from_millis(150)).await; // past the post-cut silence
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"रुकिए मेरा एक सवाल है"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(r.tts.closed.load(SeqCst), 1, "cut");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.barge_ins, 1);
}

#[tokio::test]
async fn a_soft_interruption_within_the_offset_still_cuts() {
    let mut r = learned_rig(super::talker::GateMode::On).await;
    speak_utterance(&r, 2500, 15).await; // ≈ -22.4 dBFS: 11 dB below the caller, inside the 12 dB offset
    assert!(wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_secs(2)).await, "a soft caller still pauses it");
    tokio::time::sleep(Duration::from_millis(150)).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"रुकिए"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!(s.barge_ins, 1);
}

#[tokio::test]
async fn before_the_first_turn_the_gate_does_nothing() {
    let mut r = talker_rig(super::talker::GateMode::On, 100).await;
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "the opening is playing");
    speak_utterance(&r, 1500, 15).await;
    assert!(wait_for_pause(&mut r, Duration::from_millis(120), Duration::from_secs(2)).await, "no caller level yet: as today");
    r.cancel.cancel();
    let _ = r.done.await.unwrap();
}

#[tokio::test]
async fn a_held_tv_line_in_the_last_sentence_is_not_delivered() {
    let r = learned_rig(super::talker::GateMode::On).await; // its one-sentence reply is the last sentence
    let asked = r.llm_reqs.lock().unwrap().len();
    speak_utterance(&r, 1500, 15).await;
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"शादी की रस्म"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(2000)).await; // the reply ends; held speech would be delivered now
    assert_eq!(r.llm_reqs.lock().unwrap().len(), asked);
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert_eq!((s.held_speech, s.held_delivered), (0, 0), "a background line is neither held nor delivered");
}

/// One utterance as the real STT frames it: its speech-start signal, `n` frames of amplitude `a`, its speech-end signal
/// (Sarvam sends both with `vad_signals=true`; the talker gate measures the utterance between them).
async fn speak_utterance(r: &Rig, a: i16, n: usize) {
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"START_SPEECH"}}"#.into()).unwrap();
    speak(r, a, n).await;
    r.stt_tx.send(r#"{"type":"events","data":{"signal_type":"END_SPEECH"}}"#.into()).unwrap();
}

#[tokio::test]
async fn a_tv_line_over_the_end_of_a_reply_is_not_answered_when_its_transcript_comes_after() {
    // Sarvam's transcript lands ~0.7 s after the speech: a TV line that starts in the reply's last second arrives while
    // the agent is already listening. It began over the agent, so it is judged like one.
    let mut r = learned_rig(super::talker::GateMode::On).await; // ~0.5 s into a 3 s reply
    tokio::time::sleep(Duration::from_millis(1300)).await;
    speak_utterance(&r, 1500, 15).await; // starts ~1.2 s before the reply ends: clear of its last half second
    assert!(wait_for_pause(&mut r, Duration::from_millis(150), Duration::from_secs(3)).await, "the reply has ended");
    let asked = r.llm_reqs.lock().unwrap().len();
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"अगले दिन सुबह तक"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(r.llm_reqs.lock().unwrap().len(), asked, "a TV line that began over the agent is not answered");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert!(s.talker_ref_db.is_some_and(|d| d > -15.0), "nor learned as the caller's level: {:?}", s.talker_ref_db);
}

#[tokio::test]
async fn a_soft_answer_begun_in_the_replys_last_moment_is_answered() {
    // The caller starts answering as the agent says its last words, softly (phone held further away): the speech began
    // over the agent, but within its last half second, and its transcript lands once the reply has ended. An answer, not
    // a TV: dropping it left the agent silent while the caller waited to be answered (PR #3 review).
    let before = talker_count("tail", "block");
    let mut r = learned_rig(super::talker::GateMode::On).await; // 5 of the reply's 150 frames read
    // Read up to ~0.3 s before the reply's end (the agent may be up to 5 frames ahead of what is read).
    assert_eq!(collect_tone(&mut r, 150 - 5 - 15, Duration::from_secs(5)).await, 130);
    speak_utterance(&r, 1500, 15).await; // 16 dB below the caller: the level a TV would have
    assert!(wait_for_pause(&mut r, Duration::from_millis(150), Duration::from_secs(3)).await, "the reply has ended");
    let asked = r.llm_reqs.lock().unwrap().len();
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"हाँ सोमवार ठीक है"}}"#.into()).unwrap();
    let t = std::time::Instant::now();
    while r.llm_reqs.lock().unwrap().len() == asked {
        assert!(t.elapsed() < Duration::from_secs(2), "the answer was dropped");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(talker_count("tail", "block") > before, "counted apart: vaani_talker_gate_total{{at=\"tail\",verdict=\"block\"}}");
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert!(s.talker_ref_db.is_some_and(|d| d > -15.0), "begun over the agent: never learned as the caller's level: {:?}", s.talker_ref_db);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrowband_call_matches_a_wideband_one() {
    // NARROWBAND=asterisk,tts: 8 kHz on the AudioSocket and from the TTS, the same call inside (spec §8).
    let (wide, narrow) = tokio::join!(scripted_call(RigMedia::Receive), scripted_call(RigMedia::ReceiveNarrow));
    assert_eq!(wide.end_reason, narrow.end_reason);
    assert_eq!((wide.user_turns, wide.agent_replies, wide.barge_ins), (narrow.user_turns, narrow.agent_replies, narrow.barge_ins));
    assert_eq!(wide.nodes_visited, narrow.nodes_visited);
    let kinds = |s: &super::calllog::Summary| s.events.iter().map(|e| e.kind.clone()).collect::<Vec<_>>();
    assert_eq!(kinds(&wide), kinds(&narrow), "the same events in the same order");
    let offsets = |s: &super::calllog::Summary| {
        let t0 = s.events.iter().map(super::calllog::event_sort_time).min().unwrap_or(0);
        s.events.iter().map(|e| super::calllog::event_sort_time(e) - t0).collect::<Vec<_>>()
    };
    for (i, (a, b)) in offsets(&wide).iter().zip(offsets(&narrow)).enumerate() {
        assert!((a - b).abs() <= 40, "event {i} ({}) at {a} ms wideband, {b} ms narrowband", wide.events[i].kind);
    }
    let wav = narrow.recording.into_wav();
    assert_eq!(u32::from_le_bytes(wav[24..28].try_into().unwrap()), 16000, "the recording stays 16 kHz");
}

#[tokio::test]
async fn a_narrowband_caller_can_barge_in() {
    // The caller's speech crosses two resamplers (8 kHz on the wire, 16 kHz to the VAD) and still pauses, then cuts, the reply.
    let mut r = rig_media(200, true, "Hello caller.", RigMedia::ReceiveNarrow).await;
    assert!(collect_tone(&mut r, 5, Duration::from_secs(5)).await >= 5, "the opening plays");
    assert!(pause_by_talking(&mut r).await, "talking over the reply pauses it");
    r.stt_tx.send(r#"{"type":"data","data":{"transcript":"ruko ek minute"}}"#.into()).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    r.cancel.cancel();
    let (s, _) = r.done.await.unwrap();
    assert!(s.barge_ins >= 1, "the transcript confirmed the barge-in: {}", s.barge_ins);
}

// ------------------------------------------------------------------ AMD ---

use super::amd::{Amd, AmdLlm, AmdMode};

const ANNOUNCEMENT: &str = "आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है";
const VOICEMAIL_GREETING: &str = "कृपया बीप के बाद अपना संदेश रिकॉर्ड करें";
const DOUBTFUL: &str = "रवि अभी फ़ोन नहीं उठा सकते";

/// Whether an LLM request is the detector's classifier (its prompt), not a turn.
fn is_classifier(req: &serde_json::Value) -> bool {
    req["messages"][0]["content"].as_str().is_some_and(|c| c.contains("Decide who answered"))
}

fn classifier_requests(r: &Rig) -> usize {
    r.llm_reqs.lock().unwrap().iter().filter(|q| is_classifier(q)).count()
}

fn turn_requests(r: &Rig) -> usize {
    r.llm_reqs.lock().unwrap().iter().filter(|q| !is_classifier(q)).count()
}

fn amd(mode: AmdMode, act: bool, llm: Option<Duration>) -> Amd {
    Amd { mode, window: Duration::from_secs(12), act, llm: llm.map(|timeout| AmdLlm { timeout, prompt: None }) }
}

/// A greeting (no LLM request to start), an extraction on the node (to see it skipped), and the detector `a`. The
/// classifier answers `classifier`; a turn, "Ji, boliye." Returns once the greeting has played.
async fn amd_rig(a: Amd, classifier: &'static str) -> Rig {
    let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Namaste.".into(), extraction: extraction("name"), ..start_node() }] };
    let mut r = rig_tuned(
        wf,
        10,
        move |req| if is_classifier(req) { sse(&format!(r#"{{"answer": "{classifier}"}}"#)) } else { sse("Ji, boliye.") },
        move |c| c.amd = Some(a),
    )
    .await;
    // The greeting plays out first: what the callee says then is a turn of its own.
    assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(3)).await, 10, "the greeting plays");
    r
}

async fn ended(mut r: Rig) -> (super::calllog::Summary, super::extract::Finisher) {
    drain_until(&mut r, Duration::from_millis(300), |_| false).await;
    r.cancel.cancel();
    r.done.await.unwrap()
}

#[tokio::test]
async fn a_carrier_announcement_ends_the_call_with_no_llm_request_and_no_extraction() {
    let key = "vaani_amd_verdicts_total{stage=\"phrase\",kind=\"announcement\",acted=\"true\"} ";
    let count = || crate::metrics::render().lines().find_map(|l| l.strip_prefix(key)?.trim().parse::<f64>().ok()).unwrap_or(0.0);
    let before = count();
    let mut r = amd_rig(amd(AmdMode::On, true, None), "uncertain").await;
    say(&mut r, ANNOUNCEMENT).await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| r.hangups.load(SeqCst) == 1).await, "the announcement ends the call");
    assert_eq!(r.llm_reqs.lock().unwrap().len(), 0, "decided before the transcript became a turn");
    let (s, f) = ended(r).await;
    assert_eq!(s.end_reason, Some(super::calllog::CARRIER_ANNOUNCEMENT));
    let v = s.amd.unwrap();
    assert_eq!((v.stage, v.kind, v.acted), ("phrase", "announcement", true));
    assert!(f.last.is_none(), "no end-of-call extraction after a machine");
    assert!(count() > before, "counted: {key}");
}

#[tokio::test]
async fn a_voicemail_after_a_hello_ends_the_call_as_voicemail_detected() {
    let mut r = amd_rig(amd(AmdMode::On, true, None), "uncertain").await;
    say(&mut r, "Hello!").await;
    say(&mut r, VOICEMAIL_GREETING).await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| r.hangups.load(SeqCst) == 1).await, "the split greeting is caught");
    let (s, _) = ended(r).await;
    assert_eq!(s.end_reason, Some(super::calllog::VOICEMAIL));
    assert_eq!(s.amd.map(|v| (v.stage, v.kind)), Some(("phrase", "voicemail")));
}

#[tokio::test]
async fn a_menu_is_logged_and_the_call_goes_on() {
    let mut r = amd_rig(amd(AmdMode::On, true, None), "uncertain").await;
    say(&mut r, "हिंदी के लिए 2 दबाएं").await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| turn_requests(r) == 1).await, "the transcript becomes a turn");
    let (s, _) = ended(r).await;
    assert_eq!(s.end_reason, None);
    assert_eq!(s.amd.map(|v| (v.kind, v.acted)), Some(("ivr", false)));
}

#[tokio::test]
async fn shadow_or_the_toggle_off_only_logs_a_verdict() {
    for a in [amd(AmdMode::Shadow, true, None), amd(AmdMode::On, false, None)] {
        let mut r = amd_rig(a.clone(), "uncertain").await;
        say(&mut r, ANNOUNCEMENT).await;
        assert!(drain_until(&mut r, Duration::from_secs(2), |r| turn_requests(r) == 1).await, "{a:?}: answered as today");
        assert_eq!(r.hangups.load(SeqCst), 0, "{a:?}");
        let (s, f) = ended(r).await;
        assert_eq!(s.end_reason, None, "{a:?}");
        assert_eq!(s.amd.map(|v| (v.kind, v.acted)), Some(("announcement", false)), "{a:?}");
        assert!(f.last.is_some(), "{a:?}: the extraction still runs");
    }
}

#[tokio::test]
async fn a_phrase_after_the_window_is_not_classified() {
    let mut a = amd(AmdMode::On, true, None);
    a.window = Duration::from_millis(200);
    let mut r = amd_rig(a, "uncertain").await;
    drain_until(&mut r, Duration::from_millis(400), |_| false).await;
    say(&mut r, ANNOUNCEMENT).await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| turn_requests(r) == 1).await);
    let (s, _) = ended(r).await;
    assert_eq!((s.end_reason, s.amd), (None, None));
}

#[tokio::test]
async fn the_classifier_ends_a_call_it_judges_voicemail() {
    let mut r = amd_rig(amd(AmdMode::On, true, Some(Duration::from_secs(2))), "voicemail").await;
    say(&mut r, DOUBTFUL).await;
    assert!(drain_until(&mut r, Duration::from_secs(3), |r| r.hangups.load(SeqCst) == 1).await, "the classifier's verdict acts");
    assert_eq!(classifier_requests(&r), 1);
    let (s, _) = ended(r).await;
    assert_eq!(s.end_reason, Some(super::calllog::VOICEMAIL));
    assert_eq!(s.amd.map(|v| (v.stage, v.kind, v.acted)), Some(("llm", "voicemail", true)));
}

/// Uncertain, garbage, or no answer in time: the call goes on, and the person's turn is answered meanwhile (the
/// agent never waits for the classifier). Multi-threaded: the late classifier's mock sleeps on its own thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_doubtful_classifier_leaves_the_call_alone() {
    for (answer, late) in [("uncertain", false), ("machine", false), ("voicemail", true)] {
        let a = amd(AmdMode::On, true, Some(Duration::from_millis(300)));
        let wf = Workflow { start: 0, nodes: vec![Node { greeting: "Namaste.".into(), ..start_node() }] };
        let mut r = rig_tuned(
            wf,
            10,
            move |req| {
                if !is_classifier(req) {
                    return sse("Ji, boliye.");
                }
                if late {
                    std::thread::sleep(Duration::from_secs(1)); // past the 300 ms deadline
                }
                sse(&format!(r#"{{"answer": "{answer}"}}"#))
            },
            move |c| c.amd = Some(a),
        )
        .await;
        assert_eq!(collect_tone(&mut r, 10, Duration::from_secs(3)).await, 10, "the greeting plays");
        say(&mut r, DOUBTFUL).await;
        assert!(drain_until(&mut r, Duration::from_secs(2), |r| turn_requests(r) == 1).await, "{answer}: the turn is answered");
        drain_until(&mut r, Duration::from_millis(1200), |_| false).await; // the late answer has come and gone
        assert_eq!(r.hangups.load(SeqCst), 0, "{answer}");
        let (s, _) = ended(r).await;
        assert_eq!((s.end_reason, s.amd), (None, None), "{answer}");
    }
}

#[tokio::test]
async fn a_plain_hello_means_the_classifier_is_never_asked() {
    let mut r = amd_rig(amd(AmdMode::On, true, Some(Duration::from_secs(2))), "voicemail").await;
    say(&mut r, "हेलो").await;
    say(&mut r, DOUBTFUL).await;
    assert!(drain_until(&mut r, Duration::from_secs(2), |r| turn_requests(r) >= 1).await);
    assert_eq!(classifier_requests(&r), 0);
    let (s, _) = ended(r).await;
    assert_eq!(s.end_reason, None);
    assert_eq!(s.amd.map(|v| (v.stage, v.kind)), Some(("human_first", "human")));
}

#[tokio::test]
async fn the_classifier_is_asked_at_most_three_times_a_call() {
    let mut r = amd_rig(amd(AmdMode::On, true, Some(Duration::from_secs(2))), "uncertain").await;
    for _ in 0..5 {
        say(&mut r, DOUBTFUL).await;
        drain_until(&mut r, Duration::from_millis(200), |_| false).await;
    }
    assert_eq!(classifier_requests(&r), 3);
    let (s, _) = ended(r).await;
    assert_eq!(s.end_reason, None);
}
