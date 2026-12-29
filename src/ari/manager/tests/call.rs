//! A whole call, StasisStart to agent audio to teardown.

use super::*;

#[tokio::test]
async fn a_narrowband_call_asks_for_slin_and_carries_8khz_both_ways() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (tts_url, _tts) = mock_tts(10).await;
    let (stt_url, _stt_tx, stt_audio, _) = mock_stt().await;
    let (llm_url, _) = mock_llm(|_| sse("Namaste, how can I help?")).await;
    let (ari_url, _, mut ext_req) = mock_ari().await;
    let Some((store, db_url)) = Store::for_test("t_manager_narrow", &workflow_sql(&llm_url)).await else {
        eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        return;
    };
    let mut cfg = Config::for_test(&db_url);
    cfg.ari_url = ari_url.clone();
    cfg.stt_ws_url = stt_url;
    cfg.tts_ws_url = tts_url;
    cfg.narrowband.asterisk = true;
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store);
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let run = tokio::spawn(mgr.clone().run(ev_rx, cancel.clone()));

    ev_tx.send(Event::StasisStart { channel: channel("caller-n"), args: vec![] }).unwrap();
    let ext = tokio::time::timeout(Duration::from_secs(5), ext_req.recv()).await.unwrap().unwrap();
    assert_eq!(ext["format"], "slin", "8 kHz slin asked of Asterisk");
    let mut asterisk = TcpStream::connect(ext["external_host"].as_str().unwrap()).await.unwrap();
    let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
    audiosocket::write_frame(&mut asterisk, &mut scratch, 0x01, ext["data"].as_str().unwrap().as_bytes()).await.unwrap();
    ev_tx.send(Event::StasisStart { channel: channel(ext["channelId"].as_str().unwrap()), args: vec![] }).unwrap();
    let (mut rd, mut wr) = asterisk.into_split();
    tokio::spawn(async move {
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
        let mut tick = media_call::new_ticker();
        loop {
            tick.tick().await;
            if audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN, &[0u8; 320]).await.is_err() {
                break;
            }
        }
    });

    // The agent's tone (a constant TONE at 16 kHz) arrives as 8 kHz frames: kind 0x10, 320 bytes, about TONE once settled.
    let mut tone = 0;
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Ok(frame) = audiosocket::read_frame(&mut rd, true).await {
            let audiosocket::Inbound::Audio8(f) = frame else { panic!("not an 8 kHz frame: {frame:?}") };
            if (i16::from_le_bytes([f[160], f[161]]) - TONE).abs() < 50 {
                tone += 1;
            }
            if tone >= 5 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(tone, 5, "the agent's reply plays over 8 kHz AudioSocket");
    assert!(stt_audio.load(SeqCst) > 0, "the 8 kHz caller audio reaches the STT");

    ev_tx.send(Event::StasisEnd { channel: channel("caller-n") }).unwrap();
    ev_tx.send(Event::StasisEnd { channel: channel(ext["channelId"].as_str().unwrap()) }).unwrap();
    wait_for("the port to be freed", || mgr.ports.in_use() == 0).await;
    cancel.cancel();
    let _ = run.await;
}

#[tokio::test]
async fn a_call_from_stasis_start_to_agent_audio_to_teardown() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let (tts_url, _tts) = mock_tts(10).await;
    let (stt_url, _stt_tx, stt_audio, _) = mock_stt().await;
    let (llm_url, llm_reqs) = mock_llm(|_| sse("Namaste, how can I help?")).await;
    let (ari_url, ari_log, mut ext_req) = mock_ari().await;
    let (minio_addr, minio_puts) = mock_minio().await;

    let Some((store, db_url)) = Store::for_test("t_manager", &workflow_sql(&llm_url)).await else {
        eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        return;
    };

    let mut cfg = Config::for_test(&db_url);
    cfg.ari_url = ari_url.clone();
    cfg.stt_ws_url = stt_url;
    cfg.tts_ws_url = tts_url;
    cfg.minio_endpoint = minio_addr;
    cfg.minio_access_key = "a".into();
    cfg.minio_secret_key = "b".into();
    let check_store = store.clone();
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store);
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let run = tokio::spawn(mgr.clone().run(ev_rx, cancel.clone()));

    // 1. The caller arrives: answered, and a media port is bound and listening.
    let mut caller = channel("caller-1");
    caller.caller = Some(crate::ari::Number { number: "98765".into() });
    ev_tx.send(Event::StasisStart { channel: caller, args: vec![] }).unwrap();
    let ext = tokio::time::timeout(Duration::from_secs(5), ext_req.recv()).await.unwrap().unwrap();
    assert_eq!(
        (ext["encapsulation"].as_str(), ext["transport"].as_str(), ext["connection_type"].as_str()),
        (Some("audiosocket"), Some("tcp"), Some("client"))
    );
    assert_eq!(ext["format"], "slin16");
    assert!(ext["data"].as_str().is_some_and(|u| u.len() == 36), "the audiosocket uuid");
    assert_eq!(mgr.ports.in_use(), 1);

    // 2. Playing Asterisk: connect to external_host. It was bound BEFORE the
    //    externalMedia request returned, so this can't be refused (invariant #9).
    let mut asterisk = TcpStream::connect(ext["external_host"].as_str().unwrap()).await.unwrap();
    let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
    audiosocket::write_frame(&mut asterisk, &mut scratch, 0x01, ext["data"].as_str().unwrap().as_bytes()).await.unwrap();

    // 3. The externalMedia leg enters Stasis: the bridge is built, the agent starts.
    ev_tx.send(Event::StasisStart { channel: channel(ext["channelId"].as_str().unwrap()), args: vec![] }).unwrap();
    let (mut rd, mut wr) = asterisk.into_split();
    tokio::spawn(async move {
        let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
        let mut tick = media_call::new_ticker();
        loop {
            tick.tick().await;
            if audiosocket::write_frame(&mut wr, &mut scratch, audiosocket::KIND_SLIN16, &[0u8; FRAME_SIZE]).await.is_err() {
                break;
            }
        }
    });

    // 4. The agent speaks: tone frames arrive on the AudioSocket.
    let mut tone = 0;
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Ok(audiosocket::Inbound::Audio(f)) = audiosocket::read_frame(&mut rd, false).await {
            if f[..2] == TONE.to_le_bytes() {
                tone += 1;
            }
            if tone >= 10 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(tone, 10, "the agent's reply plays over AudioSocket");
    assert!(stt_audio.load(SeqCst) > 0, "caller audio reaches the STT");
    assert!(metrics::render().contains("vaani_calls_started_total{direction=\"inbound\"} "), "counted when bridged");
    let req = llm_reqs.lock().unwrap()[0].clone();
    assert_eq!(req["messages"][0]["content"], "Greet 98765", "Dograh's prompt, variables filled");
    assert!(metrics::CALLS_ACTIVE.load(SeqCst) >= 1);

    // 5. Hangup: everything is released exactly once.
    ev_tx.send(Event::StasisEnd { channel: channel("caller-1") }).unwrap();
    ev_tx.send(Event::StasisEnd { channel: channel(ext["channelId"].as_str().unwrap()) }).unwrap(); // the other leg's StasisEnd
    wait_for("the port to be freed", || mgr.ports.in_use() == 0).await;
    wait_for("ARI cleanup", || {
        let l = ari_log.lock().unwrap();
        l.iter().any(|x| x.starts_with("DELETE /ari/bridges/")) && l.iter().any(|x| x == "DELETE /ari/channels/caller-1")
    })
    .await;
    let l = ari_log.lock().unwrap().clone();
    assert!(l.contains(&"POST /ari/channels/caller-1/answer".to_string()), "{l:?}");
    assert_eq!(l.iter().filter(|x| x.starts_with("DELETE /ari/bridges/")).count(), 1, "bridge deleted once: {l:?}");
    assert!(mgr.calls.lock().unwrap().is_empty());

    // 6. The call is in Dograh's history: completed, with its conversation,
    //    disposition, usage, and the recording and transcript uploaded.
    let db = check_store.db().await.unwrap();
    let mut row = None;
    for _ in 0..200 {
        row = db.query_opt("SELECT id, is_completed, state, recording_url, transcript_url, gathered_context::text, logs::text, usage_info::text, cost_info::text FROM workflow_runs", &[]).await.unwrap();
        if row.as_ref().is_some_and(|r| r.get::<_, Option<String>>(4).is_some()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let row = row.expect("a workflow_runs row");
    let run_id: i64 = row.get(0);
    assert_eq!((row.get::<_, bool>(1), row.get::<_, String>(2).as_str()), (true, "completed"));
    assert_eq!(row.get::<_, String>(3), format!("recordings/{run_id}.wav"));
    let gathered: serde_json::Value = serde_json::from_str(&row.get::<_, String>(5)).unwrap();
    assert_eq!(gathered["call_id"], "caller-1");
    assert_eq!((gathered["call_disposition"].as_str(), gathered["mapped_call_disposition"].as_str()), (Some("user_hangup"), Some("HU")));
    assert_eq!(gathered["nodes_visited"], serde_json::json!(["Start"]));
    let logs: serde_json::Value = serde_json::from_str(&row.get::<_, String>(6)).unwrap();
    let kinds: Vec<_> =
        logs["realtime_feedback_events"].as_array().unwrap().iter().map(|e| e["type"].as_str().unwrap().to_string()).collect();
    assert!(kinds.contains(&"rtf-node-transition".to_string()) && kinds.contains(&"rtf-bot-text".to_string()), "{kinds:?}");
    let usage: serde_json::Value = serde_json::from_str(&row.get::<_, String>(7)).unwrap();
    assert!(usage["tts"].as_object().unwrap().values().next().unwrap().as_u64().unwrap() >= 24, "TTS characters of the greeting: {usage}");
    assert!(usage["call_duration_seconds"].as_i64().unwrap() >= 0);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.get::<_, String>(8)).unwrap()["call_duration_seconds"],
        usage["call_duration_seconds"]
    );
    // Priced like Dograh's own cost job: cost_info, and the organization's usage cycle.
    let mut cost_row = None;
    for _ in 0..200 {
        let r = db.query_one("SELECT cost_info::text, usage_info::text FROM workflow_runs WHERE id = $1", &[&run_id]).await.unwrap();
        if r.get::<_, String>(0).contains("cost_breakdown") {
            cost_row = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let cost_row = cost_row.expect("cost_info with a cost_breakdown");
    let cost: serde_json::Value = serde_json::from_str(&cost_row.get::<_, String>(0)).unwrap();
    let usage: serde_json::Value = serde_json::from_str(&cost_row.get::<_, String>(1)).unwrap();
    assert_eq!(usage["llm"]["LLM|||gpt-4.1"]["prompt_tokens"], 100);
    // 100 prompt tokens * $2/M + 20 completion * $8/M
    assert!((cost["cost_breakdown"]["llm_cost"].as_f64().unwrap() - 0.00036).abs() < 1e-9, "{cost}");
    assert!(cost["cost_breakdown"]["tts_cost"].as_f64().unwrap() > 0.0);
    let secs = cost["call_duration_seconds"].as_i64().unwrap();
    assert!((cost["charge_usd"].as_f64().unwrap() - secs as f64 * 0.001).abs() < 1e-9, "{cost}");
    // The usage cycle is charged in its own statement, a moment after cost_info: poll for it.
    let mut cyc = None;
    for _ in 0..200 {
        let r = db
            .query_one("SELECT total_duration_seconds, used_amount_usd, used_dograh_tokens FROM organization_usage_cycles", &[])
            .await
            .unwrap();
        let charged = r.get::<_, f64>(2) > 0.0;
        cyc = Some(r);
        if charged {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let cyc = cyc.unwrap();
    assert_eq!(cyc.get::<_, i64>(0), secs);
    assert!((cyc.get::<_, f64>(1) - (1.0 + secs as f64 * 0.001)).abs() < 1e-9);
    assert!(cyc.get::<_, f64>(2) > 0.0, "Dograh tokens were charged");
    let puts = minio_puts.lock().unwrap().clone();
    let wav = puts.iter().find(|(p, _)| p == &format!("/voice-audio/recordings/{run_id}.wav")).expect("the recording upload");
    assert_eq!(&wav.1[..4], b"RIFF");
    assert!(wav.1.len() > 44 + FRAME_SIZE * 10, "the recording holds the call's audio");
    let transcript = puts.iter().find(|(p, _)| p == &format!("/voice-audio/transcripts/{run_id}.txt")).expect("the transcript upload");
    assert!(String::from_utf8_lossy(&transcript.1).contains("Agent: Namaste, how can I help?"));

    cancel.cancel();
    run.await.unwrap();
}

/// A bridged call's length, from staging to teardown, goes to `vaani_call_duration_seconds`; one never bridged doesn't.
#[tokio::test]
async fn a_bridged_calls_duration_is_observed_at_teardown() {
    let Some((mgr, _log)) = guard_mgr("t_mgr_duration", |_| {}).await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
    let before = metrics::CALL_DURATION_SECONDS.count();

    let never_bridged = bare_call("n", "n-ext");
    mgr.calls.lock().unwrap().extend([("n".to_string(), never_bridged.clone()), ("n-ext".to_string(), never_bridged.clone())]);
    mgr.teardown(&never_bridged);
    assert_eq!(metrics::CALL_DURATION_SECONDS.count(), before, "a call that never reached the bridge isn't an answered call");

    let bridged = bare_call("b", "b-ext");
    bridged.res.lock().unwrap().counted_active = true;
    metrics::CALLS_ACTIVE.fetch_add(1, Relaxed);
    mgr.calls.lock().unwrap().extend([("b".to_string(), bridged.clone()), ("b-ext".to_string(), bridged.clone())]);
    mgr.teardown(&bridged);
    assert!(metrics::CALL_DURATION_SECONDS.count() > before);
}

#[tokio::test]
async fn the_bridge_raises_dtmf_events_only_with_ari_dtmf() {
    let (url, log, _) = mock_ari().await;
    let ari = Ari::new(&url, "u", "p", "vaani");
    ari.create_bridge("br-plain", false).await.unwrap();
    ari.create_bridge("br-keys", true).await.unwrap();
    assert!(logged(&log, "type=mixing&bridgeId=br-plain"), "{:?}", log.lock().unwrap());
    assert!(logged(&log, "type=mixing,dtmf_events&bridgeId=br-keys"), "{:?}", log.lock().unwrap());
}

#[tokio::test]
async fn a_key_on_the_callers_channel_is_logged_and_others_are_ignored() {
    let Some((mgr, _)) = guard_mgr("t_ari_dtmf", |_| {}).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    crate::testkit::logs::install();
    let call = bare_call("cap-ari-dtmf", "cap-ari-dtmf-ext");
    {
        let mut calls = mgr.calls.lock().unwrap();
        calls.insert(call.info.id.clone(), call.clone());
        calls.insert(call.external_id.clone(), call.clone());
    }
    let key = |ch: &str, digit: char| Event::ChannelDtmfReceived { channel: channel(ch), digit, duration_ms: 100 };
    mgr.on_event(key("cap-ari-dtmf", '7'));
    mgr.on_event(key("cap-ari-dtmf-ext", '8')); // our externalMedia leg: not the caller's key
    mgr.on_event(key("cap-ari-nobody", '9')); // no call
    let keys: Vec<_> =
        crate::testkit::logs::of("cap-ari-dtmf").into_iter().filter(|l| l.get("event").map(String::as_str) == Some("dtmf.key")).collect();
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!((keys[0]["digit"].as_str(), keys[0]["source"].as_str()), ("7", "ari"));
}
