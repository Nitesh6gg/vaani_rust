//! Dialed calls: unanswered, answered, dead air.

use super::*;

fn dial_request(
    run_id: i64,
    ring: Duration,
) -> (crate::ari::outbound::DialRequest, mpsc::UnboundedReceiver<crate::ari::outbound::Outcome>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let req = crate::ari::outbound::DialRequest {
        endpoint: "PJSIP/9876543210@carrier".into(),
        caller_id: "0739999".into(),
        called: "+919876543210".into(),
        ring_timeout: ring,
        workflow_id: 42,
        run_id,
        variables: serde_json::json!({"name": "Asha"}).as_object().cloned().unwrap(),
        done: Box::new(move |o| {
            let _ = tx.send(o);
        }),
    };
    (req, rx)
}

#[tokio::test]
async fn a_dialed_call_that_is_not_answered_reports_its_status_exactly_once() {
    use crate::ari::outbound::Outcome;
    let (ari_url, log, _ext) = mock_ari().await;
    let Some((store, _)) = Store::for_test("t_outbound_unanswered", "SELECT 1").await else {
        eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        return;
    };
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(Config::for_test("")), store);

    // Busy (17), rejected (21), anything else failed -- Dograh's mapping of the hangup cause.
    for (cause, status) in [(17, "busy"), (21, "rejected"), (38, "failed"), (19, "no-answer")] {
        let (req, mut done) = dial_request(77, Duration::from_secs(30));
        let id = mgr.dial(req).await.unwrap();
        let line = log.lock().unwrap().iter().rev().find(|l| l.contains(&id)).cloned().unwrap();
        assert!(line.starts_with("POST /ari/channels?endpoint=PJSIP%2F9876543210%40carrier"), "{line}");
        assert!(line.contains("appArgs=outbound%2C77") && line.contains("timeout=30") && line.contains("callerId=0739999"), "{line}");
        mgr.on_event(Event::ChannelDestroyed { channel: channel(&id), cause, cause_txt: "x".into() });
        mgr.on_event(Event::ChannelDestroyed { channel: channel(&id), cause: 16, cause_txt: "again".into() });
        assert_eq!(done.recv().await.unwrap(), Outcome::unanswered(status, cause));
        assert!(done.try_recv().is_err(), "Done is called exactly once");
        assert!(mgr.outbound.lock().unwrap().is_empty());
    }

    // Asterisk never reports: the watchdog gives up, hangs the channel up, and calls it unanswered.
    let (req, mut done) = dial_request(78, Duration::from_millis(50));
    let id = mgr.dial(req).await.unwrap();
    let out = tokio::time::timeout(Duration::from_secs(3), done.recv()).await.expect("the watchdog fires").unwrap();
    assert_eq!((out.connected, out.status), (false, "no-answer"));
    wait_for("the stuck channel hung up", || log.lock().unwrap().contains(&format!("DELETE /ari/channels/{id}"))).await;

    // A leg answered after we gave up on it is hung up, not left connected to nothing.
    mgr.on_event(Event::StasisStart { channel: channel(&id), args: vec!["outbound".into(), "78".into()] });
    wait_for("the orphan hung up", || log.lock().unwrap().iter().filter(|l| **l == format!("DELETE /ari/channels/{id}")).count() >= 2)
        .await;

    // Nothing was dialed (Asterisk refused): an error, and Done is never called.
    let dead = Manager::new(Ari::new("http://127.0.0.1:1/ari", "u", "p", "vaani"), Arc::new(Config::for_test("")), mgr.store.clone());
    let (req, mut done) = dial_request(79, Duration::from_secs(30));
    assert!(dead.dial(req).await.unwrap_err().to_string().contains("could not dial PJSIP/9876543210@carrier"));
    assert!(done.try_recv().is_err() && dead.outbound.lock().unwrap().is_empty());
}

/// A dialed call that IS answered follows the inbound path -- minus the answer, which already
/// happened -- with the campaign's workflow, the contact's variables and the run the dialer made.
#[tokio::test]
async fn an_answered_outbound_call_runs_the_agent_on_the_dialers_run() {
    use crate::ari::outbound::Outcome;
    use crate::dograh::campaign::{Campaign, QueuedRun};
    let _ = crate::ai::crypto_provider().install_default();
    let (tts_url, _tts) = mock_tts(10).await;
    let (stt_url, _stt_tx, _stt_audio, _) = mock_stt().await;
    let (llm_url, llm_reqs) = mock_llm(|_| sse("Namaste Asha.")).await;
    let (ari_url, log, mut ext_req) = mock_ari().await;
    let Some((store, db_url)) = Store::for_test(
        "t_outbound_answered",
        &format!(
            r#"{CAMPAIGN_SCHEMA}
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{{
              "llm": {{"provider":"speaches","base_url":"{llm_url}","api_key":"k","model":"m"}},
              "stt": {{"provider":"sarvam","api_key":"k"}}, "tts": {{"provider":"sarvam","api_key":"k"}}}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, is_current)
              VALUES (42, '{{"nodes":[{{"id":"1","type":"startCall","data":{{"name":"Start","prompt":"Greet {{{{name}}}} at {{{{called_number}}}}","is_start":true}}}}]}}', true);"#
        ),
    )
    .await
    else {
        eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        return;
    };
    let mut cfg = Config::for_test(&db_url);
    cfg.stt_ws_url = stt_url;
    cfg.tts_ws_url = tts_url;
    let check = store.clone();
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store.clone());

    // The dialer creates the run first, then dials.
    let campaign = Campaign { workflow_id: 42, ..Default::default() };
    let run = store.create_outbound_run(&campaign, &QueuedRun::default(), "+919876543210", "0739999").await.unwrap();
    let (req, mut done) = dial_request(run, Duration::from_secs(30));
    let id = mgr.dial(req).await.unwrap();

    // The callee answers: the channel enters Stasis with the "outbound" argument.
    mgr.on_event(Event::StasisStart { channel: channel(&id), args: vec!["outbound".into(), run.to_string()] });
    let ext = tokio::time::timeout(Duration::from_secs(5), ext_req.recv()).await.unwrap().unwrap();
    assert!(!log.lock().unwrap().iter().any(|l| l.ends_with("/answer")), "a dialed call is already answered: {:?}", log.lock().unwrap());

    let mut asterisk = TcpStream::connect(ext["external_host"].as_str().unwrap()).await.unwrap();
    let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
    audiosocket::write_frame(&mut asterisk, &mut scratch, 0x01, ext["data"].as_str().unwrap().as_bytes()).await.unwrap();
    mgr.on_event(Event::StasisStart { channel: channel(ext["channelId"].as_str().unwrap()), args: vec![] });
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
    let mut tone = 0;
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Ok(audiosocket::Inbound::Audio(f)) = audiosocket::read_frame(&mut rd, false).await {
            tone += usize::from(f[..2] == TONE.to_le_bytes());
            if tone >= 10 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(tone, 10, "the agent speaks on the dialed call");
    assert_eq!(
        llm_reqs.lock().unwrap()[0]["messages"][0]["content"],
        "Greet Asha at +919876543210",
        "the contact's variables and the dialed number"
    );

    // The dialer's run goes 'running' (not a second run).
    let db = check.db().await.unwrap();
    assert_eq!(db.query_one("SELECT state FROM workflow_runs WHERE id = $1", &[&run]).await.unwrap().get::<_, String>(0), "running");

    // Hangup: the call is over -> Done(connected); the agent completes the SAME run.
    mgr.on_event(Event::StasisEnd { channel: channel(&id) });
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), done.recv()).await.unwrap().unwrap(), Outcome::connected());
    wait_for("the run to complete", || mgr.calls.lock().unwrap().is_empty()).await;
    let mut row = None;
    for _ in 0..200 {
        let r = db
            .query_one(
                "SELECT is_completed, state, (SELECT count(*) FROM workflow_runs), initial_context::text FROM workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .unwrap();
        if r.get::<_, bool>(0) {
            row = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let row = row.expect("the dialer's run is completed by the agent");
    assert_eq!((row.get::<_, String>(1).as_str(), row.get::<_, i64>(2)), ("completed", 1));
    assert!(row.get::<_, String>(3).contains("\"called_number\":\"+919876543210\""), "the dialer's initial context survives");
}

/// A dialed call that was dead air (not one sound from the callee) reports its end reason with the outcome, for
/// the dialer to retry the contact. The outcome waits for the agent's summary: the hangup's StasisEnd usually comes
/// before the agent has returned.
#[tokio::test]
async fn a_dead_air_outbound_call_reports_its_end_reason() {
    let out = agent_ended_outbound("t_outbound_dead_air", "{}", |c| c.no_caller_audio = Duration::from_millis(300), None).await;
    let Some(out) = out else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
    assert_eq!(out, crate::ari::outbound::Outcome { status: "no_caller_audio", ..crate::ari::outbound::Outcome::connected() });
}

/// AMD on, and the workflow's Dograh "Voicemail Detection" on: a carrier's announcement ends the call, reported with
/// its status for the dialer to retry as unanswered.
#[tokio::test]
async fn a_carrier_announcement_on_an_outbound_call_reports_its_status() {
    use crate::agent::amd::{Amd, AmdMode};
    let amd = Amd { mode: AmdMode::On, window: Duration::from_secs(12), act: false, llm: None };
    let out = agent_ended_outbound(
        "t_outbound_amd",
        r#"{"voicemail_detection": {"enabled": true}}"#,
        move |c| {
            c.no_caller_audio = Duration::ZERO;
            c.amd = Some(amd);
        },
        Some("आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है"),
    )
    .await;
    let Some(out) = out else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
    assert_eq!(out, crate::ari::outbound::Outcome { status: "carrier_announcement", ..crate::ari::outbound::Outcome::connected() });
}

/// Dials workflow 42 (Dograh settings `wf_config`) through the mock Asterisk, feeds the callee's digital silence and,
/// once the agent has spoken, the transcript `say`; returns the outcome once the agent has hung up. `None` without
/// DOGRAH_TEST_DB_URL.
async fn agent_ended_outbound(
    schema: &str,
    wf_config: &str,
    tweak: impl FnOnce(&mut Config),
    say: Option<&str>,
) -> Option<crate::ari::outbound::Outcome> {
    use crate::dograh::campaign::{Campaign, QueuedRun};
    let _ = crate::ai::crypto_provider().install_default();
    let (tts_url, _tts) = mock_tts(10).await;
    let (stt_url, stt_tx, _stt_audio, _) = mock_stt().await;
    let (llm_url, llm_reqs) = mock_llm(|_| sse("Namaste.")).await;
    let (ari_url, log, mut ext_req) = mock_ari().await;
    let (store, db_url) = Store::for_test(
        schema,
        &format!(
            r#"{CAMPAIGN_SCHEMA}
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{{
              "llm": {{"provider":"speaches","base_url":"{llm_url}","api_key":"k","model":"m"}},
              "stt": {{"provider":"sarvam","api_key":"k"}}, "tts": {{"provider":"sarvam","api_key":"k"}}}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, workflow_configurations, is_current)
              VALUES (42, '{{"nodes":[{{"id":"1","type":"startCall","data":{{"name":"Start","prompt":"Greet","is_start":true}}}}]}}', '{wf_config}', true);"#
        ),
    )
    .await?;
    let mut cfg = Config::for_test(&db_url);
    cfg.stt_ws_url = stt_url;
    cfg.tts_ws_url = tts_url;
    tweak(&mut cfg);
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store.clone());
    let run = store
        .create_outbound_run(&Campaign { workflow_id: 42, ..Default::default() }, &QueuedRun::default(), "+919876543210", "0739999")
        .await
        .unwrap();
    let (req, mut done) = dial_request(run, Duration::from_secs(30));
    let id = mgr.dial(req).await.unwrap();
    mgr.on_event(Event::StasisStart { channel: channel(&id), args: vec!["outbound".into(), run.to_string()] });
    let ext = tokio::time::timeout(Duration::from_secs(5), ext_req.recv()).await.unwrap().unwrap();
    let mut asterisk = TcpStream::connect(ext["external_host"].as_str().unwrap()).await.unwrap();
    let mut scratch = [0u8; audiosocket::HEADER_SIZE + FRAME_SIZE];
    audiosocket::write_frame(&mut asterisk, &mut scratch, 0x01, ext["data"].as_str().unwrap().as_bytes()).await.unwrap();
    mgr.on_event(Event::StasisStart { channel: channel(ext["channelId"].as_str().unwrap()), args: vec![] });
    // Digital silence, as Asterisk sends when the callee's audio never reaches it.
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
    tokio::spawn(async move { while audiosocket::read_frame(&mut rd, false).await.is_ok() {} });
    if let Some(text) = say {
        wait_for("the agent's first reply", || !llm_reqs.lock().unwrap().is_empty()).await;
        stt_tx.send(format!(r#"{{"type":"data","data":{{"transcript":"{text}"}}}}"#)).unwrap();
    }
    wait_for("the agent's hangup", || logged(&log, &format!("DELETE /ari/channels/{id}"))).await;
    mgr.on_event(Event::StasisEnd { channel: channel(&id) });
    Some(tokio::time::timeout(Duration::from_secs(5), done.recv()).await.unwrap().unwrap())
}
