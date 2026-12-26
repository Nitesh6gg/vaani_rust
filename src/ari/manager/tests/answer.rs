//! Answering: refused while overloaded or past the answer wait, answered only once ready, the setup timer.

use super::*;

/// `guard_mgr` with a workflow in the database and a mock STT, so an inbound caller can get ready (and be answered).
async fn ready_mgr(schema: &str, tweak: impl FnOnce(&mut Config)) -> Option<(Arc<Manager>, Arc<Mutex<Vec<String>>>)> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (stt_url, _stt_audio) = mock_stt_multi().await;
    let (llm_url, _) = mock_llm(|_| sse("hi")).await;
    let (ari_url, log, _ext) = mock_ari().await;
    let (store, db_url) = Store::for_test(schema, &workflow_sql(&llm_url)).await?;
    let mut cfg = Config::for_test(&db_url);
    cfg.stt_ws_url = stt_url;
    tweak(&mut cfg);
    Some((Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store), log))
}

#[tokio::test]
async fn a_new_caller_is_refused_before_it_is_answered_while_overloaded() {
    let Some((mgr, log)) = guard_mgr("t_mgr_overloaded", |_| {}).await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
    mgr.set_overloaded(Arc::new(|| true));

    mgr.on_event(Event::StasisStart { channel: channel("caller-9"), args: vec![] });

    wait_for("the hangup", || logged(&log, "DELETE /ari/channels/caller-9?reason=congestion")).await;
    assert!(!logged(&log, "/answer"), "never answered: {:?}", log.lock().unwrap());
    assert!(mgr.calls.lock().unwrap().is_empty());
    assert_eq!(mgr.ports.in_use(), 0, "nothing was allocated for it");
}

/// A caller rings until the agent is ready (workflow loaded, STT handshake done); only then is it answered.
#[tokio::test]
async fn a_caller_is_answered_only_once_the_agent_is_ready() {
    let slow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stt_url = format!("ws://{}/ws", slow.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (s, _) = slow.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(700)).await; // the Sarvam handshake is slow
            tokio::spawn(async move {
                let _ws = tokio_tungstenite::accept_async(s).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
        }
    });
    let Some((mgr, log)) = ready_mgr("t_mgr_ready_first", |c| c.stt_ws_url = stt_url).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };

    mgr.on_event(Event::StasisStart { channel: channel("caller-1"), args: vec![] });

    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(!logged(&log, "/answer"), "still ringing while the STT connects: {:?}", log.lock().unwrap());
    assert_eq!(mgr.ports.in_use(), 0, "and nothing is staged yet");
    wait_for("the answer", || logged(&log, "POST /ari/channels/caller-1/answer")).await;
    wait_for("externalMedia", || logged(&log, "/channels/externalMedia")).await;
    assert!(mgr.calls.lock().unwrap().get("caller-1").unwrap().res.lock().unwrap().prepared.is_some(), "run_media takes it from here");
}

/// A burst that cannot get its turn at Asterisk within the answer wait is refused as congestion, never answered.
#[tokio::test]
async fn a_caller_who_waits_too_long_is_refused_without_being_answered() {
    let Some((mgr, log)) = ready_mgr("t_mgr_answer_wait", |c| c.answer_wait = Duration::from_millis(400)).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    let _all_turns = mgr.setup_sem.clone().acquire_many_owned(mgr.cfg.setup_concurrency as u32).await.unwrap(); // Asterisk is saturated

    mgr.on_event(Event::StasisStart { channel: channel("caller-1"), args: vec![] });

    wait_for("the refusal", || logged(&log, "DELETE /ari/channels/caller-1?reason=congestion")).await;
    assert!(!logged(&log, "/answer"), "never answered: {:?}", log.lock().unwrap());
    assert!(!logged(&log, "externalMedia"));
    assert!(mgr.calls.lock().unwrap().is_empty());
    assert_eq!(mgr.ports.in_use(), 0);
}

/// The media channel's setup clock starts at the answer, not while the caller rings: a caller who waited for the agent
/// still gets the whole `SETUP_TIMEOUT_SECONDS` for its media channel to arrive.
#[tokio::test]
async fn the_setup_timer_starts_at_the_answer_not_while_ringing() {
    let slow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stt_url = format!("ws://{}/ws", slow.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (s, _) = slow.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(700)).await; // the agent takes 0.7 s to be ready
            tokio::spawn(async move {
                let _ws = tokio_tungstenite::accept_async(s).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
        }
    });
    let Some((mgr, log)) = ready_mgr("t_mgr_timer_at_answer", |c| {
        c.stt_ws_url = stt_url;
        c.setup_timeout = Duration::from_millis(1000);
    })
    .await
    else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    mgr.on_event(Event::StasisStart { channel: channel("caller-1"), args: vec![] });
    wait_for("the answer", || logged(&log, "/answer")).await;
    let answered = std::time::Instant::now();
    wait_for("the setup timeout hangup", || logged(&log, "DELETE /ari/channels/caller-1")).await;
    assert!(
        answered.elapsed() >= Duration::from_millis(900),
        "the media channel got its full second after the answer, not what was left after ringing: {:?}",
        answered.elapsed()
    );
}

/// An answered call whose externalMedia channel never enters Stasis is hung up, its port freed.
#[tokio::test]
async fn setup_times_out_when_the_media_channel_never_arrives() {
    let Some((mgr, log)) = ready_mgr("t_mgr_setup_timeout", |c| c.setup_timeout = Duration::from_millis(600)).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    mgr.on_event(Event::StasisStart { channel: channel("caller-1"), args: vec![] });
    wait_for("externalMedia requested", || logged(&log, "/channels/externalMedia")).await;
    assert_eq!(mgr.setting_up(), 1);
    assert_eq!(mgr.ports.in_use(), 1);

    wait_for("the caller is hung up", || logged(&log, "DELETE /ari/channels/caller-1")).await;
    wait_for("and the media channel", || logged(&log, "DELETE /ari/channels/vaani-ext-")).await;
    assert_eq!(mgr.setting_up(), 0);
    assert_eq!(mgr.ports.in_use(), 0, "the port is free again");
}

#[tokio::test]
async fn the_media_channel_arriving_stops_the_setup_timer() {
    let Some((mgr, log)) = ready_mgr("t_mgr_setup_arrived", |c| c.setup_timeout = Duration::from_millis(600)).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    mgr.on_event(Event::StasisStart { channel: channel("caller-1"), args: vec![] });
    wait_for("externalMedia requested", || logged(&log, "/channels/externalMedia")).await;
    let call = mgr.calls.lock().unwrap().get("caller-1").cloned().expect("staged");
    assert!(!call.arrived.is_cancelled());

    mgr.on_event(Event::StasisStart { channel: channel(&call.external_id), args: vec![] });
    assert!(call.arrived.is_cancelled(), "the timer no longer waits for it");
}

/// A media channel whose call is already gone is hung up, not taken for a new caller.
#[tokio::test]
async fn a_stray_media_channel_is_hung_up() {
    let Some((mgr, log)) = guard_mgr("t_mgr_stray", |_| {}).await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
    let stray = Channel { id: "ext-9".into(), name: "AudioSocket/192.168.36.19:20101-x".into(), ..Default::default() };

    mgr.on_event(Event::StasisStart { channel: stray, args: vec![] });

    wait_for("the hangup", || logged(&log, "DELETE /ari/channels/ext-9")).await;
    assert!(!logged(&log, "/answer"), "not a new caller");
    assert_eq!(mgr.ports.in_use(), 0);
    assert!(mgr.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn setting_up_counts_staged_calls_once_until_they_are_bridged() {
    let Some((mgr, _log)) = guard_mgr("t_mgr_setting_up", |_| {}).await else {
        return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
    };
    let (a, b) = (bare_call("a", "a-ext"), bare_call("b", "b-ext"));
    mgr.calls.lock().unwrap().extend([
        ("a".to_string(), a.clone()),
        ("a-ext".to_string(), a.clone()),
        ("b".to_string(), b.clone()),
        ("b-ext".to_string(), b.clone()),
    ]);
    assert_eq!(mgr.setting_up(), 2, "each call once, though it is in the map under both channel ids");

    a.res.lock().unwrap().counted_active = true; // bridged
    assert_eq!(mgr.setting_up(), 1);
    b.res.lock().unwrap().ended = true;
    assert_eq!(mgr.setting_up(), 0);
    assert!(mgr.tracks("a-ext") && !mgr.tracks("nobody"));
}
