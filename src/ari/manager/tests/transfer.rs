//! Transfer to a person.

use super::*;

/// The `channelId=` the originate request carried.
async fn originated_channel(log: &Arc<Mutex<Vec<String>>>, endpoint: &str) -> String {
    for _ in 0..200 {
        let line = log.lock().unwrap().iter().find(|l| l.starts_with("POST /ari/channels?endpoint=") && l.contains(endpoint)).cloned();
        if let Some(l) = line {
            return l.split("channelId=").nth(1).unwrap().split('&').next().unwrap().to_string();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no originate for {endpoint}");
}

#[tokio::test]
async fn a_transfer_swaps_the_destination_into_the_bridge_and_failures_are_reported() {
    let (ari_url, log, _ext) = mock_ari().await;
    let Some((store, _)) = Store::for_test("t_transfer", "SELECT 1").await else {
        eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        return;
    };
    let mgr = Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(Config::for_test("")), store);

    // The destination answers: it enters Stasis with the "transfer" argument.
    let call = bare_call("caller-1", "ext-1");
    mgr.calls.lock().unwrap().extend([("caller-1".to_string(), call.clone()), ("ext-1".to_string(), call.clone())]);
    let (m, c) = (mgr.clone(), call.clone());
    let dialing = tokio::spawn(async move { m.transfer(&c, "PJSIP/100@pbx", Duration::from_secs(5)).await });
    let dest = originated_channel(&log, "PJSIP%2F100%40pbx").await;
    assert!(
        log.lock().unwrap().iter().any(|l| l.contains("appArgs=transfer%2Ccaller-1") && l.contains("timeout=5")),
        "{:?}",
        log.lock().unwrap()
    );
    mgr.on_event(Event::StasisStart { channel: channel(&dest), args: vec!["transfer".into(), "caller-1".into()] });
    let connect = dialing.await.unwrap().expect("answered");
    assert!(!call.media_cancel.is_cancelled(), "the agent keeps the call until the handover");

    connect().await.unwrap();
    let l = log.lock().unwrap().clone();
    let pos = |needle: &str| l.iter().position(|x| x.contains(needle)).unwrap_or_else(|| panic!("{needle} missing from {l:?}"));
    assert!(
        pos(&format!("/bridges/br1/addChannel?channel={dest}")) < pos("/bridges/br1/removeChannel?channel=ext-1"),
        "destination added BEFORE the agent leaves: {l:?}"
    );
    assert!(l.contains(&"DELETE /ari/channels/ext-1".to_string()));
    assert!(call.media_cancel.is_cancelled() && !call.cancel.is_cancelled(), "the agent stops; the call goes on");
    {
        let calls = mgr.calls.lock().unwrap();
        assert!(calls.contains_key(&dest) && !calls.contains_key("ext-1"), "the agent leg's StasisEnd no longer ends the call");
    }
    // Either side hanging up now ends everything.
    mgr.on_event(Event::StasisEnd { channel: channel(&dest) });
    wait_for("teardown", || {
        let l = log.lock().unwrap();
        l.contains(&"DELETE /ari/bridges/br1".to_string())
            && l.contains(&"DELETE /ari/channels/caller-1".to_string())
            && l.iter().filter(|x| x.ends_with(&format!("/channels/{dest}"))).count() >= 1
    })
    .await;
    assert!(call.cancel.is_cancelled() && mgr.calls.lock().unwrap().is_empty());

    // The destination is busy: reported with Asterisk's cause, and nothing was swapped.
    let call2 = bare_call("caller-2", "ext-2");
    let (m, c) = (mgr.clone(), call2.clone());
    let dialing = tokio::spawn(async move { m.transfer(&c, "PJSIP/200@pbx", Duration::from_secs(5)).await });
    let dest2 = originated_channel(&log, "PJSIP%2F200%40pbx").await;
    mgr.on_event(Event::ChannelDestroyed { channel: channel(&dest2), cause: 17, cause_txt: "User busy".into() });
    let err = dialing.await.unwrap().err().expect("busy").to_string();
    assert_eq!(err, "transfer destination did not answer (User busy, cause 17)");
    assert!(!call2.media_cancel.is_cancelled() && mgr.transfers.lock().unwrap().is_empty());

    // The caller hangs up while it rings: the destination is hung up, not left ringing.
    let call3 = bare_call("caller-3", "ext-3");
    let (m, c) = (mgr.clone(), call3.clone());
    let dialing = tokio::spawn(async move { m.transfer(&c, "PJSIP/300@pbx", Duration::from_secs(5)).await });
    let dest3 = originated_channel(&log, "PJSIP%2F300%40pbx").await;
    call3.cancel.cancel();
    assert!(dialing.await.unwrap().is_err());
    wait_for("the ringing destination hung up", || log.lock().unwrap().contains(&format!("DELETE /ari/channels/{dest3}"))).await;
}
