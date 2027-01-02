//! Whole-call test: a mock Asterisk (ARI REST + AudioSocket client), a real
//! Postgres holding the Dograh workflow, and mock Sarvam/LLM servers. Runs only
//! with `DOGRAH_TEST_DB_URL` set (see `dograh::store` tests).
//!
//! The manager's tests, by topic; the helpers they share (a mock ARI, Dograh's tables) are here.

mod answer;
mod call;
mod outbound;
mod post_call;
mod transfer;

use super::*;
use crate::agent::{calllog, extract};
use crate::dograh::run::RunMeta;
use crate::{
    ari::{Channel, Event},
    media::{FRAME_SIZE, audiosocket},
    testkit::*,
};
use std::sync::atomic::Ordering::SeqCst;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

/// Mock ARI REST: records "METHOD path" lines and answers 200 to all of them.
/// The externalMedia request's body is forwarded so the test can play Asterisk.
async fn mock_ari() -> (String, Arc<Mutex<Vec<String>>>, mpsc::UnboundedReceiver<serde_json::Value>) {
    let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/ari", lis.local_addr().unwrap());
    let log = Arc::new(Mutex::new(vec![]));
    let (tx, rx) = mpsc::unbounded_channel();
    let l = log.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = lis.accept().await.unwrap();
            let (l, tx) = (l.clone(), tx.clone());
            tokio::spawn(async move {
                let mut buf = vec![];
                let (line, body) = loop {
                    let mut c = [0u8; 4096];
                    let n = s.read(&mut c).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&c[..n]);
                    let t = String::from_utf8_lossy(&buf).to_string();
                    if let Some((head, body)) = t.split_once("\r\n\r\n") {
                        let len = head
                            .to_lowercase()
                            .split("content-length:")
                            .nth(1)
                            .and_then(|v| v.split("\r\n").next()?.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if body.len() >= len {
                            let mut it = head.lines().next().unwrap().split_whitespace();
                            break (format!("{} {}", it.next().unwrap(), it.next().unwrap()), body[..len].to_string());
                        }
                    }
                };
                if line.contains("/channels/externalMedia") {
                    let _ = tx.send(serde_json::from_str(&body).unwrap());
                }
                l.lock().unwrap().push(line);
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await;
            });
        }
    });
    (url, log, rx)
}

fn channel(id: &str) -> Channel {
    Channel { id: id.into(), ..Default::default() }
}

async fn wait_for(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {what}");
}

/// Dograh's tables holding workflow 42 (one start node) for a user whose models are the mock LLM and Sarvam.
fn workflow_sql(llm_url: &str) -> String {
    format!(
        r#"
            CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int, released_definition_id int, template_context_variables jsonb, call_disposition_codes json);
            CREATE TABLE workflow_runs (id bigserial PRIMARY KEY, name text, workflow_id int, definition_id bigint, mode text, call_type text, state text,
                is_completed bool, usage_info json, cost_info json, initial_context json, gathered_context json, logs json, annotations json,
                created_at timestamptz, recording_url text, transcript_url text, storage_backend text);
            CREATE TABLE users (id serial PRIMARY KEY, selected_organization_id bigint);
            CREATE TABLE organizations (id bigint PRIMARY KEY, price_per_second_usd float8);
            CREATE TABLE organization_usage_cycles (id serial PRIMARY KEY, organization_id bigint, period_start timestamptz, period_end timestamptz,
                used_dograh_tokens float8 DEFAULT 0, total_duration_seconds bigint DEFAULT 0, used_amount_usd float8);
            INSERT INTO users (id, selected_organization_id) VALUES (7, 3);
            INSERT INTO organizations (id, price_per_second_usd) VALUES (3, 0.001);
            INSERT INTO organization_usage_cycles (organization_id, period_start, period_end, used_amount_usd)
              VALUES (3, now() - interval '1 day', now() + interval '1 day', 1.0);
            CREATE TABLE organization_configurations (id serial PRIMARY KEY, organization_id bigint, key text, value jsonb);
            INSERT INTO organization_configurations (organization_id, key, value) VALUES (3, 'DISPOSITION_CODE_MAPPING', '{{"user_hangup": "HU"}}');
            CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb, template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            CREATE TABLE tools (tool_uuid uuid, organization_id int, name text, description text, category text, status text, definition jsonb);
            CREATE TABLE external_credentials (credential_uuid varchar, organization_id int, credential_type text, credential_data jsonb, is_active bool);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{{
              "llm": {{"provider":"speaches","base_url":"{llm_url}","api_key":"k","model":"gpt-4.1"}},
              "stt": {{"provider":"sarvam","api_key":"k"}}, "tts": {{"provider":"sarvam","api_key":"k"}}}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, is_current)
              VALUES (42, '{{"nodes":[{{"id":"1","type":"startCall","data":{{"name":"Start","prompt":"Greet {{{{caller_number}}}}","is_start":true}}}}]}}', true);
            "#
    )
}

fn bare_call(id: &str, ext: &str) -> Arc<Call> {
    let cancel = CancellationToken::new();
    Arc::new(Call {
        info: CallInfo {
            id: id.into(),
            caller_number: "98765".into(),
            called_number: "1000".into(),
            direction: "inbound",
            workflow_id: None,
            run_id: None,
            variables: Default::default(),
        },
        out: None,
        external_id: ext.into(),
        media_cancel: cancel.child_token(),
        cancel,
        arrived: CancellationToken::new(),
        started: std::time::Instant::now(),
        res: Mutex::new(Res { bridge: Some("br1".into()), external_requested: true, ..Default::default() }),
    })
}

async fn guard_mgr(schema: &str, tweak: impl FnOnce(&mut Config)) -> Option<(Arc<Manager>, Arc<Mutex<Vec<String>>>)> {
    let (ari_url, log, _ext) = mock_ari().await;
    let (store, _) = Store::for_test(schema, "SELECT 1").await?;
    let mut cfg = Config::for_test("");
    tweak(&mut cfg);
    Some((Manager::new(Ari::new(&ari_url, "u", "p", "vaani"), Arc::new(cfg), store), log))
}

fn logged(log: &Arc<Mutex<Vec<String>>>, needle: &str) -> bool {
    log.lock().unwrap().iter().any(|l| l.contains(needle))
}
