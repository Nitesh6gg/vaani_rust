//! An outbound call is dialed as Dograh's ARI provider does
//! (api/services/telephony/providers/ari_provider.py), from the organization's
//! TELEPHONY_CONFIGURATION. Only the dial-string fields are read here: Vaani has
//! its own ARI connection, so the config's ARI password is never touched.

use super::store::Cached;
use super::{
    Store,
    campaign::{Campaign, QueuedRun},
};
use crate::ari::outbound::Outcome;
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

const DB_TIMEOUT: Duration = Duration::from_secs(10);

/// The organization's ARI dial-string settings.
#[derive(Debug, Clone, Default)]
pub struct DialSettings {
    /// Must be "ari" for Vaani to dial.
    pub provider: String,
    /// "PJSIP" or "SIP".
    pub technology: String,
    pub trunk: String,
    pub strip_prefix: String,
    pub from_numbers: Vec<String>,
    /// The caller ID mapped to a workflow (number_workflow_map is stored {phone: workflow_id}).
    pub workflow_cli: HashMap<i32, String>,
}

impl DialSettings {
    /// The Asterisk dial string for `number`: used as given when it already names a technology (SIP/ or
    /// PJSIP/), else "<technology>/<number minus the strip prefix>[@<trunk>]".
    pub fn endpoint(&self, number: &str) -> String {
        self.endpoint_via(number, &self.trunk)
    }

    /// `endpoint`, through `trunk` instead of the organization's own.
    pub fn endpoint_via(&self, number: &str, trunk: &str) -> String {
        if number.starts_with("SIP/") || number.starts_with("PJSIP/") {
            return number.to_string();
        }
        let number = if self.strip_prefix.is_empty() { number } else { number.strip_prefix(self.strip_prefix.as_str()).unwrap_or(number) };
        let tech = if self.technology.is_empty() { "PJSIP" } else { &self.technology };
        if trunk.is_empty() { format!("{tech}/{number}") } else { format!("{tech}/{number}@{trunk}") }
    }

    /// The number shown to the callee: the one mapped to the workflow, else the first configured number, else none.
    pub fn caller_id(&self, workflow_id: i32) -> String {
        self.workflow_cli.get(&workflow_id).filter(|c| !c.is_empty()).or_else(|| self.from_numbers.first()).cloned().unwrap_or_default()
    }
}

/// Statuses a call that never connected can end with (Dograh's names).
pub const STATUS_BUSY: &str = "busy";
pub const STATUS_NO_ANSWER: &str = "no-answer";
pub const STATUS_REJECTED: &str = "rejected";
pub const STATUS_FAILED: &str = "failed";
/// A SIP 480 from the network: the phone is switched off or out of coverage, or the callee declined (Indian
/// networks send 480 for each; Dec 30 test calls). Only a direct SIP dial sees it, as Asterisk reports a 480 as
/// cause 19 (no-answer). Retried as no-answer; disposition UNAVAILABLE.
pub const STATUS_UNAVAILABLE: &str = "unavailable";

/// The status an Asterisk hangup cause of an unanswered call stands for, as Dograh does: 17 busy, 19 no
/// answer, 21 rejected, anything else failed.
pub fn status_for_cause(cause: i64) -> &'static str {
    match cause {
        17 => STATUS_BUSY,
        19 => STATUS_NO_ANSWER,
        21 => STATUS_REJECTED,
        _ => STATUS_FAILED,
    }
}

/// Dograh's mark_workflow_run_not_connected mapping.
fn not_connected_disposition(status: &str) -> String {
    match status {
        "no-answer" => "NO_ANSWER".into(),
        "busy" => "BUSY".into(),
        "failed" | "error" => "FAILED".into(),
        "canceled" => "CANCELED".into(),
        "rejected" => "REJECTED".into(),
        other => other.replace('-', "_").to_uppercase(),
    }
}

impl DialSettings {
    /// A telephony configuration read as its columns: the provider, SIP technology, trunk and
    /// strip prefix as text, and from_numbers / number_workflow_map as JSON text.
    pub(crate) fn from_columns(
        provider: String,
        technology: String,
        trunk: String,
        strip_prefix: String,
        from_json: &str,
        map_json: &str,
    ) -> Self {
        let mut d = DialSettings {
            provider,
            technology: technology.trim().to_uppercase(),
            trunk: trunk.trim().to_string(),
            strip_prefix: strip_prefix.trim().to_string(),
            ..Default::default()
        };
        if d.technology.is_empty() {
            d.technology = "PJSIP".into();
        }
        // from_numbers is a list, or one string (Dograh accepts both).
        d.from_numbers = match serde_json::from_str::<Value>(from_json) {
            Ok(Value::Array(a)) => a.iter().filter_map(|v| v.as_str().map(String::from)).collect(),
            Ok(Value::String(s)) if !s.is_empty() => vec![s],
            _ => vec![],
        };
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(map_json) {
            for (phone, w) in map {
                let id = match w {
                    Value::Number(n) => n.as_i64().map(|n| n as i32),
                    Value::String(s) => s.parse().ok(),
                    _ => None,
                };
                if let Some(id) = id {
                    d.workflow_cli.insert(id, phone);
                }
            }
        }
        d
    }
}

impl Store {
    /// Organization `org`'s telephony configuration.
    pub async fn dial_settings(&self, org: i32) -> Result<DialSettings> {
        let db = self.db().await?;
        let row = db
            .query_opt(
                "SELECT COALESCE(v->>'provider', 'twilio'), COALESCE(v->>'sip_technology', 'PJSIP'),
                        COALESCE(v->>'outbound_trunk', ''), COALESCE(v->>'strip_number_prefix', ''),
                        COALESCE((v->'from_numbers')::text, '[]'), COALESCE((v->'number_workflow_map')::text, '{}')
                 FROM (SELECT value::text::jsonb AS v FROM organization_configurations
                       WHERE organization_id = $1::int AND key = 'TELEPHONY_CONFIGURATION') t",
                &[&org],
            )
            .await
            .with_context(|| format!("dograh: telephony configuration of organization {org}"))?;
        let Some(r) = row else { bail!("dograh: organization {org} has no telephony configuration") };

        Ok(DialSettings::from_columns(r.get(0), r.get(1), r.get(2), r.get(3), &r.get::<_, String>(4), &r.get::<_, String>(5)))
    }

    /// Records a campaign call before it is dialed, as Dograh's dispatcher does, so even a call nobody
    /// answers leaves a run in Dograh. The run starts 'initialized'; `mark_run_running` moves it on when
    /// answered. initial_context is the contact's variables plus the campaign's, as Dograh writes it. A
    /// campaign with id 0 is a call outside any campaign: no campaign or queued-run link.
    pub async fn create_outbound_run(&self, c: &Campaign, q: &QueuedRun, called: &str, caller: &str) -> Result<i64> {
        let mut initial = q.variables.clone();
        let name = if c.id > 0 {
            initial.insert("campaign_id".into(), json!(c.id));
            format!("WR-CAMPAIGN-{}-{}", c.id, q.id)
        } else {
            format!("ARI Outbound {called}") // a call placed outside a campaign
        };
        initial.insert("provider".into(), json!("ari"));
        initial.insert("source_uuid".into(), json!(q.source_uuid));
        initial.insert("caller_number".into(), json!(caller));
        initial.insert("called_number".into(), json!(called));

        let db = self.db().await?;
        let row = tokio::time::timeout(
            DB_TIMEOUT,
            db.query_opt(
                "INSERT INTO workflow_runs (name, workflow_id, definition_id, mode, call_type, state,
                    is_completed, usage_info, cost_info, initial_context, gathered_context, logs,
                    annotations, created_at, campaign_id, queued_run_id)
                 SELECT $1, w.id, COALESCE(w.released_definition_id,
                        (SELECT id FROM workflow_definitions WHERE workflow_id = w.id AND is_current LIMIT 1)),
                    'ari', 'outbound', 'initialized', false, '{}', '{}', $3::text::json, '{}', '{}', '{}',
                    now(), NULLIF($4::int, 0), NULLIF($5::int, 0)
                 FROM workflows w WHERE w.id = $2::int
                 RETURNING id::bigint",
                &[&name, &c.workflow_id, &Value::Object(initial).to_string(), &c.id, &q.id],
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("dograh: create outbound run: timed out"))?
        .context("dograh: create outbound run")?;
        match row {
            Some(r) => Ok(r.get(0)),
            None => bail!("dograh: workflow {} not found", c.workflow_id),
        }
    }

    /// Notes that the callee answered and the agent is on the call.
    pub async fn mark_run_running(&self, run: i64) -> Result<()> {
        let db = self.db().await?;
        tokio::time::timeout(DB_TIMEOUT, db.execute("UPDATE workflow_runs SET state = 'running' WHERE id = $1::bigint", &[&run]))
            .await
            .map_err(|_| anyhow::anyhow!("dograh: run {run} running: timed out"))?
            .with_context(|| format!("dograh: run {run} running"))?;
        Ok(())
    }

    /// Completes the run of a call that never connected, with the tags and disposition Dograh gives it, so
    /// it doesn't stay 'initialized' and shows in the call list: tags "not_connected" and
    /// "telephony_<status>" added to any it has, call_disposition BUSY / NO_ANSWER / ..., and the
    /// organization's mapping of it.
    /// Also keeps the call's exact result as `telephony`: its SIP code, Q.850 cause and detail (null when absent).
    pub async fn mark_not_connected(&self, run: i64, org: i32, out: &Outcome) -> Result<()> {
        let telephony = json!({
            "telephony": {
                "sip_code": (out.sip_code != 0).then_some(out.sip_code),
                "q850_cause": (out.cause != 0).then_some(out.cause),
                "detail": (!out.detail.is_empty()).then_some(out.detail),
            }
        });
        self.complete_run(
            run,
            org,
            &["not_connected".to_string(), format!("telephony_{}", out.status.to_lowercase())],
            &not_connected_disposition(out.status),
            &telephony,
        )
        .await
    }

    /// Completes the run of a call Vaani lost (it was restarted, or the agent never started), so it
    /// doesn't stay 'running' for ever.
    pub async fn mark_interrupted(&self, run: i64, org: i32) -> Result<()> {
        self.complete_run(run, org, &["interrupted".to_string()], "INTERRUPTED", &json!({})).await
    }

    async fn complete_run(&self, run: i64, org: i32, tags: &[String], disposition: &str, extra: &Value) -> Result<()> {
        let mapped = self
            .disposition_mapping(Some(i64::from(org)))
            .await
            .and_then(|m| m.get(disposition).and_then(Value::as_str).map(String::from))
            .unwrap_or_else(|| disposition.to_string());
        let db = self.db().await?;
        tokio::time::timeout(
            DB_TIMEOUT,
            db.execute(
                "UPDATE workflow_runs SET is_completed = true, state = 'completed',
                    gathered_context = (COALESCE(gathered_context::jsonb, '{}'::jsonb) || jsonb_build_object(
                        'call_tags', COALESCE(gathered_context::jsonb->'call_tags', '[]'::jsonb) || $2::text::jsonb,
                        'call_disposition', $3::text, 'mapped_call_disposition', $4::text) || $5::text::jsonb)::json
                 WHERE id = $1::bigint",
                &[&run, &json!(tags).to_string(), &disposition, &mapped, &extra.to_string()],
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("dograh: complete run {run}: timed out"))?
        .with_context(|| format!("dograh: complete run {run}"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> DialSettings {
        DialSettings {
            provider: "ari".into(),
            technology: "PJSIP".into(),
            trunk: "carrier".into(),
            strip_prefix: "+91".into(),
            from_numbers: vec!["0731111".into(), "0732222".into()],
            workflow_cli: HashMap::from([(7, "0739999".to_string())]),
        }
    }

    #[test]
    fn dial_strings_and_caller_ids() {
        let s = settings();
        assert_eq!(s.endpoint("+919876543210"), "PJSIP/9876543210@carrier");
        assert_eq!(s.endpoint("PJSIP/100@pbx"), "PJSIP/100@pbx", "a dial string is used as given");
        assert_eq!(s.endpoint_via("+919876543210", "voice_agent_230"), "PJSIP/9876543210@voice_agent_230", "through another trunk");
        assert_eq!(DialSettings { technology: "SIP".into(), ..Default::default() }.endpoint("123"), "SIP/123", "no trunk, no prefix");
        assert_eq!(s.caller_id(7), "0739999", "the number mapped to the workflow");
        assert_eq!(s.caller_id(8), "0731111", "else the first configured number");
        assert_eq!(DialSettings::default().caller_id(1), "");
    }

    #[test]
    fn hangup_causes_map_to_dograhs_statuses_and_dispositions() {
        assert_eq!(
            [17, 19, 21, 1, 38].map(status_for_cause),
            [STATUS_BUSY, STATUS_NO_ANSWER, STATUS_REJECTED, STATUS_FAILED, STATUS_FAILED]
        );
        assert_eq!(not_connected_disposition("no-answer"), "NO_ANSWER");
        assert_eq!(not_connected_disposition(STATUS_UNAVAILABLE), "UNAVAILABLE");
        assert_eq!(not_connected_disposition("rejected"), "REJECTED");
        assert_eq!(not_connected_disposition("some-thing"), "SOME_THING");
    }

    /// A store with one initialized run (id 1, org 3) to complete; `None` without `DOGRAH_TEST_DB_URL`.
    async fn one_run(schema: &str) -> Option<Store> {
        let (store, _) = Store::for_test(
            schema,
            "CREATE TABLE workflow_runs (id bigserial PRIMARY KEY, state text, is_completed bool, gathered_context json);
             CREATE TABLE organization_configurations (id serial PRIMARY KEY, organization_id bigint, key text, value jsonb);
             INSERT INTO workflow_runs (state, is_completed, gathered_context) VALUES ('initialized', false, '{}');",
        )
        .await?;
        Some(store)
    }

    async fn gathered(store: &Store) -> Value {
        let db = store.db().await.unwrap();
        let r = db.query_one("SELECT gathered_context::text FROM workflow_runs WHERE id = 1", &[]).await.unwrap();
        serde_json::from_str(&r.get::<_, String>(0)).unwrap()
    }

    fn unanswered(status: &'static str, cause: i64, sip_code: u16, detail: &'static str) -> Outcome {
        Outcome { connected: false, status, cause, sip_code, detail }
    }

    #[tokio::test]
    async fn a_not_connected_run_keeps_the_sip_result() {
        let Some(store) = one_run("t_not_connected_sip").await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
        store.mark_not_connected(1, 3, &unanswered(STATUS_UNAVAILABLE, 19, 480, "")).await.unwrap();
        let g = gathered(&store).await;
        assert_eq!(g["telephony"], json!({"sip_code": 480, "q850_cause": 19, "detail": null}));
        assert_eq!(g["call_tags"], json!(["not_connected", "telephony_unavailable"]));
        assert_eq!(g["call_disposition"], "UNAVAILABLE");
    }

    #[tokio::test]
    async fn a_ring_timeout_and_no_response_are_told_apart() {
        let Some(store) = one_run("t_not_connected_detail").await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
        store.mark_not_connected(1, 3, &unanswered(STATUS_NO_ANSWER, 19, 487, "ring_timeout")).await.unwrap();
        assert_eq!(gathered(&store).await["telephony"], json!({"sip_code": 487, "q850_cause": 19, "detail": "ring_timeout"}));
        store.mark_not_connected(1, 3, &unanswered(STATUS_FAILED, 0, 0, "no_response")).await.unwrap();
        assert_eq!(gathered(&store).await["telephony"], json!({"sip_code": null, "q850_cause": null, "detail": "no_response"}));
    }

    #[tokio::test]
    async fn an_ari_call_writes_its_cause_only() {
        let Some(store) = one_run("t_not_connected_ari").await else { return eprintln!("skipped: DOGRAH_TEST_DB_URL not set") };
        store.mark_not_connected(1, 3, &unanswered(STATUS_BUSY, 17, 0, "")).await.unwrap();
        assert_eq!(gathered(&store).await["telephony"], json!({"sip_code": null, "q850_cause": 17, "detail": null}));
    }
}
