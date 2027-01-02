//! Reads agent configuration straight from a self-hosted Dograh's Postgres, so
//! Dograh's visual editor stays the single place agents are configured. Read
//! fresh per call, so a publish in the editor applies to the next call; or, with
//! `WORKFLOW_CACHE_SECONDS`, reused that long (a campaign's start always reads it afresh).

use super::{
    services::{self, Services},
    tools::{Credential, ToolRow},
    workflow::{self as wfjson, WorkflowJson},
};
use crate::{agent::workflow::Workflow, metrics};
use anyhow::{Context, Result, anyhow};
use deadpool_postgres::{Pool, Runtime};
use jiff::Timestamp;
use serde_json::{Map, Value};
use std::{sync::Arc, time::Duration};
use tokio_postgres::{NoTls, Row, types::ToSql};

/// Dograh's backend defaults (api/services/pipecat/run_pipeline.py), used when
/// the workflow's settings were never saved.
/// How long a caller waits for a free Postgres connection by default (DOGRAH_DB_WAIT_MS).
#[cfg(test)]
pub const DB_WAIT: Duration = Duration::from_secs(5);
/// Connections opened at start.
const WARM: usize = 16;
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MAX_DURATION: Duration = Duration::from_secs(300);

/// The URL of a service the tests need, or `None` (the test skips) when it is unset. With `REQUIRE_TEST_SERVICES` set (CI),
/// a missing URL panics instead, so a run can't pass by skipping everything.
#[cfg(test)]
pub(crate) fn test_service_url(var: &str) -> Option<String> {
    let url = std::env::var(var).ok();
    assert!(url.is_some() || std::env::var_os("REQUIRE_TEST_SERVICES").is_none(), "REQUIRE_TEST_SERVICES is set but {var} is not");
    url
}

/// Workflows kept at most (`WORKFLOW_CACHE_SECONDS`): one is a few KB to a few hundred KB, its clips shared with `ClipCache`.
const MAX_CACHED_WORKFLOWS: u64 = 500;

/// One workflow as read from Dograh, before any call's variables: what the workflow cache keeps.
pub(super) struct WorkflowRows {
    def_id: i64,
    wf: WorkflowJson,
    def_vars: String,
    wf_vars: String,
    def_config: String,
    org_id: Option<i64>,
    user_config: String,
    tool_rows: Vec<ToolRow>,
    clips: super::recordings::ClipSet,
    /// From loading the recordings: any means a clip is missing, and the read is not cached.
    warnings: Vec<String>,
}

/// A read the workflow cache doesn't keep; the calls waiting on it still share it.
enum NotKept {
    Partial(Arc<WorkflowRows>),
    Failed(anyhow::Error),
}

/// What one call runs.
pub struct LoadedWorkflow {
    pub id: i32,
    /// The definition version this call runs.
    pub definition_id: i64,
    pub org_id: Option<i64>,
    pub workflow: Workflow,
    pub services: Services,
    /// From the workflow's settings; zero disables.
    pub idle_timeout: Duration,
    pub max_duration: Duration,
    /// Dograh's "Voicemail Detection" setting: where AMD may act (`amd.rs`).
    pub voicemail: VoicemailDetection,
    pub warnings: Vec<String>,
}

/// The queries of a pooled connection, with their statements prepared once per
/// connection and cached. tokio-postgres's own `query(&str)` prepares the
/// statement and then runs it: two round trips every time, and Dograh's
/// Postgres is on another server. This trait is in scope wherever `db.query(...)`
/// is called, and (being found before the deref to the plain client) takes its place.
pub(crate) trait Cached {
    async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, tokio_postgres::Error>;
    async fn query_one(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, tokio_postgres::Error>;
    async fn query_opt(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, tokio_postgres::Error>;
    async fn execute(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, tokio_postgres::Error>;
}

impl Cached for deadpool_postgres::Object {
    async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, tokio_postgres::Error> {
        let st = self.prepare_cached(sql).await?;
        let client: &tokio_postgres::Client = self;
        client.query(&st, params).await
    }
    async fn query_one(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, tokio_postgres::Error> {
        let st = self.prepare_cached(sql).await?;
        let client: &tokio_postgres::Client = self;
        client.query_one(&st, params).await
    }
    async fn query_opt(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Option<Row>, tokio_postgres::Error> {
        let st = self.prepare_cached(sql).await?;
        let client: &tokio_postgres::Client = self;
        client.query_opt(&st, params).await
    }
    async fn execute(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, tokio_postgres::Error> {
        let st = self.prepare_cached(sql).await?;
        let client: &tokio_postgres::Client = self;
        client.execute(&st, params).await
    }
}

/// A connection pool to Dograh's database, shared by every call.
#[derive(Clone)]
pub struct Store {
    pool: Pool,
    /// Set by `use_storage`: without it recordings can't be played.
    pub(super) clips: Option<super::recordings::ClipCache>,
    /// The sip_trunks table, read at most once a minute (`trunks`).
    pub(super) trunks: super::trunks::TrunkCache,
    /// Workflows read from Dograh, reused for `WORKFLOW_CACHE_SECONDS` (`cache_workflows`); `None` = read per call.
    workflows: Option<moka::future::Cache<i32, Arc<WorkflowRows>>>,
    /// Workflow reads from the database, for the tests.
    #[cfg(test)]
    reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl Store {
    /// Lets the store play Dograh's recordings, read from `storage` (its MinIO).
    pub fn use_storage(&mut self, storage: super::storage::Storage) {
        self.clips = Some(super::recordings::ClipCache::new(storage));
    }

    /// A pooled connection. Hold it only for statements: never across a MinIO transfer, an LLM call or any
    /// other wait, and never while asking for a second one (see `finish_run`, `workflow`): a pool whose
    /// connections are all held by tasks that want another one never recovers.
    pub(crate) async fn db(&self) -> Result<deadpool_postgres::Object> {
        self.pool.get().await.map_err(|e| {
            if matches!(e, deadpool_postgres::PoolError::Timeout(_)) {
                metrics::DB_POOL_TIMEOUTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            anyhow::Error::new(e).context("dograh: get connection")
        })
    }

    /// Connects and verifies the connection, with the default wait for a free connection (`DB_WAIT`).
    #[cfg(test)]
    pub async fn open(url: &str, max_conns: usize) -> Result<Self> {
        Self::open_with(url, max_conns, DB_WAIT).await
    }

    /// Connects and verifies the connection. A caller waits at most `wait` for a free connection (and a new
    /// one is made, or an old one checked, in at most `wait`): an exhausted pool fails the caller fast
    /// instead of queueing it for ever. TCP keepalive every 30 s, so a firewall or PgBouncer that drops idle
    /// connections is noticed. A few connections are opened up front. ponytail: no TLS to Postgres
    /// (Dograh's DB is on the private network); add tokio-postgres-rustls if not.
    pub async fn open_with(url: &str, max_conns: usize, wait: Duration) -> Result<Self> {
        // Without a database name tokio-postgres connects to one named after the user: the ping passes there and every
        // call fails on missing tables. deadpool-postgres refused it until 0.15; we still do.
        let pg: tokio_postgres::Config = url.parse().context("dograh: database address")?;
        anyhow::ensure!(pg.get_dbname().is_some_and(|d| !d.is_empty()), "dograh: the database address has no database name");
        let mut cfg = deadpool_postgres::Config::new();
        cfg.url = Some(url.to_string());
        cfg.keepalives_idle = Some(Duration::from_secs(30));
        let mut pool_cfg = deadpool_postgres::PoolConfig::new(max_conns);
        pool_cfg.timeouts = deadpool_postgres::Timeouts { wait: Some(wait), create: Some(wait), recycle: Some(wait) };
        cfg.pool = Some(pool_cfg);
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls).context("dograh: connect")?;
        pool.get().await.context("dograh: ping")?.simple_query("SELECT 1").await.context("dograh: ping")?;
        // Warm: the first calls after a start don't each pay for a connection.
        let warm = futures_util::future::join_all((0..WARM.min(max_conns)).map(|_| pool.get())).await;
        drop(warm);
        let gauge = pool.clone();
        metrics::set_db_pool(Arc::new(move || {
            let s = gauge.status();
            (s.size.saturating_sub(s.available), s.waiting, s.max_size)
        }));
        Ok(Self {
            pool,
            clips: None,
            trunks: Default::default(),
            workflows: None,
            #[cfg(test)]
            reads: Default::default(),
        })
    }

    /// Loads workflow `workflow_id`. `call_vars` (caller_number, called_number)
    /// layer over the workflow's template_context_variables.
    ///
    /// The definition is resolved like Dograh does for a real call: the
    /// published one (released_definition_id), else the legacy is_current row;
    /// its template variables, else the workflow's. The models come from the
    /// workflow owner's user_configurations (ari_manager.py: workflow.user_id).
    /// Tools are scoped to the workflow's organization and must be active.
    pub async fn workflow(&self, workflow_id: i32, call_vars: &Map<String, Value>) -> Result<LoadedWorkflow> {
        let raw = self.workflow_rows(workflow_id).await?;
        // This call's own values (its numbers, its contact's data) are filled in here, per call: the cached rows never
        // hold one caller's prompt for the next.
        let mut vars = template_vars(&raw.def_vars);
        if vars.is_empty() {
            vars = template_vars(&raw.wf_vars);
        }
        vars.extend(call_vars.clone());
        let mut warnings = raw.warnings.clone();
        let (workflow, build_warnings) = wfjson::build(&raw.wf, &vars, &raw.tool_rows, &raw.clips, Timestamp::now())
            .with_context(|| format!("dograh: workflow {workflow_id}"))?;
        warnings.extend(build_warnings);
        let (services, w) =
            services::resolve(&raw.user_config, &raw.def_config).with_context(|| format!("dograh: workflow {workflow_id}: models"))?;
        warnings.extend(w);
        let (idle_timeout, max_duration, w) = call_limits(&raw.def_config);
        warnings.extend(w);
        let (voicemail, w) = voicemail_detection(&raw.def_config);
        warnings.extend(w);

        Ok(LoadedWorkflow {
            id: workflow_id,
            definition_id: raw.def_id,
            org_id: raw.org_id,
            workflow,
            services,
            idle_timeout,
            max_duration,
            voicemail,
            warnings,
        })
    }

    /// Reuse workflows read from Dograh for `ttl` (`WORKFLOW_CACHE_SECONDS`); zero reads one per call, as before.
    pub fn cache_workflows(&mut self, ttl: Duration) {
        self.workflows =
            (!ttl.is_zero()).then(|| moka::future::Cache::builder().max_capacity(MAX_CACHED_WORKFLOWS).time_to_live(ttl).build());
    }

    /// Reads workflow `workflow_id` afresh and loads every recording it plays, into the cache when it is on: a campaign
    /// calls this as it starts, so its first callers neither wait for clips to download and convert nor run on a
    /// version older than the campaign.
    pub async fn warm_workflow(&self, workflow_id: i32) {
        if let Some(cache) = &self.workflows {
            cache.invalidate(&workflow_id).await;
        }
        let started = std::time::Instant::now();
        match self.workflow_rows(workflow_id).await {
            Ok(raw) => tracing::info!(
                component = "dograh",
                event = "workflow.warmed",
                workflow_id,
                clips = raw.clips.by_pk.len().max(raw.clips.by_id.len()),
                warnings = raw.warnings.len(),
                ms = started.elapsed().as_millis() as u64,
                "workflow read and its recordings loaded"
            ),
            Err(e) => {
                tracing::warn!(component = "dograh", event = "workflow.warm_failed", workflow_id, error = %format!("{e:#}"), "reading the workflow ahead of the campaign failed")
            }
        }
    }

    /// The workflow's rows, from the cache when it is on. Only a complete read is kept: a failed one, or one with a
    /// recording that didn't load, is read again by the next call (the calls waiting on it share it).
    async fn workflow_rows(&self, workflow_id: i32) -> Result<Arc<WorkflowRows>> {
        let Some(cache) = &self.workflows else {
            metrics::workflow_load(false);
            return self.read_workflow(workflow_id).await;
        };
        let read = async {
            match self.read_workflow(workflow_id).await {
                Ok(r) if r.warnings.is_empty() => Ok(r),
                Ok(r) => Err(NotKept::Partial(r)),
                Err(e) => Err(NotKept::Failed(e)),
            }
        };
        match cache.entry(workflow_id).or_try_insert_with(read).await {
            Ok(e) => {
                metrics::workflow_load(!e.is_fresh());
                Ok(e.into_value())
            }
            Err(e) => {
                metrics::workflow_load(false);
                match &*e {
                    NotKept::Partial(r) => Ok(r.clone()),
                    NotKept::Failed(err) => Err(anyhow!("{err:#}")),
                }
            }
        }
    }

    /// The database's part of `workflow`: everything but this call's own variables.
    async fn read_workflow(&self, workflow_id: i32) -> Result<Arc<WorkflowRows>> {
        #[cfg(test)]
        self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let db = self.db().await?;
        let row = db
            .query_opt(
                "SELECT d.id::bigint, d.workflow_json::text, COALESCE(d.template_context_variables::text, ''),
                        COALESCE(w.template_context_variables::text, ''),
                        COALESCE(d.workflow_configurations::text, ''), w.organization_id::bigint,
                        COALESCE((SELECT configuration::text FROM user_configurations
                                  WHERE user_id = w.user_id ORDER BY id LIMIT 1), '')
                 FROM workflows w
                 JOIN workflow_definitions d ON d.id = COALESCE(w.released_definition_id,
                      (SELECT id FROM workflow_definitions WHERE workflow_id = w.id AND is_current LIMIT 1))
                 WHERE w.id = $1::int",
                &[&workflow_id],
            )
            .await
            .with_context(|| format!("dograh: query workflow {workflow_id}"))?
            .ok_or_else(|| anyhow!("dograh: workflow {workflow_id} not found or has no published definition"))?;

        let org_id: Option<i64> = row.get(5);
        let wf = WorkflowJson::parse(&row.get::<_, String>(1)).with_context(|| format!("dograh: workflow {workflow_id}"))?;
        let tool_rows = self.tools(&db, &wf.tool_uuids(), org_id).await?;
        // The connection goes back before the clips load: `load_clips` takes its own for the recordings query,
        // and downloads and converts clips (up to 30 s on a cold cache) that must not pin one.
        drop(db);
        let (pks, by_id) = wf.recording_needs(&tool_rows);
        let (clips, warnings) = self.load_clips(org_id, &pks, by_id).await;
        Ok(Arc::new(WorkflowRows {
            def_id: row.get(0),
            wf,
            def_vars: row.get(2),
            wf_vars: row.get(3),
            def_config: row.get(4),
            org_id,
            user_config: row.get(6),
            tool_rows,
            clips,
            warnings,
        }))
    }

    /// A store whose database is never reached (a pool that connects on first use, to nowhere), for tests of code that
    /// holds a `Store` but doesn't touch it.
    #[cfg(test)]
    pub fn unreachable() -> Self {
        let mut cfg = deadpool_postgres::Config::new();
        cfg.url = Some("postgres://nobody@127.0.0.1:1/none".into());
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls).unwrap();
        Self {
            pool,
            clips: None,
            trunks: Default::default(),
            workflows: None,
            #[cfg(test)]
            reads: Default::default(),
        }
    }

    /// A store on its own fresh schema of the Postgres named by
    /// `DOGRAH_TEST_DB_URL` (tests run in parallel and must not share tables);
    /// `None` when the variable is unset. `sql` creates and fills the fixtures.
    #[cfg(test)]
    pub async fn for_test(schema: &str, sql: &str) -> Option<(Self, String)> {
        Self::for_test_pool(schema, sql, 4, DB_WAIT).await
    }

    /// `for_test` with a pool of `max_conns` connections and a `wait` for a free one: a small pool makes a
    /// connection held too long, or two held at once, show up at once.
    #[cfg(test)]
    pub async fn for_test_pool(schema: &str, sql: &str, max_conns: usize, wait: Duration) -> Option<(Self, String)> {
        let url = test_service_url("DOGRAH_TEST_DB_URL")?;
        let admin = Self::open(&url, 1).await.unwrap();
        let db = admin.pool.get().await.unwrap();
        db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};")).await.unwrap();
        let scoped = format!("{url}?options=-csearch_path%3D{schema}");
        let store = Self::open_with(&scoped, max_conns, wait).await.unwrap();
        store.pool.get().await.unwrap().batch_execute(sql).await.unwrap();
        Some((store, scoped))
    }

    /// The active tools among `uuids` that belong to `org_id`, each with its
    /// credential (same organization and active, as Dograh's lookup does).
    async fn tools(&self, db: &deadpool_postgres::Object, uuids: &[String], org_id: Option<i64>) -> Result<Vec<ToolRow>> {
        if uuids.is_empty() {
            return Ok(vec![]);
        }
        let rows = db
            .query(
                "SELECT t.tool_uuid::text, t.name, COALESCE(t.description, ''), t.category::text, t.definition::text,
                        c.credential_type::text, c.credential_data::text
                 FROM tools t
                 LEFT JOIN external_credentials c
                   ON c.credential_uuid::text = t.definition->'config'->>'credential_uuid'
                  AND c.organization_id IS NOT DISTINCT FROM $2::bigint AND c.is_active
                 WHERE t.tool_uuid::text = ANY($1::text[]) AND t.organization_id IS NOT DISTINCT FROM $2::bigint
                   AND t.status::text = 'active'",
                &[&uuids, &org_id],
            )
            .await
            .context("dograh: query tools")?;
        rows.iter()
            .map(|r| {
                let def: String = r.get(4);
                let (kind, data): (Option<String>, Option<String>) = (r.get(5), r.get(6));
                Ok(ToolRow {
                    uuid: r.get(0),
                    name: r.get(1),
                    description: r.get(2),
                    category: r.get(3),
                    definition: serde_json::from_str(&def).unwrap_or(Value::Null),
                    credential: kind
                        .map(|kind| Credential { kind, data: data.and_then(|d| serde_json::from_str(&d).ok()).unwrap_or(Value::Null) }),
                })
            })
            .collect()
    }
}

/// `max_user_idle_timeout` and `max_call_duration` (seconds) from a
/// definition's workflow_configurations, as Dograh reads them. Idle 0 disables
/// silence handling (pipecat's rule); a max duration <= 0 means no limit.
/// Unreadable settings fall back to the defaults, with a warning.
pub fn call_limits(config_json: &str) -> (Duration, Duration, Option<String>) {
    let secs = |v: f64| if v <= 0.0 { Duration::ZERO } else { Duration::from_secs_f64(v) };
    let (mut idle, mut max) = (DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_DURATION);
    if config_json.is_empty() {
        return (idle, max, None);
    }
    match serde_json::from_str::<Value>(config_json) {
        Err(e) => return (idle, max, Some(format!("unreadable workflow_configurations, using default call limits: {e}"))),
        Ok(v) => {
            if let Some(i) = v.get("max_user_idle_timeout").and_then(Value::as_f64) {
                idle = secs(i);
            }
            if let Some(m) = v.get("max_call_duration").and_then(Value::as_f64) {
                max = secs(m);
            }
        }
    }
    (idle, max, None)
}

/// Dograh's "Voicemail Detection" setting (`workflow_configurations.voicemail_detection`). Only the two fields every
/// Dograh version has are read; the rest (provider, model, windows, action) differ between versions.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct VoicemailDetection {
    pub enabled: bool,
    /// The classifier's prompt written in Dograh, in place of ours (blank: none).
    pub system_prompt: Option<String>,
}

/// The setting from workflow_configurations; missing or unreadable is off. `use_workflow_llm: false` is warned about:
/// the classifier always uses the workflow's own LLM.
pub fn voicemail_detection(config_json: &str) -> (VoicemailDetection, Option<String>) {
    let v = serde_json::from_str::<Value>(config_json).ok();
    let Some(vd) = v.as_ref().and_then(|v| v.get("voicemail_detection")).filter(|vd| vd.is_object()) else {
        return (VoicemailDetection::default(), None);
    };
    let enabled = vd.get("enabled").and_then(Value::as_bool).unwrap_or(false);
    let system_prompt = vd.get("system_prompt").and_then(Value::as_str).map(str::trim).filter(|p| !p.is_empty()).map(String::from);
    let warning = (enabled && vd.get("use_workflow_llm").and_then(Value::as_bool) == Some(false))
        .then(|| "voicemail_detection.use_workflow_llm is false: Vaani's detector uses the workflow's own LLM all the same".to_string());
    (VoicemailDetection { enabled, system_prompt }, warning)
}

/// A template_context_variables JSON object; anything else (empty, null,
/// malformed) is no variables.
fn template_vars(s: &str) -> Map<String, Value> {
    serde_json::from_str::<Value>(s).ok().and_then(|v| v.as_object().cloned()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_limits_defaults_overrides_and_garbage() {
        let (i, m, w) = call_limits("");
        assert_eq!((i, m, w), (DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_DURATION, None));
        let (i, m, _) = call_limits(r#"{"max_user_idle_timeout": 7.5, "max_call_duration": 120}"#);
        assert_eq!((i, m), (Duration::from_millis(7500), Duration::from_secs(120)));
        let (i, m, _) = call_limits(r#"{"max_user_idle_timeout": 0, "max_call_duration": -1}"#);
        assert_eq!((i, m), (Duration::ZERO, Duration::ZERO));
        let (i, _, w) = call_limits("{nope");
        assert_eq!(i, DEFAULT_IDLE_TIMEOUT);
        assert!(w.unwrap().contains("unreadable"));
    }

    /// Only `enabled` and `system_prompt` are read, in both Dograh shapes (the `nitesh` branch's and upstream's); a
    /// missing or unreadable setting is off.
    #[test]
    fn voicemail_detection_in_both_dograh_shapes() {
        let nitesh = r#"{"max_call_duration": 300, "voicemail_detection": {"enabled": true, "use_workflow_llm": true, "provider": "openai",
            "model": "gpt-4.1", "system_prompt": "Answer CONVERSATION or VOICEMAIL.", "long_speech_timeout": 8}}"#;
        let (v, w) = voicemail_detection(nitesh);
        assert_eq!((v.enabled, v.system_prompt.as_deref(), w), (true, Some("Answer CONVERSATION or VOICEMAIL."), None));
        let upstream = r#"{"voicemail_detection": {"enabled": true, "listening_window_ms": 1200, "classify_budget_ms": 3000,
            "voicemail_action": "hangup"}}"#;
        assert_eq!(voicemail_detection(upstream).0, VoicemailDetection { enabled: true, system_prompt: None });
        for off in [
            "",
            "{nope",
            "{}",
            r#"{"voicemail_detection": 5}"#,
            r#"{"voicemail_detection": {"enabled": "yes"}}"#,
            r#"{"voicemail_detection": {"enabled": false, "system_prompt": "x"}}"#,
        ] {
            assert!(!voicemail_detection(off).0.enabled, "{off}");
        }
        assert_eq!(voicemail_detection(r#"{"voicemail_detection": {"enabled": true, "system_prompt": "  "}}"#).0.system_prompt, None);
        let (v, w) = voicemail_detection(r#"{"voicemail_detection": {"enabled": true, "use_workflow_llm": false, "model": "x"}}"#);
        assert!(v.enabled && w.unwrap().contains("use_workflow_llm"));
    }

    #[tokio::test]
    async fn an_address_without_a_database_name_is_refused_at_startup() {
        // deadpool-postgres 0.15 would connect to a database named after the user instead, start, and fail every call.
        let err = Store::open("postgres://dograh@127.0.0.1:1", 1).await.err().expect("refused");
        assert!(format!("{err:#}").contains("no database name"), "{err:#}");
        let err = Store::open("postgres://dograh@127.0.0.1:1/", 1).await.err().expect("refused");
        assert!(format!("{err:#}").contains("no database name"), "{err:#}");
        // Named, it gets past the check (and fails only to connect).
        let err = Store::open("postgres://dograh@127.0.0.1:1/dograh", 1).await.err().expect("nothing listens");
        assert!(!format!("{err:#}").contains("no database name"), "{err:#}");
    }

    #[test]
    fn template_vars_tolerate_junk() {
        assert!(template_vars("").is_empty() && template_vars("null").is_empty() && template_vars("[1]").is_empty());
        assert_eq!(template_vars(r#"{"a":1}"#)["a"], 1);
    }

    /// Runs against a real Postgres when `DOGRAH_TEST_DB_URL` is set. Recreates
    /// the handful of Dograh tables this module reads, with Dograh's column
    /// types: uuid tool ids, enum category/status, jsonb documents.
    #[tokio::test]
    async fn loads_a_workflow_from_postgres() {
        let Some((store, _)) = Store::for_test("t_store", r#"
            CREATE TYPE tool_category AS ENUM ('http_api', 'end_call', 'transfer_call');
            CREATE TYPE tool_status AS ENUM ('active', 'archived');
            CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int,
                released_definition_id int, template_context_variables jsonb);
            CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb,
                template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            CREATE TABLE tools (id serial PRIMARY KEY, tool_uuid uuid, organization_id int, name text, description text,
                category tool_category, status tool_status, definition jsonb);
            CREATE TABLE external_credentials (id serial PRIMARY KEY, credential_uuid varchar, organization_id int,
                credential_type text, credential_data jsonb, is_active bool);

            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{
              "llm": {"provider":"openai","api_key":"sk","model":"gpt-4.1"},
              "stt": {"provider":"sarvam","api_key":"k","model":"saaras:v4"},
              "tts": {"provider":"sarvam","api_key":"k","model":"bulbul:v3","voice":"shubh"}}');
            INSERT INTO workflows (id, user_id, organization_id, released_definition_id, template_context_variables)
              VALUES (42, 7, 3, NULL, '{"company": "Acme"}');
            INSERT INTO workflow_definitions (workflow_id, workflow_json, template_context_variables, workflow_configurations, is_current)
              VALUES (42, '{"nodes":[
                  {"id":"1","type":"startCall","data":{"name":"Start","prompt":"You work at {{company}}; caller {{caller_number}}.","is_start":true,
                     "greeting":"Hello from {{company}}","tool_uuids":["11111111-1111-1111-1111-111111111111","22222222-2222-2222-2222-222222222222"]}},
                  {"id":"2","type":"endCall","data":{"name":"End","prompt":"Bye","is_end":true}}],
                "edges":[{"source":"1","target":"2","data":{"label":"Finish","condition":"done"}}]}',
                NULL, '{"max_user_idle_timeout": 6, "max_call_duration": 90}', true);
            INSERT INTO tools (tool_uuid, organization_id, name, description, category, status, definition) VALUES
              ('11111111-1111-1111-1111-111111111111', 3, 'Lookup', 'find it', 'http_api', 'active',
               '{"config":{"url":"http://x/y","method":"GET","credential_uuid":"cred-1","parameters":[{"name":"q","type":"string"}]}}'),
              ('22222222-2222-2222-2222-222222222222', 3, 'Old', '', 'end_call', 'archived', '{}'),
              ('33333333-3333-3333-3333-333333333333', 99, 'Other org', '', 'end_call', 'active', '{}');
            INSERT INTO external_credentials (credential_uuid, organization_id, credential_type, credential_data, is_active)
              VALUES ('cred-1', 3, 'bearer_token', '{"token":"t0k"}', true);
            "#).await else {
            eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
            return;
        };

        let vars = serde_json::json!({"caller_number": "98765"});
        let w = store.workflow(42, vars.as_object().unwrap()).await.unwrap();
        assert_eq!((w.id, w.org_id), (42, Some(3)));
        assert_eq!((w.idle_timeout, w.max_duration), (Duration::from_secs(6), Duration::from_secs(90)));
        assert_eq!(w.services.llm.model, "gpt-4.1");
        assert_eq!(w.services.tts.voice, "shubh");
        let start = &w.workflow.nodes[w.workflow.start];
        assert_eq!(start.prompt, "You work at Acme; caller 98765.");
        assert_eq!(start.greeting, "Hello from Acme");
        assert_eq!(start.tools.len(), 1, "the archived tool is not offered");
        assert_eq!(start.tools[0].def.name, "lookup");
        // The archived tool isn't returned by the active-only query, so it reads as missing.
        assert_eq!(w.warnings, [r#"node "Start": tool 22222222-2222-2222-2222-222222222222 not found or not active"#]);
        let err = store.workflow(999, &Map::new()).await.err().unwrap();
        assert!(err.to_string().contains("not found"), "{err}");
    }

    const CACHE_SCHEMA: &str = r#"
        CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int, released_definition_id int, template_context_variables jsonb);
        CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb, template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
        CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
        CREATE TABLE tools (tool_uuid uuid, organization_id int, name text, description text, category text, status text, definition jsonb);
        CREATE TABLE external_credentials (credential_uuid varchar, organization_id int, credential_type text, credential_data jsonb, is_active bool);
        CREATE TABLE workflow_recordings (id serial PRIMARY KEY, organization_id int, recording_id text, transcript text, storage_key text, storage_backend text, is_active bool);
        INSERT INTO workflow_recordings (id, organization_id, recording_id, transcript, storage_key, storage_backend, is_active)
          VALUES (5, 3, 'greet', 'Namaste!', 'k', 'minio', true);
        INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{
          "llm": {"provider":"openai","api_key":"sk","model":"m"}, "stt": {"provider":"sarvam","api_key":"k"}, "tts": {"provider":"sarvam","api_key":"k"}}');
        INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3), (43, 7, 3);
        INSERT INTO workflow_definitions (workflow_id, workflow_json, is_current) VALUES
          (42, '{"nodes":[{"id":"1","type":"startCall","data":{"name":"Start","prompt":"v1, caller {{caller_number}}.","is_start":true}}]}', true),
          (43, '{"nodes":[{"id":"1","type":"startCall","data":{"name":"Start","prompt":"p","is_start":true,"greeting_type":"audio","greeting_recording_id":"5"}}]}', true);
        "#;

    fn caller(n: &str) -> Map<String, Value> {
        serde_json::json!({ "caller_number": n }).as_object().unwrap().clone()
    }

    fn start_prompt(w: &LoadedWorkflow) -> &str {
        &w.workflow.nodes[w.workflow.start].prompt
    }

    /// With the cache on, calls reuse one read, yet each gets its own variables; a campaign's start reads afresh.
    #[tokio::test]
    async fn the_workflow_cache_reuses_the_rows_and_renders_each_calls_variables() {
        let Some((mut store, _)) = Store::for_test("t_wf_cache", CACHE_SCHEMA).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let reads = || store.reads.load(std::sync::atomic::Ordering::Relaxed);
        // Off (the default): one read per call, as before.
        store.workflow(42, &caller("1")).await.unwrap();
        store.workflow(42, &caller("1")).await.unwrap();
        assert_eq!(reads(), 2);

        store.cache_workflows(Duration::from_secs(60));
        let store = store;
        let reads = || store.reads.load(std::sync::atomic::Ordering::Relaxed);
        let a = store.workflow(42, &caller("111")).await.unwrap();
        let db = store.db().await.unwrap();
        db.execute(
            "UPDATE workflow_definitions SET workflow_json = replace(workflow_json::text, 'v1', 'v2')::jsonb WHERE workflow_id = 42",
            &[],
        )
        .await
        .unwrap();
        drop(db);
        let b = store.workflow(42, &caller("222")).await.unwrap();
        assert_eq!(start_prompt(&a), "v1, caller 111.");
        assert_eq!(start_prompt(&b), "v1, caller 222.", "the rows came from the cache; the caller's number is this call's");
        assert_eq!(reads(), 3, "one read for both calls");

        store.warm_workflow(42).await;
        assert_eq!(reads(), 4, "a campaign's start reads afresh");
        assert_eq!(start_prompt(&store.workflow(42, &caller("333")).await.unwrap()), "v2, caller 333.");
        assert_eq!(reads(), 4, "and that read is what the next calls use");
    }

    /// Calls that find the cache empty at the same moment (a campaign's first dials) share one read.
    #[tokio::test]
    async fn calls_arriving_together_share_one_read() {
        let Some((mut store, _)) = Store::for_test("t_wf_cache_herd", CACHE_SCHEMA).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        store.cache_workflows(Duration::from_secs(60));
        let loads: Vec<_> = (0..20)
            .map(|i| {
                let store = store.clone();
                tokio::spawn(async move { store.workflow(42, &caller(&i.to_string())).await })
            })
            .collect();
        for (i, l) in loads.into_iter().enumerate() {
            assert_eq!(start_prompt(&l.await.unwrap().unwrap()), format!("v1, caller {i}."));
        }
        assert_eq!(store.reads.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    /// A failed read, or one whose recording didn't load, is not kept: the next call reads again.
    #[tokio::test]
    async fn a_failed_or_partial_read_is_not_cached() {
        let Some((mut store, _)) = Store::for_test("t_wf_cache_fail", CACHE_SCHEMA).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        store.cache_workflows(Duration::from_secs(60));
        let reads = || store.reads.load(std::sync::atomic::Ordering::Relaxed);
        assert!(store.workflow(999, &Map::new()).await.is_err());
        assert!(store.workflow(999, &Map::new()).await.is_err());
        assert_eq!(reads(), 2, "not found is not remembered");
        // Workflow 43's greeting is a recording, and this store has no MinIO: the clip can't load.
        let w = store.workflow(43, &Map::new()).await.unwrap();
        assert!(w.warnings.iter().any(|x| x.contains("recordings unavailable")), "{:?}", w.warnings);
        store.workflow(43, &Map::new()).await.unwrap();
        assert_eq!(reads(), 4, "a read missing a clip is tried again");
    }

    /// Recordings end to end: rows in Postgres, objects in (a fake) MinIO, ffmpeg
    /// conversion and silence trimming, then the clips wired into the workflow.
    /// Needs `DOGRAH_TEST_DB_URL` and ffmpeg.
    #[tokio::test]
    async fn recordings_become_clips_in_the_workflow() {
        use crate::{agent::recorder::wav, testkit::mock_minio_objects};
        let tone = |ms: usize, v: i16| -> Vec<u8> { (0..16 * ms).flat_map(|_| v.to_le_bytes()).collect() };
        // 100ms of silence, 200ms of sound, 100ms of silence: trimming keeps the 200ms.
        let file = wav(&[tone(100, 0), tone(200, 5000), tone(100, 0)].concat());
        let endpoint = mock_minio_objects(vec![
            ("/voice-audio/recordings/greet.wav".into(), file.clone()),
            ("/voice-audio/recordings/offer.wav".into(), file),
        ])
        .await;

        let Some((mut store, _)) = Store::for_test(
            "t_recordings",
            r#"
            CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int, released_definition_id int, template_context_variables jsonb);
            CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb, template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            CREATE TABLE tools (tool_uuid uuid, organization_id int, name text, description text, category text, status text, definition jsonb);
            CREATE TABLE external_credentials (credential_uuid varchar, organization_id int, credential_type text, credential_data jsonb, is_active bool);
            CREATE TABLE workflow_recordings (id serial PRIMARY KEY, organization_id int, recording_id text, transcript text, storage_key text, storage_backend text, is_active bool);
            INSERT INTO workflow_recordings (id, organization_id, recording_id, transcript, storage_key, storage_backend, is_active) VALUES
              (5, 3, 'greet', 'Namaste!', 'recordings/greet.wav', 'minio', true),
              (6, 3, 'offer', 'Our offer.', 'recordings/offer.wav', 'minio', true),
              (7, 3, 'old', 'Old.', 'recordings/old.wav', 'minio', false);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{
              "llm": {"provider":"openai","api_key":"sk","model":"m"},
              "stt": {"provider":"sarvam","api_key":"k"}, "tts": {"provider":"sarvam","api_key":"k"}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, is_current) VALUES (42, '{"nodes":[
                {"id":"1","type":"startCall","data":{"name":"Start","prompt":"Reply with RECORDING_ID: offer when asked.","is_start":true,
                   "greeting_type":"audio","greeting_recording_id":"5"}},
                {"id":"2","type":"agentNode","data":{"name":"Main","prompt":"Plain prompt."}}],
              "edges":[{"source":"1","target":"2","data":{"label":"Go","condition":"c","transition_speech_type":"audio","transition_speech_recording_id":6}},
                       {"source":"2","target":"1","data":{"label":"Back","condition":"c","transition_speech_type":"audio","transition_speech_recording_id":7}}]}', true);
            "#,
        )
        .await
        else {
            eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
            return;
        };
        store.use_storage(crate::dograh::storage::Storage {
            endpoint,
            access_key: "a".into(),
            secret_key: "b".into(),
            bucket: "voice-audio".into(),
            secure: false,
        });

        let w = store.workflow(42, &Map::new()).await.unwrap();
        let start = &w.workflow.nodes[w.workflow.start];
        let greeting = start.greeting_clip.as_ref().expect("the audio greeting is a clip");
        assert_eq!((greeting.id.as_str(), greeting.transcript.as_str()), ("greet", "Namaste!"));
        assert_eq!(greeting.pcm.len(), 200 * 32, "leading and trailing silence trimmed, 200ms kept");
        assert!(start.greeting.is_empty());

        // The start prompt names RECORDING_ID: -> response-mode instructions and the by-id clips.
        assert!(start.prompt.contains("RESPONSE MODE INSTRUCTIONS - MANDATORY FORMAT"));
        let clips = start.clips.as_ref().expect("recording response mode");
        assert!(clips.contains_key("offer") && clips.contains_key("greet") && !clips.contains_key("old"), "active recordings only");
        assert!(w.workflow.nodes[1].clips.is_none() && !w.workflow.nodes[1].prompt.contains("RESPONSE MODE"));

        // Transitions: an available recording plays; an inactive one says nothing, with a warning.
        assert_eq!(start.edges[0].speech_clip.as_ref().map(|c| c.id.as_str()), Some("offer"));
        assert!(w.workflow.nodes[1].edges[0].speech_clip.is_none());
        assert_eq!(
            w.warnings,
            ["recording 7 not found or not active", r#"edge "Back": transition recording unavailable; nothing is said"#]
        );
    }

    /// A workflow load must never hold a connection while it loads the clips, or wait for a second one while
    /// holding the first: with every connection held by a load that wants another, nothing moves until the wait
    /// runs out. Pool of 2, six calls starting at once, a cold clip cache (a slow download): all six get their clips.
    #[tokio::test]
    async fn loading_workflows_with_clips_never_needs_a_second_connection_while_holding_one() {
        use crate::{agent::recorder::wav, testkit::mock_minio_objects_slow};
        let tone = |ms: usize, v: i16| -> Vec<u8> { (0..16 * ms).flat_map(|_| v.to_le_bytes()).collect() };
        let file = wav(&[tone(100, 0), tone(200, 5000), tone(100, 0)].concat());
        // Keys no earlier run cached on disk: the clips are downloaded now, slowly.
        let tag = format!("{:x}", rand::random::<u64>());
        let (greet, offer) = (format!("recordings/greet-{tag}.wav"), format!("recordings/offer-{tag}.wav"));
        let endpoint = mock_minio_objects_slow(
            vec![(format!("/voice-audio/{greet}"), file.clone()), (format!("/voice-audio/{offer}"), file)],
            Duration::from_millis(300),
        )
        .await;

        let Some((mut store, _)) = Store::for_test_pool(
            "t_pool_nesting",
            &format!(
                r#"
            CREATE TABLE workflows (id serial PRIMARY KEY, user_id int, organization_id int, released_definition_id int, template_context_variables jsonb);
            CREATE TABLE workflow_definitions (id serial PRIMARY KEY, workflow_id int, workflow_json jsonb, template_context_variables jsonb, workflow_configurations jsonb, is_current bool);
            CREATE TABLE user_configurations (id serial PRIMARY KEY, user_id int, configuration jsonb);
            CREATE TABLE tools (tool_uuid uuid, organization_id int, name text, description text, category text, status text, definition jsonb);
            CREATE TABLE external_credentials (credential_uuid varchar, organization_id int, credential_type text, credential_data jsonb, is_active bool);
            CREATE TABLE workflow_recordings (id serial PRIMARY KEY, organization_id int, recording_id text, transcript text, storage_key text, storage_backend text, is_active bool);
            INSERT INTO workflow_recordings (id, organization_id, recording_id, transcript, storage_key, storage_backend, is_active) VALUES
              (5, 3, 'greet', 'Namaste!', '{greet}', 'minio', true), (6, 3, 'offer', 'Our offer.', '{offer}', 'minio', true);
            INSERT INTO user_configurations (user_id, configuration) VALUES (7, '{{
              "llm": {{"provider":"openai","api_key":"sk","model":"m"}},
              "stt": {{"provider":"sarvam","api_key":"k"}}, "tts": {{"provider":"sarvam","api_key":"k"}}}}');
            INSERT INTO workflows (id, user_id, organization_id) VALUES (42, 7, 3);
            INSERT INTO workflow_definitions (workflow_id, workflow_json, is_current) VALUES (42, '{{"nodes":[
                {{"id":"1","type":"startCall","data":{{"name":"Start","prompt":"Reply with RECORDING_ID: offer when asked.","is_start":true,
                   "greeting_type":"audio","greeting_recording_id":"5"}}}}]}}', true);
            "#
            ),
            2,
            Duration::from_secs(2),
        )
        .await
        else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        store.use_storage(crate::dograh::storage::Storage {
            endpoint,
            access_key: "a".into(),
            secret_key: "b".into(),
            bucket: "voice-audio".into(),
            secure: false,
        });

        let started = std::time::Instant::now();
        let loads: Vec<_> = (0..6)
            .map(|_| {
                let store = store.clone();
                tokio::spawn(async move { store.workflow(42, &Map::new()).await })
            })
            .collect();
        for l in loads {
            let w = l.await.unwrap().expect("the workflow loads");
            assert!(w.warnings.iter().all(|x| !x.contains("recordings unavailable")), "{:?}", w.warnings);
            assert!(w.workflow.nodes[w.workflow.start].greeting_clip.is_some(), "the clip was loaded");
        }
        assert!(started.elapsed() < Duration::from_millis(1800), "no load waited for the pool: {:?}", started.elapsed());
    }
}
