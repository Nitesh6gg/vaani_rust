//! Trunk routing by caller ID. The company's `sip_trunks` table (in Dograh's Postgres) lists which
//! service group owns each CLI range (`callerid_start`..`callerid_end`) and `asterisk_peer`, the Asterisk
//! peer that reaches it. A call goes out through the peer that owns its caller ID: the FreeSWITCH behind a
//! peer refuses a CLI outside its own ranges (404, Q.850 cause 3). A caller ID no row owns goes out on the
//! organization's `outbound_trunk`, as before. The table is read at most once a minute.
//!
//! A routed call is also written the way its trunk takes it: the callee as `dial_prefix` + its last ten
//! digits (FreeSWITCH wants `0` + 10 digits), and the caller ID with its ten digits as the display name
//! (`"7313744524" <+917313744524>`). The peer's `fromuser` overwrites the From user, so the name is the
//! only place the CLI reaches FreeSWITCH, and FreeSWITCH routes on it.

use super::{Store, outbound::DialSettings, store::Cached};
use anyhow::{Context, Result};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

/// How long a read of the table is used before it is read again.
const RELOAD_EVERY: Duration = Duration::from_secs(60);
/// After a failed first read, how long before the next try.
const RETRY_EVERY: Duration = Duration::from_secs(5);
const WARN_EVERY: Duration = Duration::from_secs(600);
const LOAD_TIMEOUT: Duration = Duration::from_secs(3);

/// One row with a peer and a valid range. A disabled row still owns its range: a CLI in it is refused, not
/// sent to another trunk (the FreeSWITCH behind the organization's trunk would answer 404 for it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trunk {
    pub name: String,
    pub peer: String,
    pub disabled: bool,
    /// Put before the callee's last ten digits (`0`); empty: the number as the organization dials it.
    pub prefix: String,
    start: u64,
    end: u64,
}

#[derive(Debug, Default)]
pub struct TrunkTable(Vec<Trunk>);

/// The table's cache: when it was last read (`None`: never), the last good copy (`None`: no read has worked
/// yet), and when each warning was last logged.
#[derive(Default)]
pub struct TrunkState {
    pub(crate) at: Option<Instant>,
    table: Option<Arc<TrunkTable>>,
    warned: HashMap<String, Instant>,
}
pub(crate) type TrunkCache = Arc<tokio::sync::Mutex<TrunkState>>;

/// What to do with a call from a given caller ID.
#[derive(Debug, PartialEq, Eq)]
pub enum Route {
    /// Dial this endpoint with this caller ID; `trunk` names the row (or `org` for the organization's own trunk).
    Dial { endpoint: String, caller_id: String, trunk: String },
    /// The row that owns this caller ID is disabled: do not dial from it.
    Blocked(String),
    /// The table has never been read (database trouble): dialing now could use the wrong trunk. Try later.
    Unavailable,
}

/// A number as the table stores it: its digits, the last ten (so `07313744524`, `+917313744524` and a
/// quoted `"7313744524"` are the same number).
fn number(s: &str) -> Option<u64> {
    last10(s).parse().ok()
}

/// The last ten digits of `s` (all of them when it has fewer).
fn last10(s: &str) -> String {
    let d: String = s.chars().filter(char::is_ascii_digit).collect();
    d[d.len().saturating_sub(10)..].to_string()
}

/// The caller ID with its ten digits as the display name. One already written with a name (quotes or `<`)
/// is sent as it is.
fn with_name(cli: &str) -> String {
    if cli.contains('"') || cli.contains('<') { cli.to_string() } else { format!("\"{}\" <{cli}>", last10(cli)) }
}

/// `is_disabled` as text, whatever its column type: 1, true, t, or a bit string with a 1 in it.
fn is_on(s: &str) -> bool {
    let s = s.trim().to_ascii_lowercase();
    s.contains('1') || s == "t" || s == "true"
}

impl TrunkTable {
    /// Rows of (service_group, asterisk_peer, callerid_start, callerid_end, is_disabled, dial_prefix), as
    /// text. Rows without a peer or a valid range are left out.
    pub fn from_rows<I: IntoIterator<Item = [String; 6]>>(rows: I) -> Self {
        Self(
            rows.into_iter()
                .filter_map(|[name, peer, start, end, disabled, prefix]| {
                    let (peer, start, end) = (peer.trim().to_string(), number(&start)?, number(&end)?);
                    let (disabled, prefix) = (is_on(&disabled), prefix.trim().to_string());
                    (!peer.is_empty() && start <= end).then_some(Trunk { name, peer, disabled, prefix, start, end })
                })
                .collect(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The row that owns caller ID `cli`. Where ranges overlap, the narrowest wins; a tie goes to the
    /// lowest start, then the name, so the answer does not depend on the order the database returned rows in.
    pub fn for_cli(&self, cli: &str) -> Option<&Trunk> {
        let n = number(cli)?;
        self.0
            .iter()
            .filter(|t| t.start <= n && n <= t.end)
            .min_by(|a, b| (a.end - a.start, a.start, &a.name).cmp(&(b.end - b.start, b.start, &b.name)))
    }
}

impl Store {
    /// The trunk table: read again when the last read is a minute old, or `RETRY_EVERY` after a failed one.
    /// A failed read keeps the last good copy; `None` only while none has ever been read. A database without
    /// the table at all (no trunk routing in use) reads as an empty one.
    pub async fn trunks(&self) -> Option<Arc<TrunkTable>> {
        let mut c = self.trunks.lock().await;
        let every = if c.table.is_some() { RELOAD_EVERY } else { RETRY_EVERY };
        if c.at.is_none_or(|t| t.elapsed() >= every) {
            let r = tokio::time::timeout(LOAD_TIMEOUT, self.load_trunks()).await.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out")));
            c.at = Some(Instant::now());
            match r {
                Ok(t) => {
                    tracing::debug!(component = "trunks", event = "trunk.loaded", trunks = t.0.len(), "trunk table read");
                    c.table = Some(Arc::new(t));
                }
                Err(e) => {
                    let missing = e
                        .chain()
                        .filter_map(|e| e.downcast_ref::<tokio_postgres::Error>())
                        .any(|e| e.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE));
                    if missing {
                        tracing::info!(
                            component = "trunks",
                            event = "trunk.no_table",
                            "no sip_trunks table; every call uses the organization's trunk"
                        );
                        c.table = Some(Arc::new(TrunkTable::default()));
                    } else if c.warn("load", Duration::from_secs(60)) {
                        tracing::warn!(component = "trunks", event = "trunk.load_failed", error = %format!("{e:#}"),
                            kept = c.table.as_ref().map(|t| t.0.len()), "could not read sip_trunks; keeping the last copy");
                    }
                }
            }
        }
        c.table.clone()
    }

    async fn load_trunks(&self) -> Result<TrunkTable> {
        let db = self.db().await?;
        let rows = db
            .query(
                "SELECT COALESCE(service_group::text, ''), COALESCE(asterisk_peer::text, ''), COALESCE(callerid_start::text, ''),
                        COALESCE(callerid_end::text, ''), COALESCE(is_disabled::text, '0'),
                        COALESCE(to_jsonb(s)->>'dial_prefix', '')
                 FROM sip_trunks s",
                &[],
            )
            .await
            .context("dograh: read sip_trunks")?;
        Ok(TrunkTable::from_rows(rows.iter().map(|r| std::array::from_fn::<String, 6, _>(|i| r.get::<_, String>(i)))))
    }

    /// How to dial `number` from `caller`: through the peer that owns `caller` in sip_trunks, else on the
    /// organization's own trunk; not at all from a CLI whose row is disabled, or before the table has been read.
    pub async fn route(&self, settings: &DialSettings, number: &str, caller: &str) -> Route {
        let Some(table) = self.trunks().await else {
            return Route::Unavailable;
        };
        match table.for_cli(caller) {
            Some(t) if t.disabled => {
                if self.trunks.lock().await.warn(&format!("blocked:{caller}"), WARN_EVERY) {
                    tracing::warn!(component = "trunks", event = "trunk.blocked", caller_id = %caller, trunk = %t.name,
                        "the sip_trunks row that owns this caller ID is disabled; not dialing from it");
                }
                Route::Blocked(t.name.clone())
            }
            Some(t) => {
                tracing::debug!(component = "trunks", event = "trunk.routed", caller_id = %caller, trunk = %t.name, peer = %t.peer, "caller ID routed");
                let endpoint = if t.prefix.is_empty() || number.contains('/') {
                    settings.endpoint_via(number, &t.peer)
                } else {
                    settings.endpoint_via(&format!("{}{}", t.prefix, last10(number)), &t.peer)
                };
                Route::Dial { endpoint, caller_id: with_name(caller), trunk: t.name.clone() }
            }
            None => {
                if !table.is_empty() && self.trunks.lock().await.warn(&format!("no_route:{caller}"), WARN_EVERY) {
                    tracing::warn!(component = "trunks", event = "trunk.no_route", caller_id = %caller, fallback = %settings.trunk,
                        "no sip_trunks row owns this caller ID; dialing on the organization's trunk");
                }
                Route::Dial { endpoint: settings.endpoint(number), caller_id: caller.to_string(), trunk: "org".into() }
            }
        }
    }
}

impl TrunkState {
    /// True when `key` has not been warned about for `every` (and records that it now has): a campaign
    /// dialing thousands of contacts from one bad number logs once, not once per contact.
    fn warn(&mut self, key: &str, every: Duration) -> bool {
        if self.warned.get(key).is_some_and(|t| t.elapsed() < every) {
            return false;
        }
        self.warned.insert(key.to_string(), Instant::now());
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(name: &str, peer: &str, start: &str, end: &str, disabled: &str) -> [String; 6] {
        [name, peer, start, end, disabled, ""].map(String::from)
    }

    fn table() -> TrunkTable {
        TrunkTable::from_rows([
            row("IND-V7", "voice_agent_230", "7313744424", "7313745424", "0"),
            row("IND-V8", "voice_agent_241", "7315176171", "7315176566", "false"),
            row("WIDE", "wide_peer", "7313700000", "7313799999", "0"),
            row("OFF", "off_peer", "7969454000", "7969455999", "1"),
            row("OFF-BIT", "off_peer", "7969723000", "7969724999", "00000001"),
            row("NOPEER", "", "1408365531", "1408366030", "0"),
            row("BACKWARDS", "x", "200", "100", "0"),
        ])
    }

    #[test]
    fn a_caller_id_routes_to_the_peer_that_owns_it() {
        let t = table();
        assert_eq!(t.for_cli("7315176171").map(|t| t.peer.as_str()), Some("voice_agent_241"), "the range's first number");
        assert_eq!(t.for_cli("7315176566").map(|t| t.peer.as_str()), Some("voice_agent_241"), "and its last");
        assert_eq!(t.for_cli("7315176567"), None, "one past the end");
    }

    #[test]
    fn every_way_of_writing_the_number_matches() {
        let t = table();
        for cli in ["7313744524", "07313744524", "+917313744524", "917313744524", "\"7313744524\"", " 7313744524 "] {
            assert_eq!(t.for_cli(cli).map(|t| t.peer.as_str()), Some("voice_agent_230"), "{cli}");
        }
        assert_eq!(t.for_cli(""), None);
    }

    #[test]
    fn overlapping_ranges_go_to_the_narrowest() {
        let t = table();
        assert_eq!(t.for_cli("7313744524").map(|t| t.name.as_str()), Some("IND-V7"), "inside both IND-V7 and WIDE");
        assert_eq!(t.for_cli("7313790000").map(|t| t.name.as_str()), Some("WIDE"), "only WIDE");
    }

    #[test]
    fn disabled_rows_keep_their_range_and_rows_without_a_peer_or_range_are_dropped() {
        let t = table();
        assert!(t.for_cli("7969454500").unwrap().disabled, "disabled (1)");
        assert!(t.for_cli("7969723500").unwrap().disabled, "disabled (bit string)");
        assert!(!t.for_cli("7313744524").unwrap().disabled);
        assert_eq!(t.for_cli("1408365600"), None, "no asterisk_peer");
        assert_eq!(t.for_cli("150"), None, "start after end");
        assert_eq!(t.0.len(), 5);
        assert!(TrunkTable::default().is_empty());
    }

    /// The cache and `route` against a real Postgres.
    fn settings() -> DialSettings {
        DialSettings { trunk: "carrier".into(), ..Default::default() }
    }

    #[tokio::test]
    async fn route_end_to_end_and_the_cache() {
        // `is_disabled` missing: the first reads fail (not "no table").
        let sql = "CREATE TABLE sip_trunks (service_group text, asterisk_peer text, callerid_start bigint, callerid_end bigint);
            INSERT INTO sip_trunks VALUES ('A', 'peer_a', 731000, 731999);";
        let Some((store, _)) = Store::for_test("t_trunks_route", sql).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let s = settings();
        assert_eq!(store.route(&s, "9876543210", "0731111").await, Route::Unavailable, "never read: do not guess");
        // Within the retry window the failed read is not repeated, even once the table is fixed ...
        let db = store.db().await.unwrap();
        db.batch_execute(
            "ALTER TABLE sip_trunks ADD COLUMN is_disabled int DEFAULT 0; INSERT INTO sip_trunks VALUES ('B', 'peer_b', 732000, 732999, 1)",
        )
        .await
        .unwrap();
        drop(db);
        assert_eq!(store.route(&s, "9876543210", "0731111").await, Route::Unavailable);
        // ... and read again once it has passed.
        store.trunks.lock().await.at = None;
        let want =
            Route::Dial { endpoint: "PJSIP/9876543210@peer_a".into(), caller_id: "\"0731111\" <0731111>".into(), trunk: "A".into() };
        assert_eq!(store.route(&s, "9876543210", "0731111").await, want);
        assert_eq!(store.route(&s, "9876543210", "0732222").await, Route::Blocked("B".into()), "a disabled row's number is refused");
        assert_eq!(
            store.route(&s, "9876543210", "0739999").await,
            Route::Dial { endpoint: "PJSIP/9876543210@carrier".into(), caller_id: "0739999".into(), trunk: "org".into() },
            "no row: the organization's trunk and the caller ID as configured"
        );
        // A later failed read keeps the last copy.
        let db = store.db().await.unwrap();
        db.batch_execute("ALTER TABLE sip_trunks RENAME TO sip_trunks_gone; CREATE TABLE sip_trunks (x int)").await.unwrap();
        drop(db);
        store.trunks.lock().await.at = None;
        assert_eq!(store.route(&s, "9876543210", "0731111").await, want, "database trouble does not change routing");
    }

    #[tokio::test]
    async fn a_database_without_the_table_uses_the_organizations_trunk() {
        let Some((store, _)) = Store::for_test("t_trunks_none", "SELECT 1").await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let r = store.route(&settings(), "9876543210", "0731111").await;
        assert_eq!(r, Route::Dial { endpoint: "PJSIP/9876543210@carrier".into(), caller_id: "0731111".into(), trunk: "org".into() });
    }

    /// A row with a dial_prefix dials prefix + the callee's ten digits, whatever form the contact was entered in;
    /// every routed call sends the caller ID's ten digits as the display name.
    #[tokio::test]
    async fn a_routed_call_is_written_the_way_its_trunk_takes_it() {
        let sql = "CREATE TABLE sip_trunks (service_group text, asterisk_peer text, callerid_start bigint, callerid_end bigint,
                is_disabled int, dial_prefix varchar(10));
            INSERT INTO sip_trunks VALUES ('IND-V7', 'voice_agent_230', 7313744424, 7313745424, 0, '0'),
                ('S225', 'server225', 7317185738, 7317185739, 0, NULL);";
        let Some((store, _)) = Store::for_test("t_trunks_format", sql).await else {
            return eprintln!("skipped: DOGRAH_TEST_DB_URL not set");
        };
        let s = DialSettings { technology: "SIP".into(), trunk: "carrier".into(), strip_prefix: "+91".into(), ..Default::default() };
        for callee in ["+918448805135", "08448805135", "8448805135", "+9108448805135"] {
            let want = Route::Dial {
                endpoint: "SIP/08448805135@voice_agent_230".into(),
                caller_id: "\"7313744524\" <+917313744524>".into(),
                trunk: "IND-V7".into(),
            };
            assert_eq!(store.route(&s, callee, "+917313744524").await, want, "{callee}");
        }
        let want = Route::Dial {
            endpoint: "SIP/8448805135@server225".into(),
            caller_id: "\"7317185738\" <+917317185738>".into(),
            trunk: "S225".into(),
        };
        assert_eq!(store.route(&s, "+918448805135", "+917317185738").await, want, "no dial_prefix: the number as before");
        let quoted = store.route(&s, "+918448805135", "\"7313744524\"").await;
        assert!(matches!(&quoted, Route::Dial { caller_id, .. } if caller_id == "\"7313744524\""), "already named: {quoted:?}");
    }

    #[test]
    fn caller_ids_get_their_ten_digits_as_the_name() {
        assert_eq!(with_name("+917313744524"), "\"7313744524\" <+917313744524>");
        assert_eq!(with_name("07313744524"), "\"7313744524\" <07313744524>");
        assert_eq!(with_name("\"7313744524\" <7313744524>"), "\"7313744524\" <7313744524>");
        assert_eq!(last10("+91 84488-05135"), "8448805135");
        assert_eq!(last10("911"), "911");
    }

    #[test]
    fn ties_do_not_depend_on_row_order() {
        let (a, b) = (row("B", "pb", "100", "200", "0"), row("A", "pa", "100", "200", "0"));
        for rows in [[a.clone(), b.clone()], [b, a]] {
            assert_eq!(TrunkTable::from_rows(rows).for_cli("150").unwrap().name, "A");
        }
    }
}
