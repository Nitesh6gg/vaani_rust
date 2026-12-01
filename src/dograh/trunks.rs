//! Trunk routing by caller ID. The company's `sip_trunks` table (in Dograh's Postgres) lists which
//! service group owns each CLI range (`callerid_start`..`callerid_end`) and `asterisk_peer`, the Asterisk
//! peer that reaches it. A call goes out through the peer that owns its caller ID: the FreeSWITCH behind a
//! peer refuses a CLI outside its own ranges (404, Q.850 cause 3). A caller ID no row owns goes out on the
//! organization's `outbound_trunk`, as before. The table is read at most once a minute.

use super::{Store, outbound::DialSettings, store::Cached};
use anyhow::{Context, Result};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// How long a read of the table is used before it is read again.
const RELOAD_EVERY: Duration = Duration::from_secs(60);
const LOAD_TIMEOUT: Duration = Duration::from_secs(3);

/// One usable row: enabled, with a peer and a valid range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trunk {
    pub name: String,
    pub peer: String,
    start: u64,
    end: u64,
}

#[derive(Debug, Default)]
pub struct TrunkTable(Vec<Trunk>);

/// The table's cache: when it was last read, and what was read.
pub(crate) type TrunkCache = Arc<tokio::sync::Mutex<(Option<Instant>, Arc<TrunkTable>)>>;

/// A number as the table stores it: its digits, the last ten (so `07313744524`, `+917313744524` and a
/// quoted `"7313744524"` are the same number).
fn number(s: &str) -> Option<u64> {
    let d: String = s.chars().filter(char::is_ascii_digit).collect();
    d[d.len().saturating_sub(10)..].parse().ok()
}

/// `is_disabled` as text, whatever its column type: 1, true, t, or a bit string with a 1 in it.
fn is_on(s: &str) -> bool {
    let s = s.trim().to_ascii_lowercase();
    s.contains('1') || s == "t" || s == "true"
}

impl TrunkTable {
    /// Rows of (service_group, asterisk_peer, callerid_start, callerid_end, is_disabled), as text. Disabled
    /// rows, rows without a peer and rows without a valid range are left out.
    pub fn from_rows<I: IntoIterator<Item = [String; 5]>>(rows: I) -> Self {
        Self(
            rows.into_iter()
                .filter_map(|[name, peer, start, end, disabled]| {
                    let (peer, start, end) = (peer.trim().to_string(), number(&start)?, number(&end)?);
                    (!peer.is_empty() && start <= end && !is_on(&disabled)).then_some(Trunk { name, peer, start, end })
                })
                .collect(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The trunk that owns caller ID `cli`. Where ranges overlap, the narrowest wins.
    pub fn for_cli(&self, cli: &str) -> Option<&Trunk> {
        let n = number(cli)?;
        self.0.iter().filter(|t| t.start <= n && n <= t.end).min_by_key(|t| t.end - t.start)
    }
}

impl Store {
    /// The trunk table, read again when the last read is a minute old. A failed read keeps the last good
    /// one (empty before the first), so a database problem never stops calls.
    pub async fn trunks(&self) -> Arc<TrunkTable> {
        let mut c = self.trunks.lock().await;
        if c.0.is_none_or(|t| t.elapsed() >= RELOAD_EVERY) {
            c.0 = Some(Instant::now());
            match tokio::time::timeout(LOAD_TIMEOUT, self.load_trunks()).await.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out"))) {
                Ok(t) => {
                    tracing::debug!(component = "trunks", event = "trunk.loaded", trunks = t.0.len(), "trunk table read");
                    c.1 = Arc::new(t);
                }
                Err(e) => tracing::warn!(component = "trunks", event = "trunk.load_failed", error = %format!("{e:#}"),
                    kept = c.1.0.len(), "could not read sip_trunks; keeping the last copy"),
            }
        }
        c.1.clone()
    }

    async fn load_trunks(&self) -> Result<TrunkTable> {
        let db = self.db().await?;
        let rows = db
            .query(
                "SELECT COALESCE(service_group::text, ''), COALESCE(asterisk_peer::text, ''), COALESCE(callerid_start::text, ''),
                        COALESCE(callerid_end::text, ''), COALESCE(is_disabled::text, '0')
                 FROM sip_trunks",
                &[],
            )
            .await
            .context("dograh: read sip_trunks")?;
        Ok(TrunkTable::from_rows(rows.iter().map(|r| std::array::from_fn::<String, 5, _>(|i| r.get::<_, String>(i)))))
    }

    /// The dial string for `number` called from `caller`: through the peer that owns `caller` in
    /// sip_trunks, else the organization's own trunk.
    pub async fn route(&self, settings: &DialSettings, number: &str, caller: &str) -> String {
        let table = self.trunks().await;
        match table.for_cli(caller) {
            Some(t) => {
                tracing::debug!(component = "trunks", event = "trunk.routed", caller_id = %caller, trunk = %t.name, peer = %t.peer, "caller ID routed");
                settings.endpoint_via(number, &t.peer)
            }
            None => {
                if !table.is_empty() {
                    tracing::warn!(component = "trunks", event = "trunk.no_route", caller_id = %caller, fallback = %settings.trunk,
                        "no sip_trunks row owns this caller ID; dialing on the organization's trunk");
                }
                settings.endpoint(number)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(name: &str, peer: &str, start: &str, end: &str, disabled: &str) -> [String; 5] {
        [name, peer, start, end, disabled].map(String::from)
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
    fn disabled_rows_and_rows_without_a_peer_or_range_are_not_used() {
        let t = table();
        assert_eq!(t.for_cli("7969454500"), None, "disabled (1)");
        assert_eq!(t.for_cli("7969723500"), None, "disabled (bit string)");
        assert_eq!(t.for_cli("1408365600"), None, "no asterisk_peer");
        assert_eq!(t.for_cli("150"), None, "start after end");
        assert_eq!(t.0.len(), 3);
        assert!(TrunkTable::default().is_empty());
    }
}
