//! The SIP peers we dial (`SIP_PEERS`, a JSON file), and a per-peer INVITE rate cap.

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::HashMap;
use tokio::sync::Mutex;
use tokio::time::{Duration, Instant};

/// One peer, by the name a trunk's `asterisk_peer` gives it. The From/Contact fields default to what chan_sip
/// sends with nothing configured (the caller id as user, our address as host).
#[derive(Debug, Deserialize)]
pub struct Peer {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub from_user: String,
    #[serde(default)]
    pub from_host: String,
    #[serde(default)]
    pub contact_user: String,
    #[serde(default)]
    pub invite_rate: Option<u32>,
}

pub struct Peers {
    by_name: HashMap<String, (Peer, RateLimiter)>,
}

impl Peers {
    pub fn load(path: &str, default_rate: u32) -> Result<Self> {
        let json = std::fs::read_to_string(path).with_context(|| format!("SIP_PEERS: reading {path}"))?;
        Self::from_json(&json, default_rate).with_context(|| format!("SIP_PEERS: {path}"))
    }

    pub fn from_json(json: &str, default_rate: u32) -> Result<Self> {
        let peers: HashMap<String, Peer> = serde_json::from_str(json).context("not a peers file")?;
        if peers.is_empty() {
            bail!("no peers");
        }
        let mut by_name = HashMap::new();
        for (name, peer) in peers {
            let rate = peer.invite_rate.unwrap_or(default_rate);
            if peer.host.parse::<std::net::IpAddr>().is_err() || peer.port == 0 || rate == 0 {
                bail!("peer {name:?}: host must be an IP address, port and invite_rate non-zero");
            }
            by_name.insert(name, (peer, RateLimiter::new(rate)));
        }
        Ok(Self { by_name })
    }

    /// The peers' addresses: the only sources whose INVITEs are answered.
    pub fn ips(&self) -> std::collections::HashSet<std::net::IpAddr> {
        self.by_name.values().filter_map(|(p, _)| p.host.parse().ok()).collect()
    }

    pub fn len(&self) -> usize {
        self.by_name.len()
    }

    pub fn get(&self, name: &str) -> Option<(&Peer, &RateLimiter)> {
        self.by_name.get(name).map(|(p, l)| (p, l))
    }
}

/// A token bucket: up to `per_second` at once, refilled continuously. Waiters queue in order (the mutex is fair).
pub struct RateLimiter {
    per_second: f64,
    state: Mutex<(f64, Instant)>,
}

impl RateLimiter {
    pub fn new(per_second: u32) -> Self {
        let per_second = per_second.max(1) as f64;
        Self { per_second, state: Mutex::new((per_second, Instant::now())) }
    }

    pub async fn acquire(&self) {
        let mut state = self.state.lock().await;
        let refill = |(tokens, at): &mut (f64, Instant), rate: f64| {
            let now = Instant::now();
            *tokens = (*tokens + now.duration_since(*at).as_secs_f64() * rate).min(rate);
            *at = now;
        };
        refill(&mut state, self.per_second);
        if state.0 < 1.0 {
            tokio::time::sleep(Duration::from_secs_f64((1.0 - state.0) / self.per_second)).await;
            refill(&mut state, self.per_second);
        }
        state.0 = (state.0 - 1.0).max(0.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;

    const SPEC_EXAMPLE_JSON: &str = r#"{ "server225": { "host": "192.168.26.225", "port": 50660 },
  "voice_agent_230": { "host": "192.168.26.230", "port": 5080, "from_user": "voice_agent",
                       "from_host": "192.168.26.230:5080", "contact_user": "voice_agent" } }"#;

    #[test]
    fn peers_load_the_spec_example() {
        let p = Peers::from_json(SPEC_EXAMPLE_JSON, 20).unwrap();
        let (s, _) = p.get("server225").unwrap();
        assert_eq!((s.host.as_str(), s.port, s.from_user.as_str()), ("192.168.26.225", 50660, ""));
        let (v, _) = p.get("voice_agent_230").unwrap();
        assert_eq!(
            (v.from_user.as_str(), v.from_host.as_str(), v.contact_user.as_str()),
            ("voice_agent", "192.168.26.230:5080", "voice_agent")
        );
        assert!(p.get("nope").is_none());
    }

    #[test]
    fn a_bad_peers_file_is_a_startup_error() {
        assert!(Peers::from_json(r#"{"x":{"port":1}}"#, 20).is_err());
        assert!(Peers::from_json(r#"{"x":{"host":"h","port":1,"invite_rate":0}}"#, 20).is_err());
        assert!(Peers::from_json("{}", 20).is_err());
        assert!(Peers::from_json(r#"{"x":{"host":"pbx.example","port":5060}}"#, 20).is_err(), "SIP goes to an address, not a name");
    }

    #[tokio::test(start_paused = true)]
    async fn the_limiter_admits_the_rate_per_second() {
        let l = RateLimiter::new(20);
        let start = Instant::now();
        let mut at = Vec::new();
        for _ in 0..60 {
            l.acquire().await;
            at.push(start.elapsed().as_secs_f64());
        }
        assert!(at[19] < 0.001, "the first 20 go at once: {}", at[19]);
        for i in 40..60 {
            // after the first burst, at most 20 in any second
            assert!(at[i] - at[i - 20] >= 0.999, "{i}: {} vs {}", at[i], at[i - 20]);
        }
        assert!(at[59] >= 1.999, "{}", at[59]);
    }

    #[tokio::test(start_paused = true)]
    async fn two_peers_do_not_share_a_cap() {
        let p = Peers::from_json(SPEC_EXAMPLE_JSON, 20).unwrap();
        let start = Instant::now();
        for name in ["server225", "voice_agent_230"] {
            for _ in 0..20 {
                p.get(name).unwrap().1.acquire().await;
            }
        }
        assert!(start.elapsed().as_secs_f64() < 0.001);
    }
}
