//! How a SIP call's RTP arrives, measured only (there is no jitter buffer): RFC 3550 interarrival jitter, lost packets,
//! packets 20/40/80 ms behind the fastest one (what a buffer that deep would have saved), the sender's pauses in silence
//! (not loss), reordering and duplicates. Written into the call's `MediaStats` as packets come, logged in `rtp.summary`.

use crate::media::call::MediaStats;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// G.711's RTP clock (8 kHz): timestamp units per ms.
const UNITS_PER_MS: f64 = 8.0;
/// How fast the "fastest arrival" floor may rise, in timestamp units per second of arrival: allows a sender clock up to
/// 500 ppm slower than ours (crystals differ by up to ~200), so a long call's drift never reads as lateness.
const FLOOR_RISE_PER_S: f64 = 4.0;
/// If every packet of a window this long (s) came more than the smallest bucket behind the floor, the floor moves up to
/// that window's fastest: a clock step, timestamps moved without a marker, or drift faster than the floor may rise, are
/// late for 2 windows at most. (A real stall is late only while it lasts, so it still counts.)
const WINDOW_S: f64 = 2.0;
/// A sequence jump this big (either way) is a new stream (the media moved, the sender restarted), not loss.
const RESTART_JUMP: i64 = 3000;
/// The lateness buckets, ms.
pub const LATE_MS: [f64; 3] = [20.0, 40.0, 80.0];

/// Payload types RTCP takes when it shares the port (RFC 5761): never counted as RTP.
fn is_rtcp(pt: u8) -> bool {
    (64..=95).contains(&pt)
}

#[derive(Default)]
pub struct Arrival {
    ssrc: Option<u32>,
    /// Extended highest sequence number, the first one, and how many distinct packets came since.
    max_seq: i64,
    base_seq: i64,
    received: i64,
    /// Bit i: `max_seq - i` came (duplicates and reordering within 64 packets).
    seen: u64,
    /// Loss counted before a restart.
    lost_before: u64,
    started: bool,
    audio: Option<Audio>,
}

/// The previous audio packet, for jitter, lateness and pauses.
#[derive(Clone, Copy)]
struct Audio {
    seq: u16,
    ts: u32,
    ext_ts: i64,
    samples: i64,
    transit: f64,
    at: f64,
    jitter: f64,
    floor: f64,
    /// The current window: when it began, and its fastest transit so far.
    win_start: f64,
    win_min: f64,
}

impl Arrival {
    /// One RTP packet (any payload type; RTCP's are ignored). `audio` is true for the call's codec, whose packets carry
    /// arrival timing; `samples` is the payload's length in samples; `at` is when it arrived, from any fixed epoch.
    pub fn packet(&mut self, rtp: &[u8], audio: bool, samples: usize, at: Duration, stats: &MediaStats) {
        if rtp.len() < 12 || is_rtcp(rtp[1] & 0x7f) {
            return;
        }
        let marker = rtp[1] & 0x80 != 0;
        let seq = u16::from_be_bytes([rtp[2], rtp[3]]);
        let ts = u32::from_be_bytes([rtp[4], rtp[5], rtp[6], rtp[7]]);
        let ssrc = u32::from_be_bytes([rtp[8], rtp[9], rtp[10], rtp[11]]);
        if self.ssrc.replace(ssrc).is_some_and(|s| s != ssrc) {
            self.restart();
        }
        if !self.sequence(seq, stats) {
            return; // a duplicate: its timing says nothing new
        }
        if audio && samples > 0 {
            // (an empty packet in the call's payload type is a keepalive: no audio, so no timing)
            self.timing(seq, ts, marker, samples as i64, at.as_secs_f64(), stats);
        }
    }

    fn restart(&mut self) {
        self.lost_before += self.lost();
        self.started = false;
        self.audio = None;
    }

    fn lost(&self) -> u64 {
        if self.started { (self.max_seq - self.base_seq + 1 - self.received).max(0) as u64 } else { 0 }
    }

    /// Counts the sequence number; false for a duplicate, or a packet too far back to tell.
    fn sequence(&mut self, seq: u16, stats: &MediaStats) -> bool {
        if self.started {
            let delta = i64::from(seq.wrapping_sub(self.max_seq as u16) as i16);
            if delta.abs() > RESTART_JUMP {
                self.restart();
            } else if delta > 0 {
                self.seen = if delta >= 64 { 0 } else { self.seen << delta };
                self.seen |= 1;
                self.max_seq += delta;
                self.received += 1;
            } else {
                let back = -delta;
                if back >= 64 {
                    // Too far back to tell from a duplicate: neither received nor timed, so it can't hide loss.
                    stats.rtp_reordered.fetch_add(1, Relaxed);
                    return false;
                }
                if self.seen & (1 << back) != 0 {
                    stats.rtp_duplicates.fetch_add(1, Relaxed);
                    return false;
                }
                self.seen |= 1 << back;
                // Older than the first packet: the stream started earlier than we thought.
                self.base_seq = self.base_seq.min(self.max_seq - back);
                stats.rtp_reordered.fetch_add(1, Relaxed);
                self.received += 1;
            }
        }
        if !self.started {
            (self.started, self.max_seq, self.base_seq, self.received, self.seen) = (true, i64::from(seq), i64::from(seq), 1, 1);
        }
        stats.rtp_lost.store(self.lost_before + self.lost(), Relaxed);
        true
    }

    fn timing(&mut self, seq: u16, ts: u32, marker: bool, samples: i64, at: f64, stats: &MediaStats) {
        let Some(prev) = self.audio else {
            let transit = at * 1000.0 * UNITS_PER_MS;
            self.audio =
                Some(Audio { seq, ts, ext_ts: 0, samples, transit, at, jitter: 0.0, floor: transit, win_start: at, win_min: transit });
            return;
        };
        let ext_ts = prev.ext_ts + i64::from(ts.wrapping_sub(prev.ts) as i32);
        let transit = at * 1000.0 * UNITS_PER_MS - ext_ts as f64;
        // A pause: the sender stopped in silence (marker on the talkspurt's first packet, or the clock jumped while the
        // sequence didn't).
        let pause = marker || (seq == prev.seq.wrapping_add(1) && ext_ts - prev.ext_ts > prev.samples + prev.samples / 2);
        // A talkspurt's timing starts again from its first packet: the sender's timestamps may not have advanced by the
        // real pause, or moved (a media switch marks its first packet too), so the step is neither lateness nor jitter.
        // RFC 3550 6.4.1: the transit time's change from the previous packet, smoothed by 1/16.
        let jitter = if pause { prev.jitter } else { prev.jitter + ((transit - prev.transit).abs() - prev.jitter) / 16.0 };
        // Lateness: behind the fastest transit seen, which may rise only as fast as clocks drift, or a window at a time.
        let (mut floor, mut win_start, mut win_min) = (transit, at, transit);
        if !pause {
            floor = transit.min(prev.floor + (at - prev.at).max(0.0) * FLOOR_RISE_PER_S);
            (win_start, win_min) = (prev.win_start, prev.win_min.min(transit));
            if at - win_start >= WINDOW_S {
                if win_min - floor > LATE_MS[0] * UNITS_PER_MS {
                    floor = win_min; // the whole window came behind the floor: the floor was wrong, not the packets
                }
                (win_start, win_min) = (at, transit);
            }
        }
        let late_ms = (transit - floor) / UNITS_PER_MS;
        for (bucket, ms) in stats.rtp_late.iter().zip(LATE_MS) {
            if late_ms > ms {
                bucket.fetch_add(1, Relaxed);
            }
        }
        if pause {
            stats.rtp_pauses.fetch_add(1, Relaxed);
        }
        let us = (jitter / UNITS_PER_MS * 1000.0) as u64;
        stats.rtp_jitter_us.store(us, Relaxed);
        stats.rtp_jitter_max_us.fetch_max(us, Relaxed);
        self.audio = Some(Audio { seq, ts, ext_ts, samples, transit, at, jitter, floor, win_start, win_min });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pkt(pt: u8, seq: u16, ts: u32, marker: bool) -> Vec<u8> {
        let mut p = vec![0x80, pt | if marker { 0x80 } else { 0 }, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4];
        p[2..4].copy_from_slice(&seq.to_be_bytes());
        p[4..8].copy_from_slice(&ts.to_be_bytes());
        p
    }

    /// Feeds audio packets `(seq, arrival ms)`, sent every 20 ms (ts = seq × 160).
    fn feed(a: &mut Arrival, s: &MediaStats, packets: &[(u16, f64)]) {
        for &(seq, ms) in packets {
            a.packet(&pkt(0, seq, u32::from(seq).wrapping_mul(160), false), true, 160, Duration::from_secs_f64(ms / 1000.0), s);
        }
    }

    fn late(s: &MediaStats) -> [u64; 3] {
        s.rtp_late.each_ref().map(|c| c.load(Relaxed))
    }

    /// Audio packets `(seq, ts, arrival ms, marker)`.
    fn feed_ts(a: &mut Arrival, s: &MediaStats, packets: &[(u16, u32, f64, bool)]) {
        for &(seq, ts, ms, marker) in packets {
            a.packet(&pkt(0, seq, ts, marker), true, 160, Duration::from_secs_f64(ms / 1000.0), s);
        }
    }

    #[test]
    fn a_timestamp_step_back_does_not_make_the_rest_late() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 50 packets, then the same SSRC's timestamps 2 s back (a media switch), the marker on the first.
        let mut p: Vec<_> = (0..50u16).map(|i| (i, u32::from(i) * 160, f64::from(i) * 20.0, false)).collect();
        p.extend((50..200u16).map(|i| (i, (u32::from(i) * 160).wrapping_sub(16_000), f64::from(i) * 20.0, i == 50)));
        feed_ts(&mut a, &s, &p);
        assert_eq!(late(&s), [0, 0, 0]);
        assert!(s.rtp_jitter_max_us.load(Relaxed) < 1_000, "the step is not jitter either");
    }

    /// 3 s of silence the sender's timestamp did not advance across, then 10 s of talk.
    fn skipped_pause(marker: bool) -> Vec<(u16, u32, f64, bool)> {
        let mut p: Vec<_> = (0..50u16).map(|i| (i, u32::from(i) * 160, f64::from(i) * 20.0, false)).collect();
        p.extend((50..550u16).map(|i| (i, u32::from(i) * 160, 3000.0 + f64::from(i) * 20.0, marker && i == 50)));
        p
    }

    #[test]
    fn a_marked_pause_the_timestamp_skipped_is_not_lateness() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed_ts(&mut a, &s, &skipped_pause(true));
        assert_eq!(late(&s), [0, 0, 0]);
    }

    #[test]
    fn an_unmarked_pause_the_timestamp_skipped_is_late_for_a_few_seconds_at_most() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        let p = skipped_pause(false);
        feed_ts(&mut a, &s, &p[..300]);
        let n = late(&s)[0];
        assert!(n <= 200, "{n} late: the floor moves up within 4 s");
        feed_ts(&mut a, &s, &p[300..]);
        assert_eq!(late(&s)[0], n, "none late once it moved");
    }

    #[test]
    fn a_stall_counts_as_late() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 1.5 s held up (a handover), then the held packets arrive together: they were late, and the buffer would have had
        // to absorb them.
        let mut p: Vec<_> = (0..50u16).map(|i| (i, f64::from(i) * 20.0)).collect();
        p.extend((50..125u16).map(|i| (i, 2500.0 + f64::from(i - 50) * 0.1)));
        p.extend((125..200u16).map(|i| (i, f64::from(i) * 20.0)));
        feed(&mut a, &s, &p);
        assert!(late(&s)[2] >= 50, "{:?}", late(&s));
    }

    #[test]
    fn a_200_ppm_slow_sender_clock_is_not_lateness() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 10 minutes, the sender's 20 ms taking 20.004 ms of ours (200 ppm): 120 ms of drift by the end.
        let packets: Vec<_> = (0..30_000u32).map(|i| (i as u16, f64::from(i) * 20.004)).collect();
        feed(&mut a, &s, &packets);
        assert_eq!(late(&s), [0, 0, 0]);
    }

    #[test]
    fn a_clock_step_forward_is_late_for_a_few_seconds_at_most() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 30 s, then every arrival 200 ms later (the realtime clock stepped), 60 s more.
        let packets: Vec<_> = (0..4500u32).map(|i| (i as u16, f64::from(i) * 20.0 + if i >= 1500 { 200.0 } else { 0.0 })).collect();
        feed(&mut a, &s, &packets[..3000]);
        let after_step = late(&s)[0];
        assert!(after_step <= 200, "{after_step} late: the floor moves up within 4 s");
        feed(&mut a, &s, &packets[3000..]);
        assert_eq!(late(&s)[0], after_step, "none late once it moved");
    }

    #[test]
    fn a_packet_older_than_the_first_is_not_negative_loss() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(11, 0.0), (10, 1.0), (12, 20.0), (13, 40.0), (17, 120.0)]); // 14, 15, 16 lost
        assert_eq!(s.rtp_lost.load(Relaxed), 3);
    }

    #[test]
    fn packets_beyond_the_window_do_not_hide_loss() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        let mut p: Vec<_> = (1..=1000u16).map(|i| (i, f64::from(i) * 20.0)).collect();
        // The sender went back 500 (under the 3,000 that counts as a restart): too far back to tell from duplicates.
        p.extend((500..=999u16).map(|i| (i, 20_000.0 + f64::from(i) * 20.0)));
        p.extend([(1001, 40_000.0), (1002, 40_020.0), (1006, 40_100.0)]); // 1003, 1004, 1005 lost
        feed(&mut a, &s, &p);
        assert_eq!(s.rtp_lost.load(Relaxed), 3);
    }

    #[test]
    fn an_empty_keepalive_is_not_a_pause() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (2, 20.0)]);
        a.packet(&pkt(0, 3, 320, false), true, 0, Duration::from_millis(30), &s); // a 0-byte keepalive in the call's PT
        feed(&mut a, &s, &[(4, 60.0), (5, 80.0)]);
        assert_eq!((s.rtp_pauses.load(Relaxed), late(&s), s.rtp_lost.load(Relaxed)), (0, [0, 0, 0], 0));
    }

    #[test]
    fn steady_packets_show_nothing() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &(0..500).map(|i| (i, 1000.0 + f64::from(i) * 20.0)).collect::<Vec<_>>());
        assert_eq!(s.rtp_jitter_max_us.load(Relaxed), 0);
        assert_eq!((s.rtp_lost.load(Relaxed), s.rtp_pauses.load(Relaxed), late(&s)), (0, 0, [0, 0, 0]));
    }

    #[test]
    fn a_missing_sequence_number_is_lost() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (2, 20.0), (4, 60.0), (5, 80.0)]);
        assert_eq!(s.rtp_lost.load(Relaxed), 1);
    }

    #[test]
    fn reordered_and_duplicate_packets_are_not_loss() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (3, 40.0), (2, 41.0), (3, 42.0), (4, 60.0), (2, 61.0)]);
        assert_eq!((s.rtp_lost.load(Relaxed), s.rtp_reordered.load(Relaxed), s.rtp_duplicates.load(Relaxed)), (0, 1, 2));
    }

    #[test]
    fn wraparound_is_not_loss() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        for (i, seq) in [65534u16, 65535, 0, 1].into_iter().enumerate() {
            a.packet(&pkt(0, seq, 160 * i as u32, false), true, 160, Duration::from_millis(20 * i as u64), &s);
        }
        assert_eq!((s.rtp_lost.load(Relaxed), late(&s)), (0, [0, 0, 0]));
    }

    #[test]
    fn late_packets_fall_in_their_buckets() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 5 is 50 ms late, 6 arrives 1 ms behind it (31 ms late), 7 on time.
        feed(&mut a, &s, &[(1, 0.0), (2, 20.0), (3, 40.0), (4, 60.0), (5, 130.0), (6, 131.0), (7, 120.0)]);
        assert_eq!(late(&s), [2, 1, 0]);
        // RFC 3550 smooths each change by 1/16: one 50 ms spike is a few ms of jitter, not 50.
        let max = s.rtp_jitter_max_us.load(Relaxed);
        assert!((4_000..8_000).contains(&max), "{max}");
    }

    #[test]
    fn alternating_delay_reads_as_jitter() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // ±5 ms around the schedule: each transit differs from the last by 10 ms, which RFC 3550's J converges to.
        let packets: Vec<_> = (0..300).map(|i| (i, f64::from(i) * 20.0 + if i % 2 == 0 { 5.0 } else { -5.0 })).collect();
        feed(&mut a, &s, &packets);
        let j = s.rtp_jitter_us.load(Relaxed);
        assert!((9_000..=10_000).contains(&j), "{j}");
        assert!(s.rtp_jitter_max_us.load(Relaxed) >= j);
    }

    #[test]
    fn a_pause_in_silence_is_not_loss_or_lateness() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        let at = |ms: f64| Duration::from_secs_f64(ms / 1000.0);
        for (seq, ts, ms, marker) in
            [(1u16, 160u32, 0.0, false), (2, 320, 20.0, false), (3, 320 + 29_600, 3720.0, false), (4, 30_080, 3740.0, false)]
        {
            a.packet(&pkt(0, seq, ts, marker), true, 160, at(ms), &s);
        }
        // a pause flagged by the marker as well: counted once
        a.packet(&pkt(0, 5, 30_080 + 8_000, true), true, 160, at(4740.0), &s);
        assert_eq!((s.rtp_pauses.load(Relaxed), s.rtp_lost.load(Relaxed), late(&s)), (2, 0, [0, 0, 0]));
        // a pause whose last packet before it was lost (6): only the marker tells
        a.packet(&pkt(0, 7, 38_080 + 8_000, true), true, 160, at(5740.0), &s);
        assert_eq!((s.rtp_pauses.load(Relaxed), s.rtp_lost.load(Relaxed)), (3, 1));
    }

    #[test]
    fn telephone_events_share_the_sequence_but_not_the_timing() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (2, 20.0)]);
        for seq in 3..6 {
            a.packet(&pkt(101, seq, 320, false), false, 4, Duration::from_millis(500), &s); // an event's packets, much later
        }
        feed(&mut a, &s, &[(6, 100.0), (7, 120.0)]);
        assert_eq!((s.rtp_lost.load(Relaxed), late(&s), s.rtp_jitter_max_us.load(Relaxed)), (0, [0, 0, 0], 0));
    }

    #[test]
    fn rtcp_on_the_port_is_ignored() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0)]);
        a.packet(&[0x80, 200, 0, 6, 0, 0, 0, 0, 1, 2, 3, 4], false, 0, Duration::from_millis(10), &s); // a sender report
        feed(&mut a, &s, &[(2, 20.0)]);
        assert_eq!((s.rtp_lost.load(Relaxed), s.rtp_reordered.load(Relaxed)), (0, 0));
    }

    #[test]
    fn a_new_stream_restarts_the_count() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (3, 40.0)]); // one lost
        let mut other = pkt(0, 40_000, 7, false);
        other[8..12].copy_from_slice(&[9, 9, 9, 9]); // another SSRC: a re-INVITE moved the media
        a.packet(&other, true, 160, Duration::from_millis(5000), &s);
        assert_eq!(s.rtp_lost.load(Relaxed), 1, "the earlier loss kept, no 40,000 packets lost");
        assert_eq!(late(&s), [0, 0, 0]);
    }

    #[test]
    fn a_sequence_jump_restarts_the_count() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        feed(&mut a, &s, &[(1, 0.0), (2, 20.0), (20_000, 40.0), (20_001, 60.0)]); // the same SSRC, the sender restarted
        assert_eq!(s.rtp_lost.load(Relaxed), 0);
    }

    #[test]
    fn a_slow_sender_clock_is_not_lateness() {
        let (mut a, s) = (Arrival::default(), MediaStats::default());
        // 10 minutes, the sender's 20 ms taking 20.002 ms of ours (100 ppm): 60 ms of drift by the end.
        let packets: Vec<_> = (0..30_000u32).map(|i| (i as u16, f64::from(i) * 20.002)).collect();
        feed(&mut a, &s, &packets);
        assert_eq!((late(&s), s.rtp_lost.load(Relaxed)), ([0, 0, 0], 0));
    }
}
