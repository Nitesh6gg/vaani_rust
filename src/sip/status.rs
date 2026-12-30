//! A SIP call's final response → the Q.850 cause and Dograh status, exactly as chan_sip maps them today
//! (`hangup_sip2cause`), so a call's status is the same whether Asterisk or Vaani placed it.

use crate::ari::outbound::Outcome;
use crate::dograh::outbound::{STATUS_FAILED, STATUS_NO_ANSWER, STATUS_UNAVAILABLE, status_for_cause};

/// chan_sip's `hangup_sip2cause` (Asterisk 20), case for case.
#[allow(clippy::match_overlapping_arm)] // the named codes first, then chan_sip's default ranges
pub fn sip_to_cause(code: u16) -> i64 {
    match code {
        401 | 403 | 407 | 603 => 21,
        404 | 485 | 604 => 1,
        405 | 411 | 413 | 414 | 415 | 481 | 482 | 487 | 491 | 493 | 505 => 127,
        408 => 18,
        409 => 41,
        410 => 22,
        420 => 3,
        480 | 483 => 19,
        484 => 28,
        486 | 600 => 17,
        488 | 606 => 58,
        500 => 38,
        501 => 29,
        502 => 27,
        503 => 34,
        504 => 102,
        400..=499 | 600..=699 => 127,
        500..=599 => 34,
        _ => 16,
    }
}

/// How an INVITE ended without an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Final {
    Code(u16),
    /// Timer B: no final response at all.
    NoResponse,
}

/// The dialer's outcome of an unanswered INVITE. After our own CANCEL (the ring timeout) every final is a
/// no-answer, as Asterisk reports a dial it timed out (server225 answers our CANCEL with 603, not 487). A 480 the
/// network sent by itself (switched off, out of coverage, or declined) is `unavailable` (its cause stays chan_sip's
/// 19).
pub fn outcome_for(f: Final, after_cancel: bool) -> Outcome {
    let sip_code = match f {
        Final::Code(c) => c,
        Final::NoResponse => 0,
    };
    if after_cancel {
        return Outcome { sip_code, detail: "ring_timeout", ..Outcome::unanswered(STATUS_NO_ANSWER, 19) };
    }
    match f {
        Final::NoResponse => Outcome { detail: "no_response", ..Outcome::unanswered(STATUS_FAILED, 0) },
        Final::Code(480) => Outcome { sip_code: 480, ..Outcome::unanswered(STATUS_UNAVAILABLE, 19) },
        Final::Code(c) => {
            let cause = sip_to_cause(c);
            Outcome { sip_code: c, ..Outcome::unanswered(status_for_cause(cause), cause) }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_seen_in_production_map_as_asterisk_does() {
        for (code, cause, status) in [
            (480, 19, "unavailable"),
            (603, 21, "rejected"),
            (487, 127, "failed"),
            (408, 18, "failed"),
            (503, 34, "failed"),
            (500, 38, "failed"),
            (486, 17, "busy"),
            (404, 1, "failed"),
            (403, 21, "rejected"),
        ] {
            let o = outcome_for(Final::Code(code), false);
            assert_eq!((o.cause, o.status, o.connected), (cause, status, false), "{code}");
        }
    }

    #[test]
    fn the_whole_chan_sip_table() {
        let table: &[(&[u16], i64)] = &[
            (&[401, 403, 407, 603], 21),
            (&[404, 485, 604], 1),
            (&[405, 411, 413, 414, 415, 481, 482, 487, 491, 493, 505], 127),
            (&[408], 18),
            (&[409], 41),
            (&[410], 22),
            (&[420], 3),
            (&[480, 483], 19),
            (&[484], 28),
            (&[486, 600], 17),
            (&[488, 606], 58),
            (&[500], 38),
            (&[501], 29),
            (&[502], 27),
            (&[503], 34),
            (&[504], 102),
            (&[499, 400, 422], 127),
            (&[599, 580], 34),
            (&[699, 601], 127),
            (&[302, 199, 700], 16),
        ];
        for (codes, cause) in table {
            for &code in *codes {
                assert_eq!(sip_to_cause(code), *cause, "{code}");
            }
        }
    }

    #[test]
    fn any_final_after_our_cancel_is_no_answer() {
        for c in [487, 603, 481, 486, 200] {
            let o = outcome_for(Final::Code(c), true);
            assert_eq!((o.status, o.cause, o.sip_code, o.detail), ("no-answer", 19, c, "ring_timeout"));
        }
        let o = outcome_for(Final::NoResponse, true);
        assert_eq!((o.status, o.sip_code, o.detail), ("no-answer", 0, "ring_timeout"));
    }

    #[test]
    fn no_response_is_failed() {
        let o = outcome_for(Final::NoResponse, false);
        assert_eq!((o.status, o.cause, o.sip_code, o.detail), ("failed", 0, 0, "no_response"));
    }

    #[test]
    fn a_plain_rejection_keeps_its_code() {
        let o = outcome_for(Final::Code(480), false);
        assert_eq!((o.sip_code, o.detail), (480, ""));
    }
}
