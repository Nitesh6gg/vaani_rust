//! Answering-machine detection (AMD) on outbound calls, from the callee's transcripts in the call's first seconds
//! (design: `docs/superpowers/specs/2026-12-28-amd-design.md`). Three stages, cheapest first: a plain short answer is a
//! person (`plain_short`); recorded carrier-announcement and voicemail phrases are machines (`classify`); with
//! `AMD_LLM=on`, a small classifier judges what neither decided (`messages`, `parse_answer`). Doubt is always a person.

use crate::ai::llm::Message;
use std::time::Duration;

/// `AMD`: `Shadow` only logs; `On` ends the call on a machine verdict (where the workflow's Dograh toggle is on).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AmdMode {
    Shadow,
    On,
}

/// A call's AMD settings (`AgentConfig.amd`; `None` for inbound calls and with `AMD=off`).
#[derive(Clone, Debug, PartialEq)]
pub struct Amd {
    pub mode: AmdMode,
    /// Only finals this long after the agent's start are classified (`AMD_WINDOW_SECONDS`).
    pub window: Duration,
    /// The workflow's Dograh "Voicemail Detection" toggle: verdicts act only with it on (and `On`).
    pub act: bool,
    /// Stage 3 (`AMD_LLM=on`).
    pub llm: Option<AmdLlm>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AmdLlm {
    /// Past it, the turn is uncertain (`AMD_LLM_TIMEOUT_MS`).
    pub timeout: Duration,
    /// The workflow's own prompt from Dograh (`voicemail_detection.system_prompt`), in place of ours.
    pub prompt: Option<String>,
}

/// Who answered, as one stage judged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Human,
    Voicemail,
    /// A carrier's recorded announcement: switched off, not reachable, busy, no such number.
    Announcement,
    Ivr,
    Uncertain,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Kind::Human => "human",
            Kind::Voicemail => "voicemail",
            Kind::Announcement => "announcement",
            Kind::Ivr => "ivr",
            Kind::Uncertain => "uncertain",
        }
    }

    /// A verdict that ends the call (in `On`, with the toggle on).
    pub fn is_machine(self) -> bool {
        matches!(self, Kind::Voicemail | Kind::Announcement)
    }
}

/// Stage 1: a person's plain answer, at most this many words, every one of them from `PLAIN`.
const PLAIN_MAX_WORDS: usize = 3;
const PLAIN: &[&str] = &[
    "hi",
    "हाय",
    "हाँ",
    "हां",
    "हा",
    "haan",
    "han",
    "ha",
    "जी",
    "ji",
    "yes",
    "yeah",
    "ok",
    "okay",
    "ओके",
    "बोलिए",
    "बोलो",
    "boliye",
    "bolo",
    "कौन",
    "kaun",
    "who",
    "is",
    "this",
    "speaking",
    "नमस्ते",
    "namaste",
    "नमस्कार",
    "namaskar",
];

/// Stage 1: "हेलो", "हाँ जी बोलिए", "who is this": a person, so stage 3 is never asked for this call. Stage 2 keeps
/// watching (a split greeting: "Hello!", then a voicemail's words).
pub fn plain_short(text: &str) -> bool {
    let w = crate::hearing::words(text);
    !w.is_empty()
        && w.len() <= PLAIN_MAX_WORDS
        && w.iter().all(|w| PLAIN.contains(&w.as_str()) || crate::hearing::HELLO.contains(&w.as_str()))
}

/// Recorded, second-person wording: a person never calls the number "the number you are calling". Written as
/// `hearing::words` leaves text (lower-case, no nukta, no punctuation).
const NUMBER_CUE: &[&str] = &[
    "आप जिस नंबर पर",
    "जिस नंबर पर आप",
    "आप जिस नम्बर पर",
    "जिस नम्बर पर आप",
    "आपके द्वारा डायल",
    "आपने जो नंबर",
    "जिस व्यक्ति को आप",
    "aap jis number par",
    "jis number par aap",
    "the number you have dialled",
    "the number you have dialed",
    "the number you are calling",
    "the number you are trying",
    "the subscriber you are calling",
    "the person you are calling",
];
/// What the announcement says of the number; only with a `NUMBER_CUE`.
const STATE_CUE: &[&str] = &[
    "switched off",
    "switch off",
    "not reachable",
    "out of coverage",
    "out of network coverage",
    "does not exist",
    "not in service",
    "not in use",
    "out of service",
    "incoming calls barred",
    "incoming call barred",
    "not answering",
    "is busy",
    "on another call",
    "not available",
    "बंद है",
    "स्विच ऑफ",
    "पहुँच से बाहर",
    "पहुंच से बाहर",
    "कवरेज क्षेत्र से बाहर",
    "नेटवर्क क्षेत्र से बाहर",
    "मौजूद नहीं",
    "उपलब्ध नहीं",
    "उत्तर नहीं दे रहे",
    "जवाब नहीं दे रहे",
    "व्यस्त है",
    "दूसरी कॉल पर",
    "सेवा में नहीं",
    "band hai",
    "pahunch se bahar",
    "vyast hai",
];
/// A voicemail's own words: one is enough.
const VOICEMAIL: &[&str] = &[
    "leave a message",
    "leave your message",
    "leave me a message",
    "after the beep",
    "after the tone",
    "at the tone",
    "record your message",
    "voicemail",
    "voice mail",
    "mailbox",
    "संदेश रिकॉर्ड",
    "मैसेज रिकॉर्ड",
    "बीप के बाद",
    "बीप की आवाज",
    "वॉइसमेल",
    "वॉयसमेल",
    "वॉइस मेल",
    "beep ke baad",
];
/// A recorded menu (logged only).
const IVR: &[&str] = &[
    "press 1",
    "press 2",
    "press 3",
    "press 4",
    "press 5",
    "press 6",
    "press 7",
    "press 8",
    "press 9",
    "press 0",
    "press one",
    "press two",
    "press three",
    "दबाएं",
    "दबाएँ",
    "दबायें",
    "दबाइए",
    "for english",
    "अंग्रेजी के लिए",
    "हिंदी के लिए",
];

/// Stage 2 on the window's finals so far, joined (an announcement often arrives as two finals): a voicemail, a carrier's
/// announcement or a menu, by phrases a person does not say; `None` otherwise.
pub fn classify(text: &str) -> Option<Kind> {
    let t = format!(" {} ", crate::hearing::words(text).join(" "));
    let has = |list: &[&str]| list.iter().any(|p| t.contains(&format!(" {p} ")));
    if has(VOICEMAIL) {
        Some(Kind::Voicemail)
    } else if has(NUMBER_CUE) && has(STATE_CUE) {
        Some(Kind::Announcement)
    } else if has(IVR) {
        Some(Kind::Ivr)
    } else {
        None
    }
}

/// Stage 3's instructions, unless the workflow has its own in Dograh.
const PROMPT: &str = r#"An AI agent placed an outbound phone call in India. Below is what the other side said in the first seconds, as speech-to-text (Hindi, English or Hinglish, Devanagari or Latin script, possibly misspelt). Decide who answered:
human: a person speaking ("हेलो, कौन बोल रहा है?", "haan ji boliye", "मैं अभी ड्राइव कर रहा हूँ").
voicemail: a recorded greeting asking the caller to leave a message, personal or automatic.
unavailable: a carrier announcement that the number is switched off, not reachable, busy, out of coverage or does not exist ("आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है").
ivr: a recorded menu ("press 1", "हिंदी के लिए 2 दबाएं").
uncertain: not enough to tell.
If in any doubt, answer uncertain, never voicemail or unavailable.
Reply with only {"answer": "<one label>"}."#;

/// Stage 3's request: the instructions (the workflow's own, or ours) and the window's finals in order.
pub fn messages(finals: &[String], custom: Option<&str>) -> Vec<Message> {
    vec![Message::new("system", custom.filter(|p| !p.trim().is_empty()).unwrap_or(PROMPT)), Message::new("user", finals.join("\n"))]
}

/// Stage 3's reply: `{"answer": label}` with our labels, or a bare word as Dograh's own prompts ask for
/// (`CONVERSATION` / `VOICEMAIL`). Anything else is uncertain.
pub fn parse_answer(reply: &str) -> Kind {
    let v = crate::extract::parse_llm_json(reply);
    let label = match v.get("answer").and_then(|a| a.as_str()) {
        Some(a) => a.to_string(),
        None => reply.trim().trim_matches(|c: char| !c.is_alphanumeric()).to_string(),
    };
    match label.trim().to_lowercase().as_str() {
        "human" | "conversation" => Kind::Human,
        "voicemail" => Kind::Voicemail,
        "unavailable" => Kind::Announcement,
        "ivr" => Kind::Ivr,
        _ => Kind::Uncertain,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_short_answers_are_people() {
        for t in ["हेलो", "Hello?", "हाँ जी बोलिए", "हां जी", "who is this", "जी, बोलिए।", "namaste ji", "हेलो हेलो"]
        {
            assert!(plain_short(t), "{t}");
        }
        for t in ["हेलो आप कौन बोल रहे हैं", "मैं अभी ड्राइव कर रहा हूँ", "", " ? ", "the number you have dialled"]
        {
            assert!(!plain_short(t), "{t}");
        }
    }

    #[test]
    fn carrier_announcements_need_a_recorded_number_cue_and_a_state() {
        for t in [
            "आप जिस नंबर पर कॉल कर रहे हैं वह अभी बंद है।",
            "आप जिस नंबर पर कॉल कर रहे हैं, वह अभी पहुंच से बाहर है",
            "आप जिस नम्बर पर कॉल कर रहे हैं वह कवरेज क्षेत्र से बाहर है",
            "The number you have dialled is currently switched off.",
            "The number you are calling is not reachable at the moment",
            "the person you are calling is busy on another call",
            "Aap jis number par call kar rahe hain vah abhi band hai",
            "आपके द्वारा डायल किया गया नंबर मौजूद नहीं है",
        ] {
            assert_eq!(classify(t), Some(Kind::Announcement), "{t}");
        }
        // Split across two finals: classified on the window's text joined.
        assert_eq!(classify("आप जिस नंबर पर कॉल कर रहे हैं\nवह अभी बंद है"), Some(Kind::Announcement));
    }

    #[test]
    fn voicemail_needs_its_own_words() {
        for t in [
            "Hi, you've reached Ravi. Please leave a message after the beep.",
            "The person you are calling is not available. Please record your message after the tone.",
            "कृपया बीप के बाद अपना संदेश रिकॉर्ड करें",
            "Welcome to the vodafone voicemail service",
        ] {
            assert_eq!(classify(t), Some(Kind::Voicemail), "{t}");
        }
    }

    #[test]
    fn people_never_match_a_machine() {
        for t in [
            "फ़ोन बंद था",
            "मेरा दूसरा नंबर बंद है",
            "busy हूँ अभी",
            "हेलो कौन",
            "message कर दो",
            "number बताइए",
            "अभी available नहीं हूँ",
            "I can't take your call right now, send me a message",
            "मैं उपलब्ध नहीं हूँ, मैसेज कर दो",
            "he is not available, I am his wife",
            "voice message भेज दो",
            "जिस नंबर पर आप कॉल कर रहे हैं वो मेरा पुराना नंबर है",
            "हाँ जी बोलिए",
        ] {
            assert_eq!(classify(t), None, "{t}");
        }
    }

    #[test]
    fn menus_are_ivr() {
        assert_eq!(classify("For English press 1. हिंदी के लिए 2 दबाएं"), Some(Kind::Ivr));
        assert_eq!(classify("press one for sales"), Some(Kind::Ivr));
    }

    #[test]
    fn the_classifier_reply_is_read_strictly() {
        assert_eq!(parse_answer(r#"{"answer": "voicemail"}"#), Kind::Voicemail);
        assert_eq!(parse_answer("```json\n{\"answer\":\"unavailable\"}\n```"), Kind::Announcement);
        assert_eq!(parse_answer(r#"{"answer": "HUMAN"}"#), Kind::Human);
        assert_eq!(parse_answer(r#"{"answer": "ivr"}"#), Kind::Ivr);
        assert_eq!(parse_answer(r#"{"answer": "uncertain"}"#), Kind::Uncertain);
        // Dograh's own prompts answer with a bare word.
        assert_eq!(parse_answer("CONVERSATION"), Kind::Human);
        assert_eq!(parse_answer("VOICEMAIL."), Kind::Voicemail);
        for junk in ["", "maybe a machine", r#"{"answer": "machine"}"#, r#"{"label": "voicemail"}"#, "voicemail or human"] {
            assert_eq!(parse_answer(junk), Kind::Uncertain, "{junk}");
        }
    }

    #[test]
    fn the_request_carries_the_finals_and_the_right_instructions() {
        let finals = vec!["Hi, this is Ravi".to_string(), "I can't come to the phone".to_string()];
        let m = messages(&finals, None);
        assert_eq!(m.len(), 2);
        let body = serde_json::to_value(&m).unwrap();
        assert!(body[0]["content"].as_str().unwrap().contains("uncertain"));
        assert_eq!(body[1]["content"], "Hi, this is Ravi\nI can't come to the phone");
        let custom = messages(&finals, Some("Answer CONVERSATION or VOICEMAIL."));
        assert_eq!(serde_json::to_value(&custom).unwrap()[0]["content"], "Answer CONVERSATION or VOICEMAIL.");
        assert!(serde_json::to_value(messages(&finals, Some("  "))).unwrap()[0]["content"].as_str().unwrap().contains("uncertain"));
    }
}
