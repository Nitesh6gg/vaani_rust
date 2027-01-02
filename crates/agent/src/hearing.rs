//! What a caller who can't hear the agent says: "hello? hello?" over and over, or says so outright ("आवाज़ नहीं आ
//! रही", "can't hear you"). The agent ends such a call (`calllog::CALLER_CANNOT_HEAR`) rather than talk on to nobody.

use crate::ai::chunker::{is_digit, is_letter, is_mark};

pub(crate) const HELLO: &[&str] = &["hello", "helo", "hallo", "hullo", "hellow", "हेलो", "हैलो", "हलो", "हल्लो", "हेल्लो", "हालो"];
/// "voice" / "audible" (Devanagari without the nukta: `words` drops it), and "not".
const VOICE: &[&str] = &["आवाज", "awaaz", "awaz", "aawaz", "aawaaz", "avaaz", "awaj", "सुनाई", "sunai", "sunaai"];
const NOT: &[&str] = &["नहीं", "नही", "nahi", "nahin", "nhi"];
const ENGLISH: &[&str] = &["can't hear", "cant hear", "cannot hear", "can not hear", "not audible"];

/// Lower-case words, punctuation (the danda included) between them, the nukta dropped (Sarvam writes आवाज़ and आवाज).
pub(crate) fn words(text: &str) -> Vec<String> {
    text.to_lowercase()
        .replace('\u{093C}', "")
        .split(|c: char| c.is_whitespace() || !(is_letter(c) || is_mark(c) || is_digit(c)))
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect()
}

/// How many "hello"s `text` is, when it is nothing else (punctuation aside); `None` when it says anything more.
pub fn hellos(text: &str) -> Option<usize> {
    let w = words(text);
    (!w.is_empty() && w.iter().all(|w| HELLO.contains(&w.as_str()))).then_some(w.len())
}

/// The caller says they can't hear the agent: "voice" or "audible" with a "not" (आवाज़ नहीं आ रही, sunai nahi de raha),
/// or the English.
pub fn cannot_hear(text: &str) -> bool {
    let lower = text.to_lowercase().replace('’', "'");
    if ENGLISH.iter().any(|p| lower.contains(p)) {
        return true;
    }
    let w = words(text);
    let has = |list: &[&str]| w.iter().any(|w| list.contains(&w.as_str()));
    has(VOICE) && has(NOT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_hellos_count() {
        assert_eq!(hellos("Hello?"), Some(1));
        assert_eq!(hellos("हेलो? हेलो?"), Some(2));
        assert_eq!(hellos("हैलो, हलो। hello!"), Some(3));
        assert_eq!(hellos("हेलो, हाँ बोलिए"), None, "an answer, not a hello");
        assert_eq!(hellos("hello ji"), None);
        assert_eq!(hellos(" ? "), None, "nothing said");
    }

    #[test]
    fn complaints_that_the_agent_cant_be_heard() {
        for t in [
            "आवाज़ नहीं आ रही",
            "आवाज नहीं आ रही है",
            "आपकी आवाज़ नहीं आ रही",
            "awaaz nahi aa rahi",
            "Aawaz nahin aa rahi hai",
            "कुछ सुनाई नहीं दे रहा",
            "sunai nahi de raha",
            "I can't hear you",
            "I cannot hear anything",
            "voice is not audible",
        ] {
            assert!(cannot_hear(t), "{t}");
        }
        for t in ["आवाज़ अच्छी है", "नहीं, मुझे नहीं चाहिए", "hello", "I can hear you now", "sun raha hoon"]
        {
            assert!(!cannot_hear(t), "{t}");
        }
    }
}
