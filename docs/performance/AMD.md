# Answering-machine detection: lab and shadow results

The detector is `crates/agent/src/amd.rs` (stage 1 a person's plain short answer, stage 2 phrase lists, stage 3 an LLM
classifier). This file records what it was measured against. Recordings were not listened to for any of it.

## Phase 0: past openings (Dec 30, read-only, before the shadow deploy)

Campaigns 25 and 26 (12,236 runs; 5,436 with realtime events; **1,430 with at least one final caller transcript**: 532
and 898). The first 3 final caller transcripts of each run, as Sarvam wrote them, were run through the detector's own
`amd::classify` (stage 2, on the finals so far, joined, as the window does) and `amd::plain_short` (stage 1, first final),
built from neon `c4a69b8`, then scanned by eye with a broad keyword search for machine-like wording it left undecided.

| What | Runs | Share of 1,430 |
|---|---:|---:|
| Voicemail, caught by the phrase lists | 20 | 1.4% |
| Voicemail, missed by the phrase lists (read by eye) | 11 | 0.8% |
| Carrier announcement (switched off / not reachable / busy / no such number) | **0** | 0 |
| IVR menu (press 1 / दबाएं) | **0** | 0 |
| First final plain and short by stage 1 (at most 3 words, every one from its list) | 374 | 26.2% |
| First final at most 3 words of any kind | 706 | 49.4% |

- **No carrier announcement and no IVR** reached a transcript in these campaigns. An announcement plays before the call
  is answered (or the dialer records the call as not connected), so it doesn't become a run with caller speech here;
  whether it ever does on a live call is for the shadow window to show.
- **The voicemails are two English greetings**: the network's "Your call has been forwarded to voicemail…" (all but one)
  and a Truecaller one. Sarvam wrote them **in Latin letters 13 times and in Devanagari letters 18 times** (योर कॉल हैज़
  बीन फॉरवर्डेड टू वॉइसमेल). The lists catch every Latin one, and a Devanagari one only when वॉइसमेल / वॉइस मेल is among
  the finals heard (7 of 18); the 11 misses are all Devanagari.

**Caught** (examples, spelt as Sarvam wrote them):
- `Your call has been forwarded to voicemail. The person you are trying to reach is not available. At the tone, please record your message. When you have finished recording, you may hang up.`
- `योर कॉल हैज़ बीन फॉरवर्डेड टू वॉइस मेल। द पर्सन यू आर ट्राइंग टू रीच इज़ नॉट अवेलेबल। एट द टोन, प्लीज़ रिकॉर्ड योर मैसेज। ...`
- `आई कैन नॉट पिक अप द कॉल राइट नाउ। दिस इज माय ट्रू कॉलर वॉइसमेल। प्लीज लीव योर मैसेज आफ्टर द बीप।`
- `नो कॉल हैज़ बीन फॉरवर्डेड टू वॉइसमेल। | पर्सन यू आर ट्राइंग टू रीच इज नॉट अवेलेबल।`
- `The person you're trying to reach is not available. At the tone, please record your message.`

**Missed** (all 11, exact text; each is a voicemail):
- `द पर्सन यू आर ट्राइंग टू रीच इज नॉट अवेलेबल। ऐड द टोन, प्लीज रिकॉर्ड योर मैसेज। व्हेन यू हैव फिनिश्ड रिकॉर्डिंग यू मे हैंग अप।`
- `अटैच रिकॉर्ड योर मैसेज।`
- `हैज़ बीन फॉरवर्डेड टू पर्सन यू आर ट्राइंग टू रीच इज़ नॉट अवेलेबल एट द टोन। प्लीज़ रिकॉर्ड योर मैसेज। व्हेन यू हैव फिनिश्ड र…`
- `एट द टोन, प्लीज रिकॉर्ड योर मैसेज।` (also once as `एट द टोन, प्लीज़ रिकॉर्ड योर मैसेज।`, and twice more as the first)
- `थैंक्स, प्लीज़ स्टे ऑन द लाइन। | आई एम सॉरी, दिस पर्सन इज नॉट अवेलेबल। इफ यू वुड लाइक टू लीव एन एडिशनल मैसेज, प्लीज रिप्लाई आफ्…`
- `प्लीज़ रिकॉर्ड योर मैसेज।` (twice)
- `एट द टोन। | व्हेन यू हैव फिनिश्ड रिकॉर्डिंग, यू मे हैंग अप।`

Phrases that would catch every miss: `रिकॉर्ड योर मैसेज`, `एट द टोन`, `पर्सन यू आर ट्राइंग टू रीच`, `लीव एन एडिशनल मैसेज`
(and their Latin forms `record your message`, `the person you are trying to reach`). Not machines, rightly left alone:
`This call is now being recorded.` / `दिस कॉल इज नाउ रिकॉर्डेड।` (the callee's phone announcing its own recording; a person
speaks next).

**Dograh's Voicemail Detection setting:** no workflow has it. None of the 57 current workflow definitions (nor any older
definition, nor the `workflows` table) has a `voicemail_detection` key in `workflow_configurations`, so the engine reads
it as off everywhere.
