// The workspace's other crates, under the module names the code uses (`crate::media::Frame`).
use vaani_ai as ai;
use vaani_media as media;
use vaani_metrics as metrics;
#[cfg(test)]
use vaani_testkit as testkit;
pub mod amd;
pub mod backchannel;
pub mod calllog;
pub mod extract;
pub mod handler;
pub mod hearing;
pub mod recorder;
pub mod recordings;
pub mod shards;
pub mod sttgate;
pub mod talker;
pub mod vad;
pub mod workflow;

#[cfg(test)]
pub(crate) mod alloc_count;
#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
pub mod vadcal;
