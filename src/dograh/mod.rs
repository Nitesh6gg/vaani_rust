//! Dograh integration: agent configuration read from its Postgres.

pub mod campaign;
pub mod outbound;
pub mod pricing;
pub mod recordings;
pub mod run;
pub mod services;
pub mod storage;
pub mod store;
pub mod template;
pub mod tools;
pub mod trunks;
pub mod workflow;

pub use store::{LoadedWorkflow, Store, VoicemailDetection};
