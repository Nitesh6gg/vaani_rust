// The module is wired into main in Task 11 (TELEPHONY=sip); until then most of it is unused by the binary.
#![allow(dead_code)]

pub mod g711;
pub mod invite;
pub mod media;
pub mod peers;
pub mod status;
#[cfg(test)]
mod testpeer;
