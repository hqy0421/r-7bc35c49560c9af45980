//! PhaseCompass is a deterministic PTP-style clock discipline laboratory.
//!
//! The crate keeps the six production responsibilities separate: wire protocol,
//! master election, timestamp correlation, servo estimation, disciplined clock,
//! and durable trace replay.  The [`lab`] module connects them for scenarios and
//! the UDP binary exercises the same wire codec over a real loopback socket.

pub mod clock;
pub mod correlate;
pub mod elect;
pub mod error;
pub mod lab;
pub mod servo;
pub mod trace;
pub mod types;
pub mod wire;

pub use error::{Error, Result};
pub use types::*;

