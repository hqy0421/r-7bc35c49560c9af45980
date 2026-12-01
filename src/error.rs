use std::fmt::{Display, Formatter};

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    InvalidFrame(&'static str),
    InvalidData(String),
    Checksum { expected: u32, actual: u32 },
    UnsupportedVersion(u16),
    DomainMismatch,
    StaleEpoch { expected: u64, actual: u64 },
    IncompleteExchange,
    DuplicateExchange,
    NoSource,
    NoEstimate,
    TraceTruncated { offset: u64 },
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::InvalidFrame(m) => write!(f, "invalid frame: {m}"),
            Self::InvalidData(m) => write!(f, "invalid data: {m}"),
            Self::Checksum { expected, actual } => {
                write!(f, "checksum mismatch: expected {expected:08x}, got {actual:08x}")
            }
            Self::UnsupportedVersion(v) => write!(f, "unsupported trace version {v}"),
            Self::DomainMismatch => write!(f, "timestamp domains differ"),
            Self::StaleEpoch { expected, actual } => {
                write!(f, "stale election epoch {actual}; current epoch is {expected}")
            }
            Self::IncompleteExchange => write!(f, "timestamp exchange is incomplete"),
            Self::DuplicateExchange => write!(f, "timestamp exchange was already published"),
            Self::NoSource => write!(f, "no qualified time source"),
            Self::NoEstimate => write!(f, "no clock estimate is available"),
            Self::TraceTruncated { offset } => write!(f, "trace is truncated at byte {offset}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

