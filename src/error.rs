use std::fmt;

/// Scheduler failures. Diagnostic formatting omits identifiers, payloads, dates and keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// Invalid configuration or a duration that cannot be represented in milliseconds.
    Configuration,
    /// Timestamp arithmetic exceeded the supported UTC range.
    TimeRange,
    /// The operating system could not supply randomness.
    Entropy,
    /// The backend could not read or commit data (includes a wrong encryption key).
    Storage,
    /// The queue directory, database, or a SQLite sidecar has unsafe access permissions.
    Permissions,
    /// The file belongs to an unsupported schema or database.
    Schema,
    /// The identifier does not exist.
    NotFound,
    /// The requested operation is forbidden in the current state.
    InvalidTransition,
    /// Another attempt owns this job, the lease expired, or the job was cancelled.
    LostLease,
    /// A payload could not be encoded or decoded by the selected handler.
    Payload,
    /// A blocking storage task could not finish.
    Runtime,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Configuration => "invalid scheduler configuration",
            Self::TimeRange => "timestamp outside supported range",
            Self::Entropy => "system randomness unavailable",
            Self::Storage => "job storage unavailable",
            Self::Permissions => "queue requires a private directory and private files",
            Self::Schema => "unsupported scheduler database",
            Self::NotFound => "job not found",
            Self::InvalidTransition => "invalid job transition",
            Self::LostLease => "job lease lost",
            Self::Payload => "job payload codec failed",
            Self::Runtime => "storage task interrupted",
        })
    }
}
impl std::error::Error for Error {}
impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self::Storage
    }
}
/// Result returned by scheduler operations.
pub type Result<T> = std::result::Result<T, Error>;
