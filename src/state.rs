/// Persistent lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum State {
    /// Waiting for the scheduled instant or retry.
    Pending = 0,
    /// Claimed by a worker until its lease expires.
    Running = 1,
    /// Handler acknowledged successful execution.
    Completed = 2,
    /// Permanent failure or attempt budget exhausted.
    Failed = 3,
    /// Cancelled by the caller.
    Cancelled = 4,
}
impl State {
    /// Whether a state change is a legal lifecycle edge. Rescheduling is a pending-only edit.
    pub const fn permits(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Pending, Self::Running | Self::Cancelled)
                | (
                    Self::Running,
                    Self::Pending | Self::Completed | Self::Failed | Self::Cancelled
                )
        )
    }
    pub(crate) fn decode(n: u8) -> crate::Result<Self> {
        [
            Self::Pending,
            Self::Running,
            Self::Completed,
            Self::Failed,
            Self::Cancelled,
        ]
        .get(n as usize)
        .copied()
        .ok_or(crate::Error::Schema)
    }
}
