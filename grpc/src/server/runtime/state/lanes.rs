#[repr(u8)]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(in crate::server::runtime) enum Kind<C = ()> {
    #[default]
    Protocol,
    Semantic,
    Output,
    Completion(C),
    Task,
}

impl Kind {
    pub(in crate::server::runtime) const fn next(self, tasks: bool) -> Self {
        match self {
            Self::Protocol => Self::Semantic,
            Self::Semantic => Self::Output,
            Self::Output if tasks => Self::Completion(()),
            Self::Completion(()) if tasks => Self::Task,
            Self::Output | Self::Completion(()) | Self::Task => Self::Protocol,
        }
    }
}

#[derive(Default)]
pub(in crate::server::runtime) struct Schedule {
    pub(in crate::server::runtime) waiting: usize,
    /// Remaining rows in the circular sweep admitted by the last capacity release.
    pub(in crate::server::runtime) retries: usize,
    /// Alternate ready producers and admitted blocked retries.
    pub(super) retry_next: bool,
    pub(in crate::server::runtime) plane: Kind,
}

