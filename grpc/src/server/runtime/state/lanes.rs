#[repr(u8)]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub enum Kind<C = ()> {
    #[default]
    Protocol,
    Semantic,
    Output,
    Completion(C),
    Task,
}

impl<C: Copy> Kind<C> {
    pub const fn next(self, tasks: bool, completion: bool) -> Kind {
        match self {
            Self::Protocol => Kind::Semantic,
            Self::Semantic if completion => Kind::Completion(()),
            Self::Semantic => Kind::Output,
            Self::Output | Self::Completion(_) if tasks => Kind::Task,
            Self::Output | Self::Completion(_) | Self::Task => Kind::Protocol,
        }
    }
}

#[derive(Default)]
pub(in crate::server) struct Schedule {
    pub(in crate::server) waiting: usize,
    /// Remaining rows in the circular sweep admitted by the last capacity release.
    pub(in crate::server) retries: usize,
    /// Alternate ready producers and admitted blocked retries.
    pub(super) retry_next: bool,
    pub(in crate::server::runtime) plane: Kind,
}

