use dope::timer;

/// the place of one body in the pile of its connection
#[derive(Debug, Default)]
pub enum Room {
    /// it needs none, the window of every stream is enough
    #[default]
    Free,
    /// so much is wanted and not there
    Short(u64),
    Has(crate::Share),
}

impl Room {
    /// how long a body may stand without its share: an hour, for each who has one has a limit of his own
    pub const PATIENCE: timer::Span = timer::Span::ms(3_600_000);

    /// for a body that is kept until it is whole, nobody is asked yet
    pub const fn new(need: u64) -> Self {
        if need <= crate::Pile::FREE {
            Self::Free
        } else {
            Self::Short(need)
        }
    }

    /// for a body that its page reads as it comes: asked once, it goes on without as well
    pub fn ahead(left: u64, pile: &crate::Pile) -> Self {
        match Self::new(left.min(crate::Pile::AHEAD)) {
            Self::Short(need) => pile.lend(need).map_or(Self::Short(need), Self::Has),
            room => room,
        }
    }

    /// asks for what a whole body wants, it stands as long as the answer is no
    pub fn is_ready(&mut self, pile: &crate::Pile) -> bool {
        if let Self::Short(need) = *self
            && let Some(share) = pile.take(need)
        {
            *self = Self::Has(share);
        }
        !matches!(self, Self::Short(_))
    }

    /// so many bytes of it may lie here, no more are promised
    pub const fn window(&self) -> u64 {
        match self {
            Self::Free | Self::Short(_) => crate::Pile::FREE,
            Self::Has(share) => share.need,
        }
    }
}
