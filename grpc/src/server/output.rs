#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Phase {
    Head,
    Body,
    Partial,
}

#[repr(u8)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Headers {
    Initial,
    Trailers,
    Rejected,
    Unsupported,
}

impl Phase {
    pub(super) fn headers(self) -> Option<Headers> {
        match self {
            Self::Head => Some(Headers::Initial),
            Self::Body => Some(Headers::Trailers),
            Self::Partial => None,
        }
    }
}
