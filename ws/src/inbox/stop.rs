use dope_manifold::io;

pub enum Stop<B> {
    Full(io::Stall<B>),
    Over(Option<crate::Close>),
    Fault(crate::Close),
}

impl<B> From<io::Stall<B>> for Stop<B> {
    fn from(stall: io::Stall<B>) -> Self {
        Self::Full(stall)
    }
}

impl<B> From<crate::Close> for Stop<B> {
    fn from(code: crate::Close) -> Self {
        Self::Fault(code)
    }
}
