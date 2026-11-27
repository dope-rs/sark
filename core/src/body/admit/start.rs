use crate::body::admit;

/// Initial request payload state after all head-known bounds were checked.
#[must_use = "an admitted request payload must be installed or rejected"]
pub enum Start {
    Open(admit::Track<admit::Open>),
    Finished(Empty),
}

#[derive(Clone, Copy, Debug)]
pub struct Empty(pub(super) ());

impl Empty {
    pub const fn len(&self) -> usize { 0 }
    pub const fn is_empty(&self) -> bool { true }
}
