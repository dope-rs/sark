use crate::{head, reply};
use dope_manifold::io;
use std::rc;

pub(super) mod made;
pub(super) mod more;
pub(super) mod opened;
pub(super) mod opening;
pub(super) mod owed;
pub(super) mod own;
pub(super) mod part;
pub(super) mod store;
pub(super) mod then;

/// a text that an answer brings
#[derive(Clone)]
pub enum Load {
    Fixed(&'static [u8]),
    /// a page has made it
    Own(rc::Rc<reply::Made>),
    /// a shelf or a cache has it, with a bound of its own
    Shelf(rc::Rc<reply::Made>),
    Part(reply::Part),
    /// the body of the request, whose place is taken
    Kept(rc::Rc<head::Kept>),
}

const _: () = assert!(size_of::<Load>() == 24);

impl Load {
    /// takes the place that it needs until its last byte is out; `Err`: there is none
    pub fn owe(self, seen: &io::Seen<'_, '_>) -> Result<reply::Owed, crate::Refusal> {
        use crate::reply::load::owed::Owed;
        if let Self::Own(made) = &self {
            made.owe(seen)?;
        }
        Ok(Owed(self))
    }
}

impl AsRef<[u8]> for Load {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Fixed(bytes) => bytes,
            Self::Own(text) | Self::Shelf(text) => text.as_ref().as_ref(),
            Self::Part(part) => part.as_ref(),
            Self::Kept(kept) => kept.body(),
        }
    }
}

impl From<Vec<u8>> for Load {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Own(rc::Rc::new(bytes.into()))
    }
}
