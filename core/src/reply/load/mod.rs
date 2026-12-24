use crate::{head, reply};
use std::rc;

pub(super) mod more;
pub(super) mod opened;
pub(super) mod opening;
pub(super) mod part;
pub(super) mod then;

/// a text that is held until it has been sent
#[derive(Clone)]
pub enum Load {
    Fixed(&'static [u8]),
    Own(rc::Rc<Vec<u8>>),
    Part(reply::Part),
    Kept(rc::Rc<head::Kept>),
}

const _: () = assert!(size_of::<Load>() == 24);

impl Load {
    pub(crate) fn join(self, first: Option<impl AsRef<[u8]>>) -> Self {
        match first {
            None => self,
            Some(head) => [head.as_ref(), self.as_ref()].concat().into(),
        }
    }
}

impl AsRef<[u8]> for Load {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Fixed(bytes) => bytes,
            Self::Own(bytes) => bytes,
            Self::Part(part) => part.as_ref(),
            Self::Kept(kept) => kept.body(),
        }
    }
}

impl From<Vec<u8>> for Load {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Own(rc::Rc::new(bytes))
    }
}
