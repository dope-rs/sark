use crate::{head, json};
use dope_manifold::io;
use std::{cell, net, rc};

mod argument;
mod body;
mod by;
mod invalid;
mod media;
/// for readers that receive a multipart form one chunk at a time
pub mod multipart;
mod number;
mod pairs;
mod param;
mod target;
mod text;
mod wrong;

pub use argument::Argument;
pub use body::Body;
pub use by::{By, digits::Digits, letters::Letters, silent::Silent, word::Word};
pub use invalid::Invalid;
pub use media::Media;
pub use number::Number;
pub use pairs::{Pairs, entries::Entries, formed::Formed, keys::Keys, source::Source};
pub use param::{Param, of::Of, segment::Segment, std::Std};
pub use target::{Target, part::Part};
pub use text::{Text, code::Code};
pub use wrong::Wrong;

#[derive(Clone)]
pub struct Request<'a> {
    pub head: &'a head::Head<'a>,
    pub body: Body<'a>,
    pub peer: &'a Option<net::SocketAddr>,
    pub link: Option<&'a rc::Rc<crate::Link>>,
    /// how much memory the lists in its body may still take, for a page that waits with them
    pub room: cell::Cell<usize>,
}

impl<'a> Request<'a> {
    pub const fn new(
        head: &'a head::Head<'a>,
        body: Body<'a>,
        peer: &'a Option<net::SocketAddr>,
    ) -> Self {
        Self {
            head,
            body,
            peer,
            link: None,
            room: cell::Cell::new(usize::MAX),
        }
    }

    /// its body, read as JSON
    pub fn json<T: crate::Decode<'a, M>, M>(&self) -> Result<T, json::Error> {
        let mut left = self.room.get();
        use crate::json::Reader;
        let value = Reader::within(self.body.get(), &mut left);
        self.room.set(left);
        value
    }

    /// for a page that waits; `Err`: there is no room for it
    pub fn keep(&self, seen: &io::Seen<'_, '_>) -> Result<rc::Rc<head::Kept>, crate::Refusal> {
        if let Some(kept) = self.body.kept {
            return Ok(kept.clone());
        }
        let kept = head::Kept::new(self.head, &self.body, self.body.len(), seen)?;
        Ok(rc::Rc::new(kept))
    }
}
