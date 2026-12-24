use crate::head;
use std::{net, rc};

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

#[derive(Clone, Copy)]
pub struct Request<'a> {
    pub head: &'a head::Head<'a>,
    pub body: Body<'a>,
    pub peer: &'a Option<net::SocketAddr>,
    pub link: Option<&'a rc::Rc<crate::Link>>,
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
        }
    }

    pub fn keep(&self) -> Result<rc::Rc<head::Kept>, crate::Refusal> {
        if let Some(kept) = self.body.kept {
            return Ok(kept.clone());
        }
        let mut kept = head::Kept::new(self.head, self.body.len());
        kept.push(&self.body)?;
        Ok(rc::Rc::new(kept))
    }
}
