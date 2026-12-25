use crate::talk;
use dope::timer;
use o3::data::bytes;
use sark::{head, reply};
use std::rc;

/// a request whose body is still on its way
pub(crate) struct Gather<H> {
    /// the page with all that it asks of its head, if it keeps that itself
    pub held: Option<H>,
    /// the body, behind the head for a page that reads it
    pub kept: rc::Rc<head::Kept>,
    pub since: timer::Tick,
    pub body: talk::Body,
    /// the right of all of it to lie here
    pub room: sark::Room,
    pub offer: reply::Offer,
    /// what its head is refused for once the body is whole
    pub refusal: Option<sark::Refusal>,
}

/// a page that has not answered yet
pub(crate) struct Run {
    pub offer: reply::Offer,
    pub kept: Option<rc::Rc<head::Kept>>,
}

/// what a stream is kept for once its head has been read
pub(crate) enum State<H> {
    Comes(Box<Gather<H>>),
    Runs(Run),
    /// what stays of a request, and with it the right of its body to lie here
    Holds(Box<(Self, sark::Share)>),
    Flows(Box<talk::Flow>),
    Sends(bytes::Rest<reply::Owed>),
    Both(Box<(bytes::Rest<reply::Owed>, Self)>),
    Left(sark::Gone),
}

/// between the head and the end, or still before the head
pub(crate) enum Stage<H> {
    Skip(u64),
    /// and whether it named a deadline
    Open(State<H>, bool),
}

impl<H> State<H> {
    /// what is left of an answer
    pub(crate) fn follow(sent: reply::Sent) -> crate::Result<Option<Self>> {
        use crate::Code;
        use sark::reply::Then;
        let more = match sent {
            reply::Sent::Near(_) => return Ok(None),
            reply::Sent::Text(text) => {
                let text = reply::Owed::from(text);
                return Ok(Some(Self::Sends(text.into())));
            }
            reply::Sent::Busy => return Err(Code::Reject),
            reply::Sent::More(more) if more.is_lost => return Err(Code::Internal),
            reply::Sent::More(more) => *more,
        };
        let then = match more.then {
            Some(Then::File(rest)) => Some(Self::Flows(talk::Flow::file(rest.size()))),
            Some(Then::Lines(lines)) => Some(Self::Sends(lines.into())),
            Some(Then::Later(_)) => return Err(Code::Internal),
            None => None,
        };
        Ok(match (more.text, then) {
            (None, then) => then,
            (Some(text), None) => Some(Self::Sends(text.into())),
            (Some(text), Some(then)) => Some(Self::Both(Box::new((text.into(), then)))),
        })
    }

    /// does nobody read its request, whatever the peer still sends
    pub(crate) const fn is_said(&self) -> bool {
        match self {
            Self::Comes(_) => false,
            Self::Flows(flow) => flow.body.is_unread(),
            _ => true,
        }
    }
}
