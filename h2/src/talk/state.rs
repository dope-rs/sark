use crate::talk;
use sark::{head, reply};
use std::rc;

/// what a stream still does
pub(crate) enum State {
    /// its page waits
    Runs(Option<rc::Rc<head::Kept>>),
    /// its page reads its body and writes its answer in pieces
    Flows(talk::Flow),
    /// its answer goes out
    Sends(talk::Send),
    /// only the end of its body has to be said
    End,
    Close,
    Left(sark::Gone),
}

impl State {
    pub(crate) fn follow(more: reply::More, end: Self) -> Self {
        use sark::reply::Then;
        let reply::More {
            text, head, then, ..
        } = more;
        let (file, tail) = match then {
            Some(Then::File(rest)) => (Some(rest.size()), None),
            Some(Then::Lines(lines)) => (None, Some(lines)),
            Some(Then::Later(_)) | None => (None, None),
        };
        let send = text.map(|text| talk::Send::new(text, head, tail));
        match file {
            Some(size) => Self::Flows(talk::Flow::rest(size, send)),
            None => send.map_or(end, Self::Sends),
        }
    }
}
