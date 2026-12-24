use crate::{files, reply};
use dope_manifold::log;
use std::rc;

/// how much of an answer is out, and what the wire has still to send
#[must_use]
pub enum Sent {
    /// all is out, with so many bytes of the body
    Near(usize),
    /// the head is out and this text follows
    Text(rc::Rc<Vec<u8>>),
    More(Box<reply::More>),
}

const _: () = assert!(size_of::<Sent>() == 16);

impl From<Sent> for Box<reply::More> {
    fn from(sent: Sent) -> Self {
        match sent {
            Sent::More(more) => more,
            sent => Self::new(sent.into()),
        }
    }
}

impl Sent {
    pub fn lost(error: Option<crate::Error>) -> Self {
        let more = reply::More {
            is_lost: true,
            error,
            ..reply::More::default()
        };
        Self::More(more.into())
    }

    pub(super) fn and(self, load: reply::Load) -> Self {
        match (self, load) {
            (Self::Near(_), reply::Load::Own(text)) => Self::Text(text),
            (sent, load) => {
                let mut more = Box::<reply::More>::from(sent);
                more.push(load);
                Self::More(more)
            }
        }
    }

    pub(super) fn then(self, then: Option<reply::Then>) -> Self {
        let mut more = Box::<reply::More>::from(self);
        more.then = then;
        Self::More(more)
    }

    pub fn caused(self, error: crate::Error) -> Self {
        let mut more = Box::<reply::More>::from(self);
        more.error = Some(error);
        Self::More(more)
    }

    pub const fn is_out(&self) -> bool {
        matches!(self, Self::Near(_))
    }

    pub fn is_lost(&self) -> bool {
        matches!(self, Self::More(more) if more.is_lost)
    }

    /// does a file follow, or an answer that waits for one
    pub fn is_far(&self) -> bool {
        matches!(self, Self::More(more) if more.is_far())
    }

    /// the answer that waits for its file
    pub fn later(self) -> Result<files::Later, Self> {
        let Self::More(mut more) = self else {
            return Err(self);
        };
        match more.then.take() {
            Some(reply::Then::Later(later)) => Ok(later),
            then => {
                more.then = then;
                Err(Self::More(more))
            }
        }
    }

    pub fn file(&self) -> Option<&files::Rest> {
        match self {
            Self::More(more) => match &more.then {
                Some(reply::Then::File(rest)) => Some(rest),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn told<L: log::Log>(self, route: &'static str) -> Self {
        match self {
            Self::More(more) => tell::<L>(route, more),
            sent => sent,
        }
    }
}

#[cold]
fn tell<L: log::Log>(route: &'static str, mut more: Box<reply::More>) -> Sent {
    if let Some(error) = more.error.take() {
        L::error(format_args!("{route} answered {error}"));
    }
    if more.is_left() {
        Sent::More(more)
    } else {
        Sent::Near(more.near)
    }
}
