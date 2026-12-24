use crate::{files, reply};
use dope_manifold::{io, log};

/// how much of an answer is out, and what the wire has still to send
#[must_use]
pub enum Sent {
    /// all is out, with so many bytes of the body
    Near(usize),
    /// the head is out and this text follows
    Text(reply::Own),
    More(Box<reply::More>),
    /// there is no place for its text: nothing of it is out, and nothing is kept
    Busy,
}

const _: () = assert!(size_of::<Sent>() == 16);

impl From<reply::More> for Sent {
    fn from(mut more: reply::More) -> Self {
        if more.is_bare() {
            match more.text.take() {
                None => return Self::Near(more.near),
                Some(text) if more.near == 0 => return text.into(),
                text => more.text = text,
            }
        }
        Self::More(more.into())
    }
}

impl From<reply::Owed> for Sent {
    fn from(text: reply::Owed) -> Self {
        match text.try_into() {
            Ok(text) => Self::Text(text),
            Err(text) => {
                let more = reply::More {
                    text: Some(text),
                    ..reply::More::default()
                };
                Self::More(more.into())
            }
        }
    }
}

impl Sent {
    /// what lies in its window is out with so many bytes of a body, a text on the heap once it has its place
    #[inline(always)]
    pub(super) fn done(
        sheet: reply::Sheet<'_>,
        (head, size): (usize, usize),
        seen: &io::Seen<'_, '_>,
    ) -> Self {
        match sheet.finish() {
            None => Self::Near(size),
            Some(text) => Self::hand(None, (Some(text), head), None, seen),
        }
    }

    /// a head, and what follows it by itself; on the heap they are one text
    pub(super) fn both(
        mut sheet: reply::Sheet<'_>,
        (load, lines): (Option<reply::Load>, Option<reply::Load>),
        seen: &io::Seen<'_, '_>,
    ) -> Self {
        let load = match load {
            Some(load) if !sheet.is_own() && lines.is_none() => {
                let Ok(text) = load.owe(seen) else {
                    return Self::Busy;
                };
                sheet.finish();
                return text.into();
            }
            load => load,
        };
        if !sheet.is_own() {
            return Self::hand(Some(sheet), (load, 0), lines, seen);
        }
        let head = sheet.size();
        let text = match load {
            Some(load) => [sheet.text(), load.as_ref()].concat(),
            None => sheet.into(),
        };
        Self::hand(None, (Some(text.into()), head), lines, seen)
    }

    /// a text with so much of a head in front, and lines behind it: each has its place before `front` goes out
    #[inline(never)]
    pub(super) fn hand(
        front: Option<reply::Sheet<'_>>,
        (text, head): (Option<reply::Load>, usize),
        lines: Option<reply::Load>,
        seen: &io::Seen<'_, '_>,
    ) -> Self {
        let owe = |text: Option<reply::Load>| text.map(|text| text.owe(seen)).transpose();
        let (Ok(text), Ok(lines)) = (owe(text), owe(lines)) else {
            return Self::Busy;
        };
        if let Some(front) = front {
            front.finish();
        }
        let more = reply::More {
            text,
            head,
            then: lines.map(reply::Then::Lines),
            ..reply::More::default()
        };
        more.into()
    }

    pub fn lost(error: Option<crate::Error>) -> Self {
        let more = reply::More {
            is_lost: true,
            error,
            ..reply::More::default()
        };
        Self::More(more.into())
    }

    /// what is left of it, unless nothing of it is out at all
    fn more(self) -> Option<Box<reply::More>> {
        match self {
            Self::More(more) => Some(more),
            Self::Busy => None,
            sent => Some(Box::new(sent.into())),
        }
    }

    pub(super) fn then(self, then: reply::Then) -> Self {
        let Some(mut more) = self.more() else {
            return Self::Busy;
        };
        more.then = Some(then);
        Self::More(more)
    }

    pub fn caused(self, error: crate::Error) -> Self {
        let Some(mut more) = self.more() else {
            return Self::Busy;
        };
        more.error = Some(error);
        Self::More(more)
    }

    pub const fn is_out(&self) -> bool {
        matches!(self, Self::Near(_))
    }

    /// what has begun can not be brought to its end
    pub fn is_lost(&self) -> bool {
        match self {
            Self::More(more) => more.is_lost,
            Self::Busy => true,
            Self::Near(_) | Self::Text(_) => false,
        }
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
