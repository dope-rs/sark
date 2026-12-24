use crate::request;

mod accept;
mod coding;
mod fields;
mod host;
mod kept;
mod known;
mod lines;
mod list;
mod name;
mod notice;
mod path;
pub(crate) mod scan;
mod terms;

pub use accept::Accept;
pub use coding::Coding;
pub use fields::{Fields, held::Held, later::Later, own::Own, reads::Reads, slot::Slot};
pub use host::Host;
pub use kept::Kept;
pub(crate) use kept::Letters;
pub use known::Known;
pub use lines::Lines;
pub use list::List;
pub use name::Name;
pub use notice::Notice;
pub(crate) use path::asked::{Asked, Rest};
pub use path::{Path, found::Found, look::Look, paths::Paths};
pub use terms::Terms;

pub const LIMIT: usize = 16 << 10;

pub(crate) const fn letters(mut rest: &[u8]) -> u128 {
    use o3::data::bytes::scan::ALNUM;
    let mut set = ALNUM;
    while let [byte, tail @ ..] = rest {
        set |= 1 << *byte;
        rest = tail;
    }
    set
}

#[derive(Clone, Copy, Debug)]
pub struct Head<'a> {
    pub text: &'a [u8],
    pub verb: crate::Verb,
    pub target: request::Target<'a>,
    pub host: Option<Host<'a>>,
    pub lines: Lines<'a>,
    pub accept: Accept,
    pub body: Notice<'a>,
    /// so many letters of its lines stand before the first one that a file asks for
    pub wants: Option<usize>,
}

impl<'a> Head<'a> {
    /// what a page sees that has all it asked of its head
    pub const NONE: Self = {
        let none: &[u8] = b"";
        Self {
            text: none,
            verb: crate::Verb::Get,
            target: request::Target {
                path: none,
                query: none,
            },
            host: None,
            lines: Lines(none),
            accept: Accept::ANY,
            body: Notice {
                media: None,
                length: None,
                expect: false,
                upgrade: None,
            },
            wants: None,
        }
    };

    pub fn new(text: &'a [u8], verb: crate::Verb, target: request::Target<'a>) -> Self {
        Self {
            text,
            verb,
            target,
            host: None,
            lines: Lines(text.split_at(0).0),
            accept: Accept::ANY,
            body: Notice::default(),
            wants: None,
        }
    }

    pub fn terms(&self) -> Option<Terms<'a>> {
        Some(Terms {
            verb: self.verb,
            lines: Lines(self.lines.0.get(self.wants?..)?),
        })
    }

    pub fn read<F: Fields<'a>>(&self) -> F::Slots {
        use crate::request::Entries;
        let query = Entries::new(self.target.query);
        let mut slots = query.fill::<F>();
        if let Some(host) = self.host {
            host.file::<F>(&mut slots);
        }
        self.lines.fill::<F>(&mut slots);
        slots
    }
}
