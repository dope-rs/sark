use crate::head;
use dope_manifold::{conn, io};
use std::{range, rc};

type Place = range::Range<usize>;

#[derive(Clone, Copy, Default)]
struct Places {
    path: Place,
    query: Place,
    lines: Place,
    host: Option<Place>,
    media: Option<Place>,
    upgrade: Option<Place>,
}

/// what a head says beside its letters
#[derive(Clone, Copy)]
struct Said {
    verb: crate::Verb,
    known: Option<&'static head::Path>,
    places: Places,
    length: Option<u64>,
    expect: bool,
    wants: Option<usize>,
    accept: head::Accept,
}

/// a head, and its body as far as it has come; no letter of either without a place in the purse
pub struct Kept {
    text: conn::Kept,
    end: usize,
    most: usize,
    said: Said,
}

impl Said {
    fn new(head: &head::Head<'_>, known: Option<&'static head::Path>, places: Places) -> Self {
        Self {
            verb: head.verb,
            known,
            places,
            length: head.body.length,
            expect: head.body.expect,
            wants: head.wants,
            accept: head.accept,
        }
    }
}

impl Places {
    /// of a head whose parts lie in one text
    fn of(head: &head::Head<'_>) -> Result<Self, ()> {
        let place = |part| head.text.subslice_range(part).ok_or(());
        let host = head.host.map(crate::head::Host::get);
        Ok(Self {
            path: place(head.target.path)?,
            query: place(head.target.query)?,
            lines: place(head.lines.0)?,
            host: host.map(place).transpose()?,
            media: head.body.media.map(place).transpose()?,
            upgrade: head.body.upgrade.map(place).transpose()?,
        })
    }
}

impl Default for Kept {
    fn default() -> Self {
        Self {
            text: conn::Kept::new(),
            end: 0,
            most: 0,
            said: Said::new(&head::Head::NONE, None, Places::default()),
        }
    }
}

/// the letters of a head, laid down for a `Kept`
pub(crate) struct Letters {
    text: Vec<u8>,
    said: Said,
}

impl Letters {
    /// all of it, or a copy line by line where its parts lie apart
    fn of(head: &head::Head<'_>) -> Self {
        if let Ok(places) = Places::of(head) {
            return Self {
                text: head.text.to_vec(),
                said: Said::new(head, None, places),
            };
        }
        let lines = head.lines.map(|(name, value)| (name.raw(), value.raw()));
        Self::lay(Vec::new(), head, None, lines)
    }

    /// `text` is empty, its memory was used before
    pub(crate) fn lay<'a>(
        mut text: Vec<u8>,
        head: &head::Head<'_>,
        known: Option<&'static head::Path>,
        lines: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    ) -> Self {
        let mut put = |part: &[u8]| {
            let start = text.len();
            text.extend_from_slice(part);
            Place::from(start..text.len())
        };
        let path = put(if known.is_none() {
            head.target.path
        } else {
            b""
        });
        let query = put(head.target.query);
        let host = head.host.map(|host| put(host.get()));
        let media = head.body.media.map(&mut put);
        let upgrade = head.body.upgrade.map(&mut put);
        let start = text.len();
        for (name, value) in lines {
            for part in [name, b":", value, b"\n"] {
                text.extend_from_slice(part);
            }
        }
        let places = Places {
            path,
            query,
            lines: Place::from(start..text.len()),
            host,
            media,
            upgrade,
        };
        let said = Said {
            wants: head.wants.and(Some(0)),
            ..Said::new(head, known, places)
        };
        Self { text, said }
    }

    /// with what has come of its body, at most `most` of it; `Err`: it is too long, or there is no room for it
    pub(crate) fn keep(
        mut self,
        body: &[u8],
        most: usize,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Kept, crate::Refusal> {
        if body.len() > most {
            return Err(crate::Refusal::Large);
        }
        let end = self.text.len();
        self.text.extend_from_slice(body);
        match conn::Kept::gift(seen, self.text) {
            Ok(text) => Ok(Kept::over((text, end), self.said, most)),
            Err(_text) => Err(crate::Refusal::Busy),
        }
    }
}

impl Kept {
    /// `body` is what has come of it, at most `most` may
    pub fn new(
        head: &head::Head<'_>,
        body: &[u8],
        most: usize,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Self, crate::Refusal> {
        Letters::of(head).keep(body, most, seen)
    }

    /// a head of HTTP/1, copied as its peer has just sent it, so that he has paid for it; its body follows
    pub fn came(head: &head::Head<'_>, most: usize, seen: &io::Seen<'_, '_>) -> Self {
        let Letters { text, said } = Letters::of(head);
        let end = text.len();
        Self::over((conn::Kept::came(seen, text), end), said, most)
    }

    fn over((text, end): (conn::Kept, usize), said: Said, most: usize) -> Self {
        let most = most.min(isize::MAX as usize - end);
        let told = said.length.unwrap_or(u64::MAX).min(most as u64);
        Self {
            text: text.until(end + told as usize),
            end,
            most,
            said,
        }
    }

    /// a body follows, and nobody will ask for its head; how much memory lies here for it
    pub(crate) fn alone(&mut self, most: usize) -> usize {
        self.most = most.min(isize::MAX as usize);
        self.text.rest(self.most)
    }

    /// nobody asks for it any more; how much memory lies here for the next
    pub(crate) fn rest(&mut self) -> usize {
        self.end = 0;
        self.said = Said::new(&head::Head::NONE, None, Places::default());
        self.text.rest(usize::MAX)
    }

    /// its memory, empty
    pub(crate) fn empty(&mut self) -> Vec<u8> {
        use std::mem::take;
        let (mut text, _loan) = take(&mut self.text).into();
        text.clear();
        text
    }

    /// what has come of its body in this turn; one that a page holds already does not grow
    pub fn push<'w>(
        kept: &mut rc::Rc<Self>,
        (seen, input): (&io::Seen<'_, '_>, &io::Input<'w>),
        part: &'w [u8],
    ) -> Result<(), crate::Refusal> {
        let own = rc::Rc::get_mut(kept).ok_or(crate::Refusal::Busy)?;
        if own.body().len() + part.len() > own.most {
            return Err(crate::Refusal::Large);
        }
        own.text.push(seen, input, part);
        Ok(())
    }

    /// so much more of its body may come
    pub fn spare(&self) -> usize {
        self.most - self.body().len()
    }

    fn letters(&self) -> &[u8] {
        &self.text.as_ref()[..self.end]
    }

    pub fn found(&self) -> head::Found<'_> {
        match self.said.known {
            Some(path) => head::Found::Known(path, 0),
            None => head::Found::Text(&self.letters()[self.said.places.path]),
        }
    }

    pub fn body(&self) -> &[u8] {
        &self.text.as_ref()[self.end..]
    }

    pub fn terms(&self) -> Option<head::Terms<'_>> {
        let lines = &self.letters()[self.said.places.lines];
        Some(head::Terms {
            verb: self.said.verb,
            lines: head::Lines(lines.get(self.said.wants?..)?),
        })
    }

    pub fn head(&self) -> head::Head<'_> {
        use crate::{head::Notice, request::Target};
        let text = self.letters();
        let (said, places) = (&self.said, &self.said.places);
        head::Head {
            text,
            verb: said.verb,
            target: Target {
                path: self.found().text(),
                query: &text[places.query],
            },
            host: places.host.map(|place| crate::head::Host(&text[place])),
            lines: head::Lines(&text[places.lines]),
            accept: said.accept,
            body: Notice {
                media: places.media.map(|place| &text[place]),
                length: said.length,
                expect: said.expect,
                upgrade: places.upgrade.map(|place| &text[place]),
            },
            wants: said.wants,
        }
    }
}
