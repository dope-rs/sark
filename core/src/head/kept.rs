use crate::head;
use std::range;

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

/// a head, and its body as far as it has come
#[derive(Clone)]
pub struct Kept {
    text: Vec<u8>,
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

impl Default for Kept {
    fn default() -> Self {
        Self {
            text: Vec::new(),
            end: 0,
            most: 0,
            said: Said::new(&head::Head::NONE, None, Places::default()),
        }
    }
}

impl Kept {
    pub fn new(head: &head::Head<'_>, most: usize) -> Self {
        if let Ok(kept) = Self::whole(head, most) {
            return kept;
        }
        let mut kept = Self::default();
        let lines = head.lines.map(|(name, value)| (name.raw(), value.raw()));
        kept.fill(head, None, lines, most);
        kept
    }

    /// a head whose parts lie in one text
    fn whole(head: &head::Head<'_>, most: usize) -> Result<Self, ()> {
        let place = |part| head.text.subslice_range(part).ok_or(());
        let host = head.host.map(crate::head::Host::get);
        let places = Places {
            path: place(head.target.path)?,
            query: place(head.target.query)?,
            lines: place(head.lines.0)?,
            host: host.map(place).transpose()?,
            media: head.body.media.map(place).transpose()?,
            upgrade: head.body.upgrade.map(place).transpose()?,
        };
        let end = head.text.len();
        Ok(Self {
            text: head.text.to_vec(),
            end,
            most: most.min(isize::MAX as usize - end),
            said: Said::new(head, None, places),
        })
    }

    pub(crate) const fn room(&self) -> usize {
        self.text.capacity()
    }

    /// a body follows, and nobody will ask for its head
    pub(crate) fn alone(&mut self, most: usize) {
        use std::mem::take;
        let mut text = take(&mut self.text);
        text.clear();
        *self = Self {
            text,
            most: most.min(isize::MAX as usize),
            ..Self::default()
        };
    }

    pub(crate) fn fill<'a>(
        &mut self,
        head: &head::Head<'_>,
        known: Option<&'static head::Path>,
        lines: impl Iterator<Item = (&'a [u8], &'a [u8])>,
        most: usize,
    ) {
        let text = &mut self.text;
        text.clear();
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
        let end = text.len();
        let places = Places {
            path,
            query,
            lines: Place::from(start..end),
            host,
            media,
            upgrade,
        };
        self.end = end;
        self.most = most.min(isize::MAX as usize - end);
        self.said = Said {
            wants: head.wants.and(Some(0)),
            ..Said::new(head, known, places)
        };
    }

    pub fn push(&mut self, part: &[u8]) -> Result<(), crate::Refusal> {
        let size = self.body().len() + part.len();
        if size > self.most {
            return Err(crate::Refusal::Large);
        }
        let came = self.end + size;
        if came > self.text.capacity() {
            let told = self.said.length;
            let whole = told.map_or(self.most, |told| told.min(self.most as u64) as usize);
            let room = came.max((self.end + whole).min(2 * came));
            self.text.reserve_exact(room - self.text.len());
        }
        self.text.extend_from_slice(part);
        Ok(())
    }

    pub fn found(&self) -> head::Found<'_> {
        match self.said.known {
            Some(path) => head::Found::Known(path, 0),
            None => head::Found::Text(&self.text[self.said.places.path]),
        }
    }

    pub fn body(&self) -> &[u8] {
        &self.text[self.end..]
    }

    pub fn terms(&self) -> Option<head::Terms<'_>> {
        let lines = &self.text[self.said.places.lines];
        Some(head::Terms {
            verb: self.said.verb,
            lines: head::Lines(lines.get(self.said.wants?..)?),
        })
    }

    pub fn head(&self) -> head::Head<'_> {
        use crate::{head::Notice, request::Target};
        let text = &self.text[..self.end];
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
