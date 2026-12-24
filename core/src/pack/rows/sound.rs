use crate::{head, pack::rows, request};
use dope_manifold::io;
use std::rc;

type Line<'a> = (&'a [u8], &'a [u8]);

/// a block that was judged and is right
#[derive(Clone, Copy)]
pub struct Sound<'a>(pub(super) &'a rows::Section<'a>);

const _: () = assert!(size_of::<Sound<'_>>() == 8);

impl<'a> Sound<'a> {
    pub fn verb(self) -> crate::Verb {
        self.0.verb()
    }

    /// no page asks for more letters than this
    pub const fn size(self) -> usize {
        self.0.size()
    }

    /// what a page is found by; `OPTIONS *` asks the server, not a page
    #[inline(always)]
    pub fn route(self) -> Option<(crate::Verb, head::Found<'a>)> {
        let (verb, found) = (self.verb(), self.found());
        let is_star = matches!(found, head::Found::Text(b"*")) && verb == crate::Verb::Options;
        (!is_star).then_some((verb, found))
    }

    #[inline(always)]
    fn found(self) -> head::Found<'a> {
        match self.0.tally.asked {
            head::Asked::Text => head::Found::Text(self.target().path),
            head::Asked::Known(path) => head::Found::Known(path, 0),
            head::Asked::Coded(rest) => head::Found::Known(rest.path, rest.part),
        }
    }

    #[inline(always)]
    fn target(self) -> request::Target<'a> {
        use crate::head::Rest;
        let (field, end) = self.0.rows.facts[rows::Sort::Path as usize];
        match self.0.tally.asked {
            head::Asked::Text => {}
            head::Asked::Known(path) | head::Asked::Coded(Rest { path, .. }) => {
                return request::Target {
                    path: path.text.as_bytes(),
                    query: field.value.of(self.0.text),
                };
            }
        }
        let Some(value) = self.0.part(rows::Sort::Path) else {
            return request::Target {
                path: self.0.host(),
                query: b"",
            };
        };
        request::Target::split(value, end)
    }

    pub fn is_silent(self) -> bool {
        self.0.tally.count.has_flag(rows::Entry::SILENT)
    }

    pub fn is_tunnel(self) -> bool {
        self.0.tally.count.has_flag(rows::Entry::ODD) && self.verb() == crate::Verb::Connect
    }

    pub fn length(self) -> Option<u64> {
        let (_, length) = self.0.rows.facts[rows::Sort::Length as usize];
        let is_told = self.0.tally.count.has_sort(rows::Sort::Length);
        is_told.then_some(length)
    }

    pub fn accept(self) -> head::Accept {
        let count = &self.0.tally.count;
        if !count.has_flag(rows::Entry::CODING) {
            return head::Accept::ANY;
        }
        if count.late & rows::Entry::CODING != 0 {
            return self.codings();
        }
        head::Accept(self.0.rows.facts[rows::Sort::Coding as usize].1)
    }

    #[cold]
    #[inline(never)]
    fn codings(self) -> head::Accept {
        let lines = self.lines::<()>(true);
        let lines = lines.filter(|(name, _value)| head::Known::Coding.is_named(name));
        lines.fold(head::Accept::ANY, |accept, (_name, value)| {
            accept.with(value)
        })
    }

    #[inline(always)]
    pub fn head(self) -> head::Head<'a> {
        use crate::head::{Lines, Notice};
        let count = &self.0.tally.count;
        head::Head {
            text: self.0.text,
            verb: self.verb(),
            target: self.target(),
            host: Some(head::Host(self.0.host())),
            lines: Lines::new(b""),
            accept: self.accept(),
            body: Notice {
                media: self.0.part(rows::Sort::Media),
                length: self.length(),
                expect: count.has_flag(rows::Entry::EXPECT),
                upgrade: self.0.part(rows::Sort::Protocol),
            },
            wants: count.has_flag(rows::Entry::WANTS).then_some(0),
        }
    }

    /// the head with all its letters, also where a query stands in its code yet
    #[inline(always)]
    pub fn letters(self, pad: &'a mut rows::Pad) -> Result<head::Head<'a>, rows::Fault> {
        let mut top = self.head();
        if let head::Asked::Coded(rest) = self.0.tally.asked {
            top.target = rest.letters(pad)?;
        }
        Ok(top)
    }

    /// a head for later: what `F` asks of its lines, or `all` of them
    pub fn keep<F: head::Fields<'a>>(
        self,
        spare: &mut crate::Spare<head::Kept>,
        (top, body): (&head::Head<'a>, &[u8]),
        (most, all): (usize, bool),
        seen: &io::Seen<'_, '_>,
    ) -> Result<rc::Rc<head::Kept>, crate::Refusal> {
        let all = all || F::LINES;
        let has_host = all || const { F::NAMES.place(head::Host::NAME, 0).is_some() };
        let host = top.host.filter(|_host| has_host);
        let is_told = self.0.tally.count.has_sort(rows::Sort::Host);
        let line = host.filter(|_host| all && !is_told);
        let line = line.map(|host| (head::Host::NAME.as_bytes(), host.get()));
        let wanted = self.lines::<F>(all);
        let wanted = wanted.filter(|(name, _value)| all || is_named::<F>(name));
        let top = head::Head { host, ..*top };
        let known = match self.found() {
            head::Found::Known(path, _) if !path.is_open() => Some(path),
            _ => None,
        };
        use crate::head::Letters;
        let lines = line.into_iter().chain(wanted);
        let letters = Letters::lay(spare.text(), &top, known, lines);
        Ok(spare.take(letters.keep(body, most, seen)?))
    }

    pub fn whole(
        self,
        spare: &mut crate::Spare<head::Kept>,
        top: &head::Head<'a>,
        body: &[u8],
        seen: &io::Seen<'_, '_>,
    ) -> Result<rc::Rc<head::Kept>, crate::Refusal> {
        self.keep::<()>(spare, (top, body), (body.len(), true), seen)
    }

    /// what a page asks of its head; `pad` takes the letters of the pairs that the code of a query does not tell
    #[inline(always)]
    pub fn asks<'d, A, P>(
        self,
        pad: &'a mut rows::Pad,
    ) -> Result<<P::Asks<'a> as head::Fields<'a>>::Slots, rows::Fault>
    where
        A: crate::App<'d>,
        P: crate::Page<'d, A>,
    {
        let head::Asked::Coded(rest) = &self.0.tally.asked else {
            return Ok(self.read::<P::Asks<'a>>(self.target().query));
        };
        let keys = const {
            use crate::request::Keys;
            &Keys::of::<A, P>()
        };
        let mut slots = <P::Asks<'a> as head::Fields<'a>>::Slots::default();
        let mut left = rest.left;
        if left != 0
            && let Some(keys) = keys
        {
            left = keys.read::<P::Asks<'a>>(&mut slots, (rest.code, left));
        }
        if left != 0 {
            let query = rest.query(pad, left)?;
            slots = request::Entries::new(query).rest::<P::Asks<'a>>(slots);
        }
        Ok(self.answer::<P::Asks<'a>>(slots))
    }

    #[inline(always)]
    pub fn read<F: head::Fields<'a>>(self, query: &'a [u8]) -> F::Slots {
        self.answer::<F>(request::Entries::new(query).fill::<F>())
    }

    /// what `F` asks of the lines, behind what it asks of the query
    #[inline(always)]
    fn answer<F: head::Fields<'a>>(self, mut slots: F::Slots) -> F::Slots {
        if F::NAMES.is_empty() && F::COOKIES.is_empty() {
            return slots;
        }
        head::Host(self.0.host()).file::<F>(&mut slots);
        for (name, value) in self.lines::<F>(false) {
            F::line(&mut slots, name, value);
        }
        slots
    }

    fn lines<F: head::Fields<'a>>(self, all: bool) -> impl Iterator<Item = Line<'a>> {
        let (text, lines) = (self.0.text, self.0.rows.lines(self.0.tally));
        let lines = lines.iter();
        let near = lines.filter(move |line| all || is_near::<F>(line.name));
        near.map(|line| (line.name.of(text), line.value.of(text)))
    }
}

/// can this be one of the names that `F` asks for, by its length and the table it comes from
#[inline(always)]
fn is_near<'a, F: head::Fields<'a>>(name: rows::Place) -> bool {
    let (sizes, is_fixed) = const {
        let crumbs = !F::COOKIES.is_empty();
        let cookie = if crumbs { 1 << 6 } else { 0 };
        (F::NAMES.sizes() | cookie, F::NAMES.is_fixed() || crumbs)
    };
    (is_fixed || !name.is_fixed()) && sizes.unbounded_shr(name.size() as u32) & 1 != 0
}

fn is_named<'a, F: head::Fields<'a>>(name: &[u8]) -> bool {
    use crate::request::{Code, Text};
    let text = Text::new(name, Code::Line);
    F::NAMES.find(text, 0).is_some() || !F::COOKIES.is_empty() && head::Known::Cookie.is_named(name)
}
