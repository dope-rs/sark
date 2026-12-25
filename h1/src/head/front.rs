use crate::{body, head::first};
use sark::head;

/// the front of a head, and its lines, that nobody has read
pub(crate) struct Front<'a> {
    pub(crate) head: head::Head<'a>,
    pub(crate) said: crate::Said,
    coding: body::Coding,
    /// has a line said the host
    is_named: bool,
    rest: &'a [u8],
}

impl<'a> Front<'a> {
    /// as nearly every request spells it
    pub(crate) fn usual(window: &'a [u8]) -> Option<Self> {
        use sark::{Verb, request::Target};
        let (verb, text) = Verb::lead(window)?;
        let (target, lines) = Target::lead(text, b" HTTP/1.1\r\n")?;
        let (host, rest) = match head::Host::lead(lines) {
            Some((host, rest)) => (Some(host), rest),
            None => (None, lines),
        };
        let asked = (verb, target, host);
        Some(Self::new(window, asked, (lines, rest), crate::Said::NONE))
    }

    /// where it begins: empty lines before it are passed
    pub(crate) fn begin(mut window: &[u8]) -> &[u8] {
        while let Some(rest) = window.strip_prefix(b"\r\n") {
            window = rest;
        }
        window
    }

    /// however it is spelled
    #[cold]
    #[inline(never)]
    pub(crate) fn other(text: &'a [u8]) -> Result<Self, crate::Short> {
        use crate::head::first::read;
        use o3::data::bytes::scan::Class;
        let (line, rest) = Class::<{ crate::Reader::LINE }, false>::cut(text);
        let lines = match rest {
            [b'\r', b'\n', lines @ ..] => lines,
            [] | [b'\r'] => return Err(crate::Short::More),
            _ => return Err(sark::Refusal::Bad.into()),
        };
        let (asked, old) = read(line)?;
        Ok(Self::new(text, asked, (lines, lines), old))
    }

    fn new(
        text: &'a [u8],
        (verb, target, host): first::Asked<'a>,
        (lines, rest): (&'a [u8], &'a [u8]),
        old: crate::Said,
    ) -> Self {
        use sark::head::Lines;
        Self {
            head: head::Head {
                host,
                lines: Lines::new(lines),
                ..head::Head::new(text, verb, target)
            },
            said: crate::Said::verb(verb).with(old),
            coding: body::Coding::None,
            is_named: rest.len() != lines.len(),
            rest,
        }
    }

    /// reads its lines for a page: what its answer will owe, and what stands behind them
    #[inline(always)]
    pub(crate) fn ask<'s, 'd, A: sark::App<'d>, P: sark::Page<'d, A>>(
        &mut self,
        asks: &mut <P::Asks<'s> as head::Fields<'s>>::Slots,
    ) -> Result<(crate::After, &'a [u8]), crate::Short>
    where
        'a: 's,
    {
        use sark::head::Fields;
        let names = const { &crate::Names::of::<A, P>() };
        let is_bare = const {
            <P::Asks<'s> as Fields<'s>>::NAMES.is_empty()
                && <P::Asks<'s> as Fields<'s>>::COOKIES.is_empty()
        };
        if is_bare {
            self.serve::<()>(names, &mut ())
        } else {
            self.serve::<P::Asks<'s>>(names, asks)
        }
    }

    /// reads its lines for a server: a head has so many letters and no more, however they come
    #[inline(always)]
    pub(crate) fn serve<'s, F: head::Fields<'s>>(
        &mut self,
        names: &crate::Names,
        slots: &mut F::Slots,
    ) -> Result<(crate::After, &'a [u8]), crate::Short>
    where
        'a: 's,
    {
        use sark::head::LIMIT;
        let read = self.fill::<F>(names, slots)?;
        if self.head.text.len() > LIMIT {
            return Err(sark::Refusal::Head.into());
        }
        Ok(read)
    }

    /// reads its lines, for the server and for the slots of a page
    #[inline(always)]
    pub(crate) fn fill<'s, F: head::Fields<'s>>(
        &mut self,
        names: &crate::Names,
        slots: &mut F::Slots,
    ) -> Result<(crate::After, &'a [u8]), crate::Short>
    where
        'a: 's,
    {
        let rest = match self.rest.strip_prefix(b"\r\n") {
            Some(rest) => rest,
            None => self.walk::<F>(names, slots)?,
        };
        if !self.is_named && !self.said.contains(crate::Said::OLD) {
            return Err(sark::Refusal::Bad.into());
        }
        if let Some(host) = self.head.host {
            host.file::<F>(slots);
        }
        self.head.lines = self.head.lines.until(rest);
        self.head.text = self.head.text.split_at(self.head.text.len() - rest.len()).0;
        let mut after = crate::After::new(self.said);
        after.left = self.coding.body(self.head.body.length)?;
        after.ends(self.said.is_old());
        Ok((after, rest))
    }

    /// goes over the lines, and gives what stands behind them
    fn walk<'s, F: head::Fields<'s>>(
        &mut self,
        names: &crate::Names,
        slots: &mut F::Slots,
    ) -> Result<&'a [u8], crate::Fault>
    where
        'a: 's,
    {
        let mut lines = crate::Reader::new(self.rest);
        let rest = loop {
            use std::ops::ControlFlow;
            let entry = match lines.find(names)? {
                ControlFlow::Continue(entry) => entry,
                ControlFlow::Break(rest) => break rest,
            };
            let line = lines.rest();
            let value = lines.value(entry.size())?;
            if let Some(known) = entry.known {
                self.file(known, value, line)?;
            }
            if const { !F::COOKIES.is_empty() } && entry.known == Some(head::Known::Cookie) {
                F::crumbs(slots, value);
            }
            let mut at = if const { F::NAMES.is_empty() } {
                None
            } else {
                entry.own()
            };
            while let Some(own) = at {
                use sark::request::{Code, Text};
                F::file(slots, own, Text::new(value, Code::Line));
                at = names.twin(own);
            }
        };
        if self.head.body.upgrade.is_some() && !self.said.is_upgrade() {
            self.head.body.upgrade = None;
        }
        Ok(rest)
    }

    /// what a line says to the server
    fn file(
        &mut self,
        known: head::Known,
        value: &'a [u8],
        line: &'a [u8],
    ) -> Result<(), crate::Fault> {
        let body = &mut self.head.body;
        let is_twice = match known {
            head::Known::Host => return self.host(value),
            head::Known::Transfer if self.said.contains(crate::Said::OLD) => true,
            head::Known::Transfer => {
                self.coding = self.coding.add(value).ok_or(crate::Fault::Bad)?;
                false
            }
            head::Known::Length => {
                use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
                let length = Parsing::<i64, Signless, Liberal, Entire>::parse(value)
                    .map_err(|_digits| crate::Fault::Bad)?;
                body.length.replace(length.cast_unsigned()).is_some()
            }
            head::Known::Media => body.media.replace(value).is_some(),
            head::Known::Upgrade => body.upgrade.replace(value).is_some(),
            head::Known::Link => {
                let link = crate::Said::link(value).ok_or(crate::Fault::Bad)?;
                self.said = self.said.with(link);
                false
            }
            head::Known::Coding => {
                self.head.accept = self.head.accept.with(value);
                false
            }
            head::Known::Expect if self.said.contains(crate::Said::OLD) => false,
            head::Known::Expect if value.eq_ignore_ascii_case(b"100-continue") => {
                body.expect = true;
                false
            }
            head::Known::Expect => return Err(crate::Fault::Expect),
            known => {
                if known.is_in(head::Known::WANTS) {
                    let from = self.head.lines.len() - line.len();
                    self.head.wants.get_or_insert(from);
                }
                false
            }
        };
        if is_twice {
            return Err(crate::Fault::Bad);
        }
        Ok(())
    }

    /// the host that a line names, there is one such line
    #[inline(never)]
    fn host(&mut self, value: &'a [u8]) -> Result<(), crate::Fault> {
        let host = head::Host::parse(value).ok_or(crate::Fault::Bad)?;
        if self.is_named {
            return Err(crate::Fault::Bad);
        }
        self.is_named = true;
        self.head.host = self.head.host.or(Some(host));
        Ok(())
    }
}
