use crate::ask;
use sark::head;

/// the head of an answer, as a client reads it
#[derive(Debug)]
pub struct Answer<'a> {
    pub code: ask::Code,
    pub lines: head::Lines<'a>,
    pub upgrade: Option<&'a [u8]>,
    pub body: crate::Body,
    /// its body goes out in another `transfer-encoding` than chunks
    pub is_coded: bool,
    pub is_last: bool,
    /// of the head
    pub size: usize,
}

impl<'a> Answer<'a> {
    pub fn read<F: head::Fields<'a>>(
        window: &'a [u8],
        verb: sark::Verb,
    ) -> Result<Option<(Self, F::Slots)>, sark::Refusal> {
        use crate::{Chunks, Reader, Said, body::Coding};
        use o3::{
            data::bytes::scan::{Class, PRINT},
            proof::decimal::{Entire, Liberal, Parsing, Signless},
        };
        let Some((version, rest)) = window.split_first_chunk::<8>() else {
            return if window.contains(&b'\n') {
                Err(sark::Refusal::Bad)
            } else {
                Ok(None)
            };
        };
        let mut said = Said::version(version)?;
        let is_old = said.contains(Said::OLD);
        let Some(([b' ', a, b, c, b' '], reason)) = rest.split_first_chunk::<5>() else {
            return if rest.len() < 5 && !rest.contains(&b'\n') {
                Ok(None)
            } else {
                Err(sark::Refusal::Bad)
            };
        };
        let code = Parsing::<u16, Signless, Liberal, Entire>::parse(&[*a, *b, *c])
            .map_err(|_digits| sark::Refusal::Bad)?;
        let code = ask::Code::try_from(code)?;
        let (is_bare, is_good) = match code {
            ask::Code::Status(status) => (status.is_bare(), status.is_success()),
            ask::Code::Switch | ask::Code::Info(_) => (true, false),
        };
        let fields = match Class::<{ PRINT | 1 << b'\t' }, false>::cut(reason).1 {
            [b'\r', b'\n', fields @ ..] => fields,
            [] | [b'\r'] => return Ok(None),
            _ => return Err(sark::Refusal::Bad),
        };
        let tunnel = verb == sark::Verb::Connect && is_good;
        let mut rows = Reader::new(fields);
        let mut upgrade = None;
        let mut length = None;
        let mut coding = Coding::None;
        let mut slots = F::Slots::default();
        let tail = loop {
            use crate::Fault;
            use sark::head::Known;
            if let Some(tail) = rows.over() {
                break tail;
            }
            match rows.line() {
                Err(Fault::More) => return Ok(None),
                Err(_) => return Err(sark::Refusal::Bad),
                Ok((name, value)) => match Known::find(name) {
                    Some(Known::Link) => {
                        said = said.with(Said::link(value).ok_or(sark::Refusal::Bad)?);
                    }
                    Some(Known::Upgrade) if upgrade.replace(value).is_some() => {
                        return Err(sark::Refusal::Bad);
                    }
                    Some(Known::Length) if !tunnel => {
                        let size = Parsing::<u64, Signless, Liberal, Entire>::parse(value)
                            .map_err(|_digits| sark::Refusal::Bad)?;
                        if length.replace(size).is_some() {
                            return Err(sark::Refusal::Bad);
                        }
                    }
                    Some(Known::Transfer) if is_old && !tunnel => {
                        return Err(sark::Refusal::Bad);
                    }
                    Some(Known::Transfer) if !tunnel => {
                        coding = coding.add(value).ok_or(sark::Refusal::Bad)?;
                    }
                    _ => F::line(&mut slots, name, value),
                },
            }
        };
        let body = match (length, coding) {
            (Some(_), Coding::Other | Coding::Chunked | Coding::Over) => {
                return Err(sark::Refusal::Bad);
            }
            _ if verb == sark::Verb::Head || is_bare || tunnel => crate::Body::None,
            (Some(size), Coding::None) => crate::Body::sized(size),
            (None, Coding::None | Coding::Other) => crate::Body::Open,
            (None, Coding::Chunked | Coding::Over) => crate::Body::Chunked(Chunks::NEW),
        };
        let start = window.len() - fields.len();
        let size = window.len() - tail.len();
        let answer = Self {
            code,
            lines: head::Lines::new(&window[start..size - b"\r\n".len()]),
            upgrade: if said.contains(Said::UPGRADE) {
                upgrade
            } else {
                None
            },
            body,
            is_coded: matches!(coding, Coding::Other | Coding::Over),
            is_last: body == crate::Body::Open || said.contains(Said::LAST) || said.is_old(),
            size,
        };
        Ok(Some((answer, slots)))
    }
}
