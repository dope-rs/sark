use crate::{head, reply};
use o3::data::bytes::write;

/// a media type with the lines of a head that tell of it, made when it is compiled
#[derive(Debug)]
pub struct Media {
    pub name: &'static str,
    pub(in crate::reply) packs: bool,
    /// by the coding of what is sent
    one: [reply::Kind; 4],
    three: [write::Fixed<192>; 4],
    pub(super) line: Option<reply::Line>,
}

impl Media {
    pub const fn new(name: &'static str) -> Self {
        const CODINGS: [Option<head::Coding>; 4] = [
            None,
            Some(head::Coding::Plain),
            Some(head::Coding::Gzip),
            Some(head::Coding::Brotli),
        ];
        let mut one = [const { reply::Kind::new("", None) }; 4];
        let mut three = [write::Fixed::BLANK; 4];
        let mut at = 0;
        while at < CODINGS.len() {
            use crate::reply::Wire;
            one[at] = reply::Kind::new(name, CODINGS[at]);
            three[at] = Wire::Three.lines(name, CODINGS[at]);
            at += 1;
        }
        let line = if name.is_empty() {
            None
        } else {
            use crate::head::Name;
            Some(reply::Line::new(Name::new("content-type"), name))
        };
        Self {
            name,
            packs: is_text(name.as_bytes()),
            one,
            three,
            line,
        }
    }

    /// a 200 up to its date on HTTP/1.1
    pub const ONE: &'static [u8; 23] = b"HTTP/1.1 200 OK\r\ndate: ";

    #[inline(always)]
    pub(in crate::reply) const fn one(&self, coding: Option<head::Coding>) -> &reply::Kind {
        &self.one[place(coding)]
    }

    #[inline(always)]
    pub(super) const fn three(&self, coding: Option<head::Coding>) -> &write::Fixed<192> {
        &self.three[place(coding)]
    }
}

const fn place(coding: Option<head::Coding>) -> usize {
    match coding {
        None => 0,
        Some(head::Coding::Plain) => 1,
        Some(head::Coding::Gzip) => 2,
        Some(head::Coding::Brotli) => 3,
    }
}

const fn is_text(name: &[u8]) -> bool {
    const TEXTS: [&[u8]; 4] = [b"text/", b"json", b"xml", b"javascript"];
    let mut rest = name;
    while !rest.is_empty() {
        let mut at = 0;
        while at < TEXTS.len() {
            if let Some((start, _)) = rest.split_at_checked(TEXTS[at].len())
                && start.eq_ignore_ascii_case(TEXTS[at])
            {
                return true;
            }
            at += 1;
        }
        rest = rest.split_at(1).1;
    }
    false
}
