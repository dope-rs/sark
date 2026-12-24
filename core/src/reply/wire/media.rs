use crate::{head, reply};

/// a media type with the lines of a head that tell of it, made when it is compiled
#[derive(Debug)]
pub struct Media {
    pub name: &'static str,
    pub(in crate::reply) packs: bool,
    kinds: [[reply::Kind; 4]; 3],
}

impl Media {
    pub const fn new(name: &'static str) -> Self {
        const fn all(wire: reply::Wire, name: &str) -> [reply::Kind; 4] {
            [
                reply::Kind::new(wire, name, None),
                reply::Kind::new(wire, name, Some(head::Coding::Plain)),
                reply::Kind::new(wire, name, Some(head::Coding::Gzip)),
                reply::Kind::new(wire, name, Some(head::Coding::Brotli)),
            ]
        }
        Self {
            name,
            packs: is_text(name.as_bytes()),
            kinds: [
                all(reply::Wire::One, name),
                all(reply::Wire::Two, name),
                all(reply::Wire::Three, name),
            ],
        }
    }

    /// a 200 up to its date on HTTP/1.1
    pub const ONE: &'static [u8; 23] = b"HTTP/1.1 200 OK\r\ndate: ";

    #[inline(always)]
    pub const fn kind(&self, wire: reply::Wire, coding: Option<head::Coding>) -> &reply::Kind {
        &self.kinds[wire as usize][place(coding)]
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
