use crate::{head, reply};
use o3::data::bytes::write;

/// a media type with the lines of a head that tell of it, made when it is compiled
#[derive(Debug)]
pub struct Media {
    pub name: &'static str,
    pub(in crate::reply) packs: bool,
    kinds: [[reply::Kind; 4]; 3],
    one: [write::Fixed<256>; 4],
    three: [write::Fixed<256>; 4],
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
            one: {
                let [none, plain, gzip, brotli] = all(reply::Wire::One, name);
                [one(&none), one(&plain), one(&gzip), one(&brotli)]
            },
            three: {
                let [none, plain, gzip, brotli] = all(reply::Wire::Three, name);
                [three(&none), three(&plain), three(&gzip), three(&brotli)]
            },
        }
    }

    /// a 200 up to its date on HTTP/1.1
    pub const ONE: &'static [u8; 23] = b"HTTP/1.1 200 OK\r\ndate: ";
    /// a 200 up to its date on HTTP/3, the length of HEADERS blank
    pub const THREE: &'static [u8; 10] = b"\x01\x80\0\0\0\0\0\xd9\x56\x1d";

    /// all that stands before the body of a 200 on HTTP/1.1, its date and its length blank
    pub const fn one(&self, coding: Option<head::Coding>) -> &write::Fixed<256> {
        &self.one[place(coding)]
    }

    /// all that stands before the body of a 200 on HTTP/3, its date and its lengths blank
    pub const fn three(&self, coding: Option<head::Coding>) -> &write::Fixed<256> {
        &self.three[place(coding)]
    }

    #[inline(always)]
    pub const fn kind(&self, wire: reply::Wire, coding: Option<head::Coding>) -> &reply::Kind {
        &self.kinds[wire as usize][place(coding)]
    }
}

const BLANK: [u8; 29] = [b' '; 29];

const fn one(kind: &reply::Kind) -> write::Fixed<256> {
    let front = write::Fixed::new(Media::ONE).and(&BLANK);
    front.join(&kind.text).and(b"\r\n")
}

const fn three(kind: &reply::Kind) -> write::Fixed<256> {
    let (_, lines) = Media::THREE.split_at(5);
    let size = lines.len() + BLANK.len() + kind.text.len();
    let [high, low] = (size as u16).to_be_bytes();
    let front = write::Fixed::new(&[1, 0x80, 0, high, low]).and(lines);
    let front = front.and(&BLANK).join(&kind.text);
    front.and(b"\0\xc0\0\0\0\0\0\0\0")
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
