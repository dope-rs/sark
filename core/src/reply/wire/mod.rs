use crate::{
    head,
    pack::{hpack, qpack},
};
use o3::data::bytes::write;

pub(super) mod few;
pub(super) mod field;
pub(super) mod kind;
pub(super) mod lead;
pub(super) mod line;
pub(super) mod lines;
pub(super) mod media;
pub(super) mod place;
pub(super) mod places;
pub(super) mod plan;
pub(super) mod seal;
pub(super) mod size;

/// the version of HTTP that an answer goes out in
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wire {
    One,
    Two,
    Three,
}

impl Wire {
    /// its peer keeps lines in a table, so what is said of a file is told line by line
    pub(crate) const fn has_rows(self) -> bool {
        matches!(self, Self::Two)
    }

    /// a head on this wire is the same without the body that it tells of
    pub(super) const fn can_cut(self) -> bool {
        matches!(self, Self::One)
    }

    pub const fn name<const N: usize>(self, name: &str) -> write::Fixed<N> {
        let text = name.as_bytes();
        // a token of its peer, whoever writes it
        let is_token = text.eq_ignore_ascii_case(b"set-cookie");
        match self {
            Self::One => write::Fixed::BLANK.and(text).and(b": "),
            Self::Two => match seek(&hpack::ROWS, text, None) {
                Some(at) if is_token => number(4, self.never(0), at + 1),
                Some(at) => number(4, 0, at + 1),
                None => write::Fixed::new(&[0, short(text)]).and(text),
            },
            Self::Three => match seek(&qpack::ROWS, text, None) {
                Some(at) if is_token => number(4, self.never(0x50), at),
                Some(at) => number(4, 0x50, at),
                None => number(3, 0x20, short(text)).and(text),
            },
        }
    }

    /// the first byte of a field that no table may keep, nor one behind the next hop
    pub const fn never(self, first: u8) -> u8 {
        match self {
            Self::One => first,
            Self::Three if first & 0x40 != 0 => first | 0x20,
            Self::Two | Self::Three => first | 0x10,
        }
    }

    pub const fn line<const N: usize>(self, name: &str, value: &[u8]) -> write::Fixed<N> {
        assert!(is_clean(value), "a constant header holds printable letters");
        let text = name.as_bytes();
        match self {
            Self::One => self.name(name).and(value).and(b"\r\n"),
            Self::Two => match seek(&hpack::ROWS, text, Some(value)) {
                Some(at) => number(7, 0x80, at + 1),
                None => self.name(name).and(&[short(value)]).and(value),
            },
            Self::Three => match seek(&qpack::ROWS, text, Some(value)) {
                Some(at) => number(6, 0xc0, at),
                None => self.name(name).and(&[short(value)]).and(value),
            },
        }
    }

    /// a line of HTTP/2 that the table of a peer takes in
    const fn keep<const N: usize>(name: &str, value: &[u8]) -> write::Fixed<N> {
        let text = name.as_bytes();
        match seek(&hpack::ROWS, text, None) {
            Some(at) => number(6, 0x40, at + 1),
            None => write::Fixed::new(&[0x40, short(text)]).and(text),
        }
        .and(&[short(value)])
        .and(value)
    }

    /// what is said of a media type and a coding
    const fn lines(self, media: &str, coding: Option<head::Coding>) -> write::Fixed<192> {
        let mut text = write::Fixed::BLANK;
        if !media.is_empty() {
            text = text.join(&self.line::<160>("content-type", media.as_bytes()));
        }
        if let Some(coding) = coding {
            if !matches!(coding, head::Coding::Plain) {
                let name = coding.name().as_bytes();
                text = text.join(&self.line::<32>("content-encoding", name));
            }
            text = text.join(&self.line::<32>("vary", b"accept-encoding"));
        }
        text
    }
}

/// a place or a length, as both packs spell it
const fn number<const N: usize>(bits: u32, first: u8, number: u8) -> write::Fixed<N> {
    use crate::pack::Integer;
    let (text, size) = Integer::spell(bits, first, number as u64);
    write::Fixed::BLANK.and(text.split_at(size).0)
}

const fn is_clean(mut text: &[u8]) -> bool {
    while let [first, rest @ ..] = text {
        if !matches!(*first, b' '..=b'~') {
            return false;
        }
        text = rest;
    }
    true
}

const fn short(text: &[u8]) -> u8 {
    assert!(
        text.len() < 127,
        "a constant header is shorter than 127 bytes"
    );
    text.len() as u8
}

const fn seek(rows: &[(&[u8], &[u8])], name: &[u8], value: Option<&[u8]>) -> Option<u8> {
    let mut at = 0;
    while at < rows.len() {
        use o3::data::bytes::scan::Equal;
        let row = rows[at];
        if row.0.eq_ignore_ascii_case(name)
            && match value {
                Some(value) => !value.is_empty() && Equal::matches(row.1, value),
                None => true,
            }
        {
            return Some(at as u8);
        }
        at += 1;
    }
    None
}
