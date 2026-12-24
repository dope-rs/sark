use crate::reply;
use o3::data::bytes::write;

/// a page that is one constant text; a short one is a whole answer of HTTP/1.1 when it is compiled
#[derive(Debug)]
pub struct Whole {
    pub(in crate::reply) text: &'static str,
    one: Option<write::Fixed<512>>,
}

impl Whole {
    const MOST: usize = 256;

    pub const fn new(text: &'static str) -> Self {
        Self {
            text,
            one: spell(text),
        }
    }

    #[inline(always)]
    pub const fn one(&self) -> Option<&write::Fixed<512>> {
        self.one.as_ref()
    }
}

const fn spell(text: &str) -> Option<write::Fixed<512>> {
    use crate::reply::{PLAIN, Wire};
    if text.len() > Whole::MOST {
        return None;
    }
    use o3::proof::decimal::Number;
    let kind = PLAIN.kind(Wire::One, None);
    let lines = kind.text.as_bytes().split_at(kind.size).0;
    let head = write::Fixed::BLANK
        .and(lines)
        .and(b"content-length: ")
        .and(Number::literal(text.len()).as_str().as_bytes());
    Some(head.and(b"\r\n\r\n").and(text.as_bytes()))
}

const _: () = assert!(Whole::MOST < reply::Offer::LEAST);
