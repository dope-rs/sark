use crate::request;
use o3::data::bytes::{scan, text};
use std::{borrow, fmt};

pub(super) mod code;

const PATH: u128 = request::Code::PATH;
const FORM: u128 = request::Code::FORM;

#[derive(Clone, Copy, Debug)]
pub enum Text<'a> {
    Plain(&'a str),
    Coded(&'a [u8], request::Code),
}

impl<'a> Text<'a> {
    pub const fn new(bytes: &'a [u8], code: request::Code) -> Self {
        Self::Coded(bytes, code)
    }

    pub const fn raw(self) -> &'a [u8] {
        match self {
            Self::Plain(text) => text.as_bytes(),
            Self::Coded(bytes, _) => bytes,
        }
    }

    /// is it this name, as its place spells names
    #[inline(always)]
    pub fn is_named(self, name: &str) -> bool {
        match self {
            Self::Plain(text) => text == name,
            Self::Coded(bytes, request::Code::Line) => bytes.eq_ignore_ascii_case(name.as_bytes()),
            Self::Coded(..) => self.decode().as_deref() == Ok(name.as_bytes()),
        }
    }

    #[inline(always)]
    pub fn parse<T: request::Param<'a, M>, M>(self) -> Result<T, request::Invalid> {
        T::parse(self)
    }

    pub fn decode(self) -> Result<borrow::Cow<'a, [u8]>, request::Invalid> {
        match self {
            Self::Coded(bytes, request::Code::Path) => decode::<PATH>(bytes),
            Self::Coded(bytes, request::Code::Form) => decode::<FORM>(bytes),
            _ => Ok(borrow::Cow::Borrowed(self.raw())),
        }
    }

    #[inline(always)]
    pub(super) fn word(self) -> Option<&'a str> {
        use o3::data::bytes::text::Str;
        match self {
            Self::Plain(word) => Some(word),
            Self::Coded(bytes, request::Code::Line) => Some(Str::new(bytes).ok()?.text()),
            Self::Coded(..) => None,
        }
    }

    pub(super) fn string(self) -> Result<borrow::Cow<'a, str>, request::Invalid> {
        match self {
            Self::Plain(word) => Ok(borrow::Cow::Borrowed(word)),
            Self::Coded(bytes, request::Code::Line) => borrowed(bytes),
            Self::Coded(bytes, request::Code::Path) => string::<PATH>(bytes),
            Self::Coded(bytes, request::Code::Form) => string::<FORM>(bytes),
        }
    }
}

fn borrowed(bytes: &[u8]) -> Result<borrow::Cow<'_, str>, request::Invalid> {
    use std::str::from_utf8;
    match from_utf8(bytes) {
        Ok(word) => Ok(borrow::Cow::Borrowed(word)),
        Err(_bad) => Err(request::Invalid::Utf8),
    }
}

fn string<const SET: u128>(bytes: &[u8]) -> Result<borrow::Cow<'_, str>, request::Invalid> {
    let (head, _) = scan::Ascii::<SET>::cut(bytes);
    word::<SET>(head.as_str(), bytes)
}

#[inline(never)]
pub(super) fn word<'a, const SET: u128>(
    head: &'a str,
    bytes: &'a [u8],
) -> Result<borrow::Cow<'a, str>, request::Invalid> {
    if head.len() == bytes.len() {
        return Ok(borrow::Cow::Borrowed(head));
    }
    let mut rest = &bytes[head.len()..];
    if matches!(rest, [128..=255, ..]) {
        let (_, tail) = scan::Class::<SET, false>::cut(rest);
        if tail.is_empty() {
            return borrowed(bytes);
        }
        let mut out = Vec::with_capacity(bytes.len());
        out.extend_from_slice(&bytes[..bytes.len() - tail.len()]);
        return mixed::<SET>(out, tail);
    }
    let mut out = String::with_capacity(bytes.len());
    out.push_str(head);
    while let [mark, tail @ ..] = rest {
        if !mark.is_ascii() {
            return mixed::<SET>(out.into_bytes(), rest);
        }
        rest = tail;
        let byte = byte(*mark, &mut rest)?;
        if !byte.is_ascii() {
            let mut out = out.into_bytes();
            out.push(byte);
            return mixed::<SET>(out, rest);
        }
        out.push(char::from(byte));
        let (run, tail) = scan::Ascii::<SET>::cut(rest);
        out.push_str(run.as_str());
        rest = tail;
    }
    Ok(borrow::Cow::Owned(out))
}

fn byte(mark: u8, tail: &mut &[u8]) -> Result<u8, request::Invalid> {
    if mark == b'%' {
        return text::Percent::take(tail).map_err(|_bad| request::Invalid::Escape);
    }
    Ok(b' ')
}

fn mixed<const SET: u128>(
    out: Vec<u8>,
    rest: &[u8],
) -> Result<borrow::Cow<'_, str>, request::Invalid> {
    utf8(finish::<SET>(out, rest)?)
}

fn utf8<'a>(bytes: Vec<u8>) -> Result<borrow::Cow<'a, str>, request::Invalid> {
    String::from_utf8(bytes)
        .map(borrow::Cow::Owned)
        .map_err(|_bad| request::Invalid::Utf8)
}

fn decode<const SET: u128>(bytes: &[u8]) -> Result<borrow::Cow<'_, [u8]>, request::Invalid> {
    let (head, rest) = scan::Class::<SET, false>::cut(bytes);
    if rest.is_empty() {
        return Ok(borrow::Cow::Borrowed(bytes));
    }
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(head);
    Ok(borrow::Cow::Owned(finish::<SET>(out, rest)?))
}

fn finish<const SET: u128>(mut out: Vec<u8>, rest: &[u8]) -> Result<Vec<u8>, request::Invalid> {
    text::Percent::decode::<SET>(rest, &mut out).map_err(|_at| request::Invalid::Escape)?;
    Ok(out)
}

impl fmt::Display for Text<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = self.decode();
        for chunk in text.as_deref().unwrap_or(self.raw()).utf8_chunks() {
            f.write_str(chunk.valid())?;
            if !chunk.invalid().is_empty() {
                f.write_str("\u{fffd}")?;
            }
        }
        Ok(())
    }
}
