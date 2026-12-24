use crate::{json::read::string, request};
use o3::{data::bytes::json, proof::width};

pub(super) type Read<T = usize> = Result<T, (usize, request::Invalid)>;

#[inline]
pub(in crate::json) fn byte(text: &[u8], at: usize) -> u8 {
    text.get(at).copied().unwrap_or_default()
}

#[inline]
pub(super) fn short<T: width::Bitwidth>(letters: [u8; 8]) -> Option<(T, usize)> {
    use o3::proof::decimal::{Minimal, Minus, Parsing, Prelude};
    Parsing::<T, Minus, Minimal, Prelude>::word(letters)
}

#[inline]
pub(super) fn flag(text: &[u8], at: usize) -> Option<(bool, usize)> {
    if is_here(text, at, "true") {
        return Some((true, at + 4));
    }
    is_here(text, at, "false").then(|| (false, at + 5))
}

/// `true` or `false`, without a branch between them
#[inline(always)]
pub(super) fn either(text: &[u8], at: usize) -> Option<(bool, usize)> {
    use crate::json::read::scalar::{FALSE, TRUE};
    let word = u64::from_le_bytes(letters(text, at));
    let is_true = word as u32 == TRUE;
    let is_false = word << 24 == FALSE << 24;
    (is_true | is_false).then_some((is_true, at + 5 - usize::from(is_true)))
}

#[inline]
pub(super) fn letters(text: &[u8], at: usize) -> [u8; 8] {
    if let Some(word) = text.get(at..).and_then(<[u8]>::first_chunk) {
        return *word;
    }
    let from = at.min(text.len().wrapping_sub(8));
    let gone = 4 * (at - from) as u32;
    match text.get(from..).and_then(<[u8]>::first_chunk) {
        Some(word) => (u64::from_le_bytes(*word) >> gone >> gone).to_le_bytes(),
        None => [0; 8],
    }
}

#[inline]
pub(in crate::json) fn is_here(text: &[u8], at: usize, word: &str) -> bool {
    let rest = text.get(at..);
    rest.is_some_and(|rest| rest.starts_with(word.as_bytes()))
}

#[inline]
pub(super) fn solid(text: &[u8], at: usize) -> usize {
    if byte(text, at) > b' ' {
        at
    } else if byte(text, at + 1) > b' ' && byte(text, at) == b' ' {
        at + 1
    } else {
        blanks(text, at)
    }
}

#[inline(never)]
pub(in crate::json) fn key(text: &[u8], at: usize, key: &str) -> usize {
    let [sign, name @ .., b':'] = key.as_bytes() else {
        return 0;
    };
    let at = solid(text, at);
    if byte(text, at) != *sign {
        return 0;
    }
    let at = solid(text, at + 1);
    let rest = text.get(at..).unwrap_or_default();
    if !rest.starts_with(name) {
        return 0;
    }
    let at = solid(text, at + name.len());
    if byte(text, at) == b':' { at + 1 } else { 0 }
}

pub(super) fn told(fault: json::Fault) -> (usize, request::Invalid) {
    use o3::data::bytes::json::Cause;
    let cause = match fault.cause {
        Cause::Byte => request::Invalid::Byte,
        Cause::Number => request::Invalid::Number,
        Cause::Escape => request::Invalid::Escape,
        Cause::Utf8 => request::Invalid::Utf8,
        Cause::Depth => request::Invalid::Depth,
        Cause::End => request::Invalid::End,
    };
    (fault.at, cause)
}

#[inline]
pub(super) fn pass(ahead: &mut string::Ahead<'_>, at: usize, room: usize) -> Read {
    use o3::{data::bytes::json::End, proof::range::Fitted};
    let room = Fitted::try_from(room).unwrap_or(Fitted::FULL);
    End::value(ahead, at, room).map(End::get).map_err(told)
}

#[inline(never)]
pub(super) fn find(text: &[u8], byte: u8, at: usize) -> Read {
    let at = blanks(text, at);
    if text.get(at) == Some(&byte) {
        Ok(at + 1)
    } else {
        Err(end(text, at, request::Invalid::Byte))
    }
}

#[inline(always)]
pub(super) fn blanks(text: &[u8], at: usize) -> usize {
    text.len() - trim(text.get(at..).unwrap_or_default()).len()
}

pub(in crate::json) const fn is_blank(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

pub(in crate::json) const WHITE: u128 = {
    let mut set = 0;
    let mut byte = 0;
    while byte < 128 {
        set |= (is_blank(byte) as u128) << byte;
        byte += 1;
    }
    set
};

#[inline(never)]
pub(super) const fn trim(mut rest: &[u8]) -> &[u8] {
    while let [byte, tail @ ..] = rest
        && is_blank(*byte)
    {
        rest = tail;
    }
    rest
}

pub(super) const fn ends(byte: u8) -> bool {
    is_blank(byte) || matches!(byte, b',' | b']' | b'}')
}

#[cold]
pub(super) fn odd(text: &[u8], at: usize) -> (usize, request::Invalid) {
    told(json::Fault::odd(text, at))
}

#[cold]
pub(super) fn end(text: &[u8], at: usize, cause: request::Invalid) -> (usize, request::Invalid) {
    if at < text.len() {
        (at, cause)
    } else {
        (at, request::Invalid::End)
    }
}
