use crate::{json::read::look, request};
use o3::data::bytes::scan;
use std::borrow;

pub(super) type Ahead<'a> = scan::Ahead<'a, { scan::CLEAN }>;

pub(super) fn string<'a>(
    ahead: &mut Ahead<'a>,
    from: usize,
    mut run: &'a str,
) -> look::Read<(borrow::Cow<'a, str>, usize)> {
    use crate::json::read::look::byte;
    let text = ahead.as_bytes();
    if !byte(text, from + run.len()).is_ascii() {
        widen(ahead)?;
        run = ahead.cut(from).unwrap_or_default();
    }
    let end = from + run.len();
    if byte(text, end) == b'"' {
        return Ok((borrow::Cow::Borrowed(run), end + 1));
    }
    let mut whole = String::from(run);
    let at = unescape(ahead, end, &mut whole)?;
    Ok((borrow::Cow::Owned(whole), at))
}

fn unescape(ahead: &mut Ahead<'_>, mut at: usize, to: &mut String) -> look::Read {
    let text = ahead.as_bytes();
    loop {
        match text.get(at..).unwrap_or_default() {
            [b'"', ..] => return Ok(at + 1),
            [] | [b'\\'] => return Err((text.len(), request::Invalid::End)),
            [b'\\', tail @ ..] => {
                use o3::data::bytes::json::Escape;
                let (letter, size) = Escape::read(tail).ok_or((at, request::Invalid::Escape))?;
                to.push(letter);
                at += 1 + size;
            }
            [byte, ..] if !byte.is_ascii() => widen(ahead)?,
            _ => return Err((at, request::Invalid::Byte)),
        }
        let run = ahead.cut(at).unwrap_or_default();
        to.push_str(run);
        at += run.len();
    }
}

fn widen(ahead: &mut Ahead<'_>) -> look::Read<()> {
    let whole = ahead.widen();
    whole.map_err(|bad| (bad.valid_up_to(), request::Invalid::Utf8))
}
