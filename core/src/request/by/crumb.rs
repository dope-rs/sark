use crate::request;

pub(super) fn piece<'a, const BLANK: bool, const WORD: bool>(
    text: &'a [u8],
    name: &[u8],
) -> Option<request::Text<'a>> {
    use crate::request::Code;
    let value = value::<BLANK>(text, name)?;
    let mut rest = value;
    if WORD {
        use o3::data::bytes::scan::Ascii;
        const ITEM: u128 = (u128::MAX << 33) & !(1 << b';');
        let word;
        (word, rest) = Ascii::<ITEM>::cut(value);
        if matches!(rest, [] | [b';', ..]) {
            return Some(request::Text::Plain(word.as_str()));
        }
    }
    Some(request::Text::new(other(value, rest), Code::Line))
}

/// all behind `name=`, if the text begins with it, in the usual case behind one blank
#[inline(always)]
fn value<'a, const BLANK: bool>(text: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    let lead = usize::from(BLANK);
    let size = lead + name.len() + 1;
    let Some(head) = text.first_chunk() else {
        return spaced(text, name);
    };
    let word = u64::from_le_bytes(*head);
    let mut label = [b' '; 8];
    let (is_same, is_other) = if size <= label.len() {
        label[lead..lead + name.len()].copy_from_slice(name);
        label[lead + name.len()] = b'=';
        let diff = word ^ u64::from_le_bytes(label);
        let gone = u64::BITS - 8 * size as u32;
        (diff << gone == 0, diff << gone << 8 != 0)
    } else {
        let is_same = text[lead..].starts_with(name);
        let end = text.get(lead + name.len());
        (
            is_same && end == Some(&b'=') && (!BLANK || text[0] == b' '),
            !is_same,
        )
    };
    if is_same {
        return text.get(size..);
    }
    let is_usual = (!BLANK || word as u8 == b' ') && (word >> (8 * lead)) as u8 > b' ';
    if is_usual && is_other {
        return None;
    }
    spaced(text, name)
}

/// blanks where nobody writes them
#[cold]
#[inline(never)]
fn spaced<'a>(text: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    let rest = text.trim_ascii_start().strip_prefix(name)?;
    rest.trim_ascii_start().strip_prefix(b"=")
}

fn other<'a>(value: &'a [u8], rest: &[u8]) -> &'a [u8] {
    use o3::data::bytes::scan::Class;
    let (_, tail) = Class::<{ !(1 << b';') }, false>::cut(rest);
    value[..value.len() - tail.len()].trim_ascii()
}
