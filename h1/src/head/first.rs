use sark::{head, request};

/// the method, the target and the host that the target itself names
pub(super) type Asked<'a> = (sark::Verb, request::Target<'a>, Option<head::Host<'a>>);

/// the first line of a head without its end, however it is spelled, and what its version says
pub(super) fn read(line: &[u8]) -> Result<(Asked<'_>, crate::Said), sark::Refusal> {
    let (line, old) = match line.strip_suffix(b" HTTP/1.1") {
        Some(line) => (line, crate::Said::NONE),
        None => older(line)?,
    };
    let (verb, target) = verb(line)?;
    let (target, host) = match request::Target::parse(target) {
        Some(target) if verb != sark::Verb::Connect => (target, None),
        _ => special(target, verb).ok_or(sark::Refusal::Bad)?,
    };
    Ok(((verb, target, host), old))
}

fn older(line: &[u8]) -> Result<(&[u8], crate::Said), sark::Refusal> {
    match line.split_last_chunk::<9>() {
        Some((line, [b' ', old @ ..])) => Ok((line, crate::Said::version(old)?)),
        _ => Err(sark::Refusal::Bad),
    }
}

fn verb(line: &[u8]) -> Result<(sark::Verb, &[u8]), sark::Refusal> {
    use o3::data::bytes::scan::Class;
    use sark::head::Name;
    let (method, tail) = Class::<{ Name::TOKEN }, true>::cut(line);
    let [b' ', target @ ..] = tail else {
        return Err(sark::Refusal::Bad);
    };
    if method.is_empty() {
        return Err(sark::Refusal::Bad);
    }
    match sark::Verb::parse(method) {
        Some(verb) => Ok((verb, target)),
        None => Err(sark::Refusal::Unknown),
    }
}

/// a target that is no path: a host alone, `*`, or a host in front of its path
fn special(text: &[u8], verb: sark::Verb) -> Option<(request::Target<'_>, Option<head::Host<'_>>)> {
    use o3::data::bytes::scan::Hit;
    let query = &text[..0];
    if verb == sark::Verb::Connect {
        let host = head::Host::parse(text)?;
        return (text.last()?.is_ascii_digit() && text.contains(&b':'))
            .then_some((request::Target { path: query, query }, Some(host)));
    }
    if text == b"*" && verb == sark::Verb::Options {
        return Some((request::Target { path: text, query }, None));
    }
    let (scheme, _, rest) = Hit::find(text, b":").ok()?.parts();
    if !scheme.eq_ignore_ascii_case(b"http") && !scheme.eq_ignore_ascii_case(b"https") {
        return None;
    }
    let slash = rest.get(..1)?;
    let rest = rest.strip_prefix(b"//")?;
    let (name, tail) = match Hit::find(rest, b"/?") {
        Ok(end) => end.sides(),
        Err(_) => rest.split_at(rest.len()),
    };
    let host = head::Host::parse(name)?;
    let target = match tail {
        [b'/', ..] => request::Target::parse(tail)?,
        [b'?', query @ ..] if request::Target::is_query(query) => {
            request::Target { path: slash, query }
        }
        [] => request::Target { path: slash, query },
        _ => return None,
    };
    Some((target, Some(host)))
}
