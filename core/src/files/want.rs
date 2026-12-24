use crate::{files, head};
use std::ops;

/// what a request wants of a file that it names conditions or a range for
pub(super) enum Want {
    Whole,
    Part(ops::Range<u64>),
    Fresh,
    Failed,
    Beyond,
}

#[derive(Default)]
struct Asked<'a> {
    same: Option<bool>,
    until: Option<&'a [u8]>,
    other: Option<bool>,
    since: Option<&'a [u8]>,
    range: Option<&'a [u8]>,
    guard: Option<&'a [u8]>,
}

impl Want {
    pub(super) fn of(terms: head::Terms<'_>, tag: &files::Tag, changed: u64, size: u64) -> Self {
        use crate::Verb;
        let mut asked = Asked::default();
        for (name, value) in terms.lines {
            use crate::head::Known;
            let value = value.raw();
            match Known::find(name.raw()) {
                Some(Known::Match) => {
                    *asked.same.get_or_insert(false) |= is_listed(value, tag, false);
                }
                Some(Known::Unlike) => {
                    *asked.other.get_or_insert(false) |= is_listed(value, tag, true);
                }
                Some(Known::Until) => asked.until = Some(value),
                Some(Known::Since) => asked.since = Some(value),
                Some(Known::Guard) => asked.guard = Some(value),
                Some(Known::Range) => asked.range = Some(value),
                _ => {}
            }
        }
        let date = |text: Option<&[u8]>| {
            use crate::Date;
            Date::parse(text?, changed)
        };
        let is_newer = |text| date(text).is_some_and(|date| changed > date);
        if asked.same == Some(false) || asked.same.is_none() && is_newer(asked.until) {
            return Self::Failed;
        }
        let is_same = match asked.other {
            Some(is_same) => is_same,
            None => date(asked.since).is_some_and(|date| changed <= date),
        };
        if is_same {
            return Self::Fresh;
        }
        let is_kept = asked.guard.is_none_or(|text| match text {
            [b'"', ..] => tag.is_same(text),
            _ => date(Some(text)) == Some(changed),
        });
        match asked.range {
            Some(range) if is_kept && terms.verb == Verb::Get => Self::range(range, size),
            _ => Self::Whole,
        }
    }

    fn range(text: &[u8], size: u64) -> Self {
        let Some((unit, value)) = text.split_first_chunk::<6>() else {
            return Self::Whole;
        };
        let mut ends = value.trim_ascii().split(|byte| *byte == b'-');
        let (Some(first), Some(last), None) = (ends.next(), ends.next(), ends.next()) else {
            return Self::Whole;
        };
        if !unit.eq_ignore_ascii_case(b"bytes=") {
            return Self::Whole;
        }
        let (start, end) = match (number(first), number(last)) {
            (Some(start), Some(last)) if start <= last => (start, last.saturating_add(1)),
            (Some(start), None) if last.is_empty() => (start, size),
            (None, Some(count)) if first.is_empty() => (
                if count == 0 {
                    size
                } else {
                    size.saturating_sub(count)
                },
                size,
            ),
            _ => return Self::Whole,
        };
        if start >= size {
            return Self::Beyond;
        }
        Self::Part(start..end.min(size))
    }
}

fn number(text: &[u8]) -> Option<u64> {
    use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
    match Parsing::<u64, Signless, Liberal, Entire>::parse(text) {
        Err(_) if text.is_empty() || !text.iter().all(u8::is_ascii_digit) => None,
        number => Some(number.unwrap_or(u64::MAX)),
    }
}

fn is_listed(text: &[u8], tag: &files::Tag, is_weak: bool) -> bool {
    let mut rest = text.trim_ascii();
    if rest == b"*" {
        return true;
    }
    loop {
        let (weak, quoted) = match rest.strip_prefix(b"W/") {
            Some(quoted) => (true, quoted),
            None => (false, rest),
        };
        let Some(end) = quoted
            .strip_prefix(b"\"")
            .and_then(|text| text.iter().position(|byte| *byte == b'"'))
        else {
            return false;
        };
        let (name, tail) = quoted.split_at(end + 2);
        if tag.is_same(name) && (is_weak || !weak) {
            return true;
        }
        let Some(next) = tail.trim_ascii_start().strip_prefix(b",") else {
            return false;
        };
        rest = next.trim_ascii_start();
    }
}
