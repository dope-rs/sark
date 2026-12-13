use crate::http::field::scan::{Lane, Match, NAME, NONE, VALUE, after};

pub(super) fn split<const AFTER: bool>(found: Match<'_>) -> (&[u8], &[u8]) {
    let at = found.end().get() - usize::from(!AFTER);
    project::<NONE, NONE>(found.bytes, at, 0)
}

pub(super) fn cut<const CLASS: u8, const NEXT: u8>(bytes: &[u8], minimum: usize) -> (&[u8], &[u8]) {
    project::<CLASS, NEXT>(bytes, 0, minimum)
}

fn project<const CLASS: u8, const NEXT: u8>(
    bytes: &[u8],
    mut at: usize,
    minimum: usize,
) -> (&[u8], &[u8]) {
    let mut rest = bytes;
    unsafe {
        let split = |at| bytes.split_at_unchecked(at);
        let end = 'scan: {
            if CLASS == NONE {
                break 'scan at;
            }
            if !matches!(CLASS, NAME | VALUE)
                && let Some((lane, more)) = rest.split_first_chunk::<16>()
            {
                if let Some(n) = Lane::first::<CLASS, 16>(lane) {
                    if NEXT == NONE {
                        break 'scan n;
                    }
                    let name = split(n).1;
                    if lane[n] != b':' || n < minimum {
                        return (name, name);
                    }
                    let end = match Lane::next::<NEXT>(lane, n) {
                        Some(i) => split(i).1,
                        None => after::<NEXT>(more),
                    };
                    return (name, end);
                }
                at = 16;
                rest = more;
            }
            if NEXT != NONE {
                let name = after::<CLASS>(rest);
                return match name {
                    [b':', value @ ..] if bytes.len() - name.len() >= minimum => {
                        (name, after::<NEXT>(value))
                    }
                    _ => (name, name),
                };
            }
            let (mut lanes, partial) = rest.as_chunks::<16>();
            if !matches!(CLASS, NAME | VALUE) {
                let (groups, tail) = lanes.as_chunks::<4>();
                for group in groups {
                    if let Some(n) = Lane::group::<CLASS>(group) {
                        break 'scan at + n;
                    }
                    at += 64;
                }
                lanes = tail;
            }
            for lane in lanes {
                if let Some(n) = Lane::first::<CLASS, 16>(lane) {
                    break 'scan at + n;
                }
                at += 16;
            }
            rest = partial;
            if !matches!(CLASS, NAME | VALUE)
                && let Some((lane, more)) = rest.split_first_chunk::<8>()
            {
                if let Some(n) = Lane::first::<CLASS, 8>(lane) {
                    break 'scan at + n;
                }
                at += 8;
                rest = more;
            }
            match rest.iter().position(super::is_stop::<CLASS>) {
                Some(n) => at + n,
                None => bytes.len(),
            }
        };
        split(end)
    }
}
