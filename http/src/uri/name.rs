use core::net;

use crate::{
    field::{metadata::map::record, text},
    uri::parser::Parser,
};

pub(super) fn is_same(left: record::Span<'_>, right: record::Span<'_>) -> bool {
    match (left.get(0) == Some(b'['), right.get(0) == Some(b'[')) {
        (false, false) => Name(left.iter()).eq(Name(right.iter())),
        (true, true) if matches!(left.get(1), Some(b'V' | b'v')) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(a, b)| a.eq_ignore_ascii_case(b))
        }
        (true, true) => v6(left).is_some_and(|ip| v6(right) == Some(ip)),
        (true, false) | (false, true) => false,
    }
}

fn v6(host: record::Span<'_>) -> Option<net::Ipv6Addr> {
    Parser::new(host.slice(1..host.len().checked_sub(1)?)?).v6()
}

struct Name<I>(I);

impl<'a, I: Iterator<Item = &'a u8>> Iterator for Name<I> {
    type Item = u16;

    fn next(&mut self) -> Option<u16> {
        let byte = *self.0.next()?;
        if byte != b'%' {
            return Some(u16::from(byte.to_ascii_lowercase()));
        }
        let high = text::hex(*self.0.next()?)?;
        let low = text::hex(*self.0.next()?)?;
        let byte = (high << 4) | low;
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            Some(u16::from(byte.to_ascii_lowercase()))
        } else {
            Some(0x100 | u16::from(byte))
        }
    }
}
