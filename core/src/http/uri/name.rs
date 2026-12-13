use core::net;

use crate::http::{
    field::{metadata::map::record, text::Ascii},
    uri::parser::Parser,
};

pub(super) enum Kind<A> {
    Registered,
    Future,
    V6(A),
}

pub(super) trait Address {
    fn address(&self, host: record::Span<'_>) -> Option<net::Ipv6Addr>;
}

impl Address for net::Ipv6Addr {
    fn address(&self, _: record::Span<'_>) -> Option<Self> {
        Some(*self)
    }
}

impl Address for () {
    fn address(&self, host: record::Span<'_>) -> Option<net::Ipv6Addr> {
        Parser::new(host.slice(1..host.len().checked_sub(1)?)?).v6()
    }
}

impl<A: Address> Kind<A> {
    pub(super) fn matches(
        &self,
        left: record::Span<'_>,
        other: &Kind<impl Address>,
        right: record::Span<'_>,
    ) -> bool {
        match (self, other) {
            (Self::Registered, Kind::Registered) => Name(left.iter()).eq(Name(right.iter())),
            (Self::Future, Kind::Future) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|(a, b)| a.eq_ignore_ascii_case(b))
            }
            (Self::V6(a), Kind::V6(b)) => a
                .address(left)
                .is_some_and(|ip| b.address(right) == Some(ip)),
            _ => false,
        }
    }
}

struct Name<I>(I);

impl<'a, I: Iterator<Item = &'a u8>> Iterator for Name<I> {
    type Item = u16;

    fn next(&mut self) -> Option<u16> {
        let byte = *self.0.next()?;
        if byte != b'%' {
            return Some(u16::from(byte.to_ascii_lowercase()));
        }
        let high = Ascii::hex(*self.0.next()?)?;
        let low = Ascii::hex(*self.0.next()?)?;
        let byte = (high << 4) | low;
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            Some(u16::from(byte.to_ascii_lowercase()))
        } else {
            Some(0x100 | u16::from(byte))
        }
    }
}
