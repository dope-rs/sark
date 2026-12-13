use core::net;

use crate::http::field::{metadata::map::record, text::Ascii};

pub(super) struct Parser<'a>(record::Span<'a>);

impl<'a> Parser<'a> {
    pub(super) const fn new(value: record::Span<'a>) -> Self {
        Self(value)
    }

    pub(super) fn v4(self) -> Option<net::Ipv4Addr> {
        let mut octets = [0; 4];
        let [prefix @ .., last] = &mut octets;
        let mut output = prefix.iter_mut();
        let mut digits = 0;
        let mut octet = 0_u16;
        for byte in self.0.iter().copied() {
            match byte {
                b'0'..=b'9' => {
                    if digits != 0 && octet == 0 {
                        return None;
                    }
                    digits += 1;
                    if digits > 3 {
                        return None;
                    }
                    octet = octet * 10 + u16::from(byte - b'0');
                    if octet > u16::from(u8::MAX) {
                        return None;
                    }
                }
                b'.' => {
                    if digits == 0 {
                        return None;
                    }
                    *output.next()? = octet as u8;
                    digits = 0;
                    octet = 0;
                }
                0..=b'-' | b'/' | b':'..=u8::MAX => return None,
            }
        }
        if output.len() != 0 || digits == 0 {
            return None;
        }
        *last = octet as u8;
        Some(net::Ipv4Addr::from(octets))
    }

    pub(super) fn v6(self) -> Option<net::Ipv6Addr> {
        let value = self.0;
        let mut bits = 0u128;
        let mut head = None;
        let mut used = 0u32;
        let mut at = 0;
        if value.starts_with(b"::") {
            head = Some(0);
            at = 2;
        } else if value.starts_with(b":") {
            return None;
        }
        while at < value.len() {
            if used == 8 {
                return None;
            }
            let end = value
                .slice(at..value.len())?
                .iter()
                .position(|byte| *byte == b':')
                .map_or(value.len(), |offset| at + offset);
            let part = value.slice(at..end)?;
            if part.iter().any(|byte| *byte == b'.') {
                if end != value.len() || used > 6 {
                    return None;
                }
                bits = (bits << 32) | u128::from(Self(part).v4()?.to_bits());
                used += 2;
                break;
            }
            bits = (bits << 16) | u128::from(Self::word(part)?);
            used += 1;
            if end == value.len() {
                break;
            }
            if value.get(end + 1) == Some(b':') {
                if head.is_some() || used == 8 {
                    return None;
                }
                head = Some(bits << (16 * (8 - used)));
                bits = 0;
                at = end + 2;
            } else {
                at = end + 1;
                if at == value.len() {
                    return None;
                }
            }
        }
        match head {
            Some(prefix) if used < 8 => Some(net::Ipv6Addr::from_bits(prefix | bits)),
            None if used == 8 => Some(net::Ipv6Addr::from_bits(bits)),
            _ => None,
        }
    }

    fn word(value: record::Span<'_>) -> Option<u16> {
        if value.is_empty() || value.len() > 4 {
            return None;
        }
        value.iter().try_fold(0, |word, byte| {
            Some((word << 4) | u16::from(Ascii::hex(*byte)?))
        })
    }
}
