use crate::head;
use o3::data::bytes::scan;
use std::borrow;

const SILENT: u16 = u16::MAX;
const OTHER: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Accept(pub(crate) u64);

impl Default for Accept {
    fn default() -> Self {
        Self::ANY
    }
}

impl Accept {
    pub const ANY: Self = Self(u64::MAX);
    pub(crate) const GZIP: Self = Self::ANY.set(head::Coding::Gzip as u32, 1000);
    pub(crate) const BOTH: Self = Self::GZIP.set(head::Coding::Brotli as u32, 1000);

    const fn set(self, slot: u32, weight: u16) -> Self {
        let at = slot * u16::BITS;
        Self(self.0 & !((SILENT as u64) << at) | (weight as u64) << at)
    }

    const fn told(self, slot: u32) -> u16 {
        (self.0 >> (slot * u16::BITS)) as u16
    }

    /// what one more line of `accept-encoding` says
    #[inline(never)]
    pub fn with(mut self, line: &[u8]) -> Self {
        let mut rest = line;
        loop {
            while let [b' ' | b'\t' | b',', tail @ ..] = rest {
                rest = tail;
            }
            if rest.is_empty() {
                return self;
            }
            rest = match named(rest) {
                Some((slot, tail @ ([] | [b',', ..]))) => {
                    self = self.set(slot, 1000);
                    tail
                }
                Some((slot, tail @ [b' ' | b'\t' | b';', ..])) => {
                    let (told, tail) = weight(tail);
                    if let Some(weight) = told {
                        self = self.set(slot, weight);
                    }
                    tail
                }
                _ => next(rest),
            };
        }
    }

    pub const fn weight(self, coding: head::Coding) -> u16 {
        let other = self.told(OTHER);
        match self.told(coding as u32) {
            SILENT if other != SILENT => other,
            SILENT => matches!(coding, head::Coding::Plain) as u16,
            known => known,
        }
    }

    pub(crate) const fn is_any(self) -> bool {
        self.0 == Self::ANY.0
    }

    #[inline(always)]
    pub(crate) fn is_none(self) -> bool {
        !self.is_any() && self.is_strict() && self.pick(&head::Coding::ALL).is_none()
    }

    pub(crate) const fn is_strict(self) -> bool {
        self.weight(head::Coding::Plain) == 0
    }

    /// the offer that is liked best, the first of several
    pub fn pick<T: borrow::Borrow<head::Coding>>(self, offers: &[T]) -> Option<&T> {
        let mut best = None;
        let mut most = 0;
        for offer in offers {
            let weight = self.weight(*offer.borrow());
            if weight > most {
                most = weight;
                best = Some(offer);
            }
        }
        best
    }
}

/// whose name stands in front, in letters of any case, and what follows it
fn named(text: &[u8]) -> Option<(u32, &[u8])> {
    use o3::proof::range::Slice;
    const NAMES: [(&[u8], u32); 5] = [
        (b"gzip", head::Coding::Gzip as u32),
        (b"br", head::Coding::Brotli as u32),
        (b"identity", head::Coding::Plain as u32),
        (b"x-gzip", head::Coding::Gzip as u32),
        (b"*", OTHER),
    ];
    let front = Slice::<16>::prefix(text).word(0) as u64 | u64::from_le_bytes([b' '; 8]);
    for &(name, slot) in &NAMES {
        let mut word = [0; 8];
        word[..name.len()].copy_from_slice(name);
        if (front ^ u64::from_le_bytes(word)) << (64 - 8 * name.len()) == 0 {
            return Some((slot, text.get(name.len()..)?));
        }
    }
    None
}

/// the weight behind a name, none if something else stands there, and the list from its next comma on
#[inline(never)]
fn weight(tail: &[u8]) -> (Option<u16>, &[u8]) {
    let mut told = None;
    let mut rest = tail.trim_ascii_start();
    while let [b';', part @ ..] = rest {
        rest = part.trim_ascii_start();
        if told.is_none()
            && let [b'q' | b'Q', b'=', digits @ ..] = rest
        {
            let weight;
            (weight, rest) = number(digits);
            rest = rest.trim_ascii_start();
            if matches!(rest, [] | [b';' | b',', ..]) {
                told = Some(weight);
                continue;
            }
            told = Some(0);
        }
        rest = scan::Class::<{ !(1 << b';' | 1 << b',') }, false>::cut(rest).1;
    }
    match rest {
        [] | [b',', ..] => (told.or(Some(1000)), rest),
        _ => (None, next(rest)),
    }
}

/// the list from its next comma on
fn next(text: &[u8]) -> &[u8] {
    scan::Class::<{ !(1 << b',') }, false>::cut(text).1
}

/// a weight of at most 1 in up to three places, in thousandths, and what stands behind it
fn number(text: &[u8]) -> (u16, &[u8]) {
    let (mut weight, mut rest) = match text {
        [b'0', rest @ ..] => (0, rest),
        [b'1', rest @ ..] => (1000, rest),
        _ => return (0, text),
    };
    if let [b'.', digits @ ..] = rest {
        rest = digits;
        for place in [100, 10, 1] {
            let [digit @ b'0'..=b'9', tail @ ..] = rest else {
                break;
            };
            weight += u16::from(digit - b'0') * place;
            rest = tail;
        }
    }
    (if weight > 1000 { 0 } else { weight }, rest)
}
