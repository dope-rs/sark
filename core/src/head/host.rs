use crate::{head, request};

const NAME: u128 = request::Target::NAME;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Host<'a>(pub(crate) &'a [u8]);

impl<'a> Host<'a> {
    #[inline(always)]
    pub fn parse(text: &'a [u8]) -> Option<Self> {
        (is_usual(text) || is_right(text)).then_some(Self(text))
    }

    /// of the line in front, and the lines behind it
    pub fn lead(text: &'a [u8]) -> Option<(Self, &'a [u8])> {
        use crate::head::scan::run;
        const LEAD: u64 = u64::from_le_bytes(*b"\0\0host: ");
        const FOLD: u64 = u64::from_le_bytes(*b"\0\0    \0\0");
        if u64::from_le_bytes(*text.first_chunk()?) << 16 | FOLD != LEAD {
            return None;
        }
        let value = text.get(6..)?;
        let (name, mut rest) = run::<NAME>(value);
        if name.is_empty() || rest.is_empty() {
            return None;
        }
        if let [b':', digits @ ..] = rest {
            rest = behind(digits)?;
        }
        let host = value.get(..value.len() - rest.len())?;
        Some((Self(host), rest.strip_prefix(b"\r\n")?))
    }

    pub const NAME: &'static str = "host";

    #[inline(always)]
    pub fn file<F: head::Fields<'a>>(self, slots: &mut F::Slots) {
        let mut at = const { F::NAMES.place(Self::NAME, 0) };
        while let Some(found) = at {
            use crate::request::{Code, Text};
            F::file(slots, found, Text::new(self.0, Code::Line));
            at = F::NAMES.place(Self::NAME, found + 1);
        }
    }

    pub const fn get(self) -> &'a [u8] {
        self.0
    }
}

/// a name without an escape, as nearly every one is
#[inline(always)]
fn is_usual(text: &[u8]) -> bool {
    use o3::data::bytes::scan::Class;
    let (name, port) = Class::<NAME, true>::cut(text);
    !name.is_empty() && is_port(port)
}

/// what may stand behind a name: nothing, or a port of up to five figures
#[inline(always)]
fn is_port(text: &[u8]) -> bool {
    match text {
        [] => true,
        [b':', digits @ ..] => behind(digits) == Some(b""),
        _ => false,
    }
}

/// what stands behind the figures of a port: up to five of them, and none above the last port
#[inline(always)]
fn behind(digits: &[u8]) -> Option<&[u8]> {
    use o3::proof::{decimal::Figures, range::Slice};
    let front = match digits.first_chunk() {
        Some(letters) => *letters,
        None => (Slice::<16>::prefix(digits).word(0) as u64).to_le_bytes(),
    };
    let (_, count) = Figures::word(front);
    let is_port = count < 5 || count == 5 && digits.first_chunk() <= Some(b"65535");
    is_port.then(|| digits.get(count..))?
}

#[inline(never)]
fn is_right(text: &[u8]) -> bool {
    let port = match text {
        [b'[', rest @ ..] => literal(rest),
        _ => Some(request::Target::tail::<NAME>(text)).filter(|port| port.len() != text.len()),
    };
    port.is_some_and(is_port)
}

fn literal(text: &[u8]) -> Option<&[u8]> {
    use o3::data::bytes::scan::Hit;
    use std::{net::Ipv6Addr, str::from_utf8};
    let (address, b']', port) = Hit::find(text, b"]\r\n").ok()?.parts() else {
        return None;
    };
    from_utf8(address).ok()?.parse::<Ipv6Addr>().ok()?;
    Some(port)
}
