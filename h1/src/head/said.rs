/// how an answer and its connection go, nothing for nearly all of them
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Said(u8);

impl Said {
    pub(crate) const NONE: Self = Self(0);
    /// the connection ends behind the answer
    pub const LAST: Self = Self(1);
    /// HTTP/1.0
    pub(crate) const OLD: Self = Self(2);
    /// no body goes out
    pub(crate) const SILENT: Self = Self(4);
    /// what is left of the body goes back
    pub(crate) const BACK: Self = Self(8);
    /// an old connection goes on
    pub(crate) const KEEP: Self = Self(16);
    pub(crate) const UPGRADE: Self = Self(32);
    /// the first answer under TLS says where HTTP/3 is
    pub(crate) const ALT: Self = Self(128);

    pub(crate) const fn verb(verb: sark::Verb) -> Self {
        Self::SILENT.on(matches!(verb, sark::Verb::Head))
    }

    pub(crate) fn version(text: &[u8]) -> Result<Self, sark::Refusal> {
        match text {
            [b'H', b'T', b'T', b'P', b'/', b'1', b'.', b'1'..=b'9'] => Ok(Self::NONE),
            b"HTTP/1.0" => Ok(Self::OLD),
            [b'H', b'T', b'T', b'P', b'/', b'0'..=b'9', b'.', b'0'..=b'9'] => {
                Err(sark::Refusal::Version)
            }
            _ => Err(sark::Refusal::Bad),
        }
    }

    /// what a `Connection` line says
    pub(crate) fn link(value: &[u8]) -> Option<Self> {
        if value == b"keep-alive" {
            return Some(Self::KEEP);
        }
        let mut said = Self::NONE;
        for item in value.split(|byte| *byte == b',') {
            let item = item.trim_ascii();
            said = said.with(if item.eq_ignore_ascii_case(b"close") {
                Self::LAST
            } else if item.eq_ignore_ascii_case(b"keep-alive") {
                Self::KEEP
            } else if item.eq_ignore_ascii_case(b"upgrade") {
                Self::UPGRADE
            } else {
                use o3::data::bytes::scan::Class;
                use sark::head::Name;
                if !Class::<{ Name::TOKEN }, true>::cut(item).1.is_empty() {
                    return None;
                }
                Self::NONE
            });
        }
        Some(said)
    }

    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }

    pub(crate) const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub(crate) const fn on(self, is_on: bool) -> Self {
        Self(self.0 * is_on as u8)
    }

    /// may the connection go over to another protocol
    pub(crate) const fn is_upgrade(self) -> bool {
        self.contains(Self::UPGRADE) && !self.contains(Self::OLD)
    }

    /// is it an old connection that nobody keeps
    pub(crate) const fn is_old(self) -> bool {
        self.contains(Self::OLD) && !self.contains(Self::KEEP)
    }
}
