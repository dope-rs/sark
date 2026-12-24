/// what the `Transfer-Encoding` lines of a head say
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Coding {
    None,
    Other,
    Chunked,
    /// in chunks, and in another coding within them
    Over,
}

impl Coding {
    pub(crate) fn add(self, value: &[u8]) -> Option<Self> {
        if self == Self::None && value == b"chunked" {
            return Some(Self::Chunked);
        }
        let mut coding = self;
        for item in value.split(|byte| *byte == b',') {
            let item = item.trim_ascii();
            if item.is_empty() || matches!(coding, Self::Chunked | Self::Over) {
                return None;
            }
            coding = match (coding, item.eq_ignore_ascii_case(b"chunked")) {
                (_, false) => Self::Other,
                (Self::None, true) => Self::Chunked,
                (_, true) => Self::Over,
            };
        }
        Some(coding)
    }

    /// what of a request's body is to come
    pub(crate) const fn body(self, length: Option<u64>) -> Result<crate::Body, sark::Refusal> {
        use crate::Chunks;
        match (self, length) {
            (Self::None, None) => Ok(crate::Body::None),
            (Self::None, Some(size)) => Ok(crate::Body::sized(size)),
            (Self::Chunked, None) => Ok(crate::Body::Chunked(Chunks::NEW)),
            (Self::Over, None) => Err(sark::Refusal::Unknown),
            _ => Err(sark::Refusal::Bad),
        }
    }
}
