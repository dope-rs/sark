pub(super) mod allow;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Verb {
    Get,
    Head,
    Post,
    Put,
    Patch,
    Delete,
    Options,
    Connect,
}

impl Verb {
    pub const ALL: [Self; 8] = [
        Self::Get,
        Self::Head,
        Self::Post,
        Self::Put,
        Self::Patch,
        Self::Delete,
        Self::Options,
        Self::Connect,
    ];

    pub const fn parse(text: &[u8]) -> Option<Self> {
        match text {
            b"GET" => Some(Self::Get),
            b"HEAD" => Some(Self::Head),
            b"POST" => Some(Self::Post),
            b"PUT" => Some(Self::Put),
            b"PATCH" => Some(Self::Patch),
            b"DELETE" => Some(Self::Delete),
            b"OPTIONS" => Some(Self::Options),
            b"CONNECT" => Some(Self::Connect),
            _ => None,
        }
    }

    /// the word in front of a path and the blank behind it; CONNECT names no path
    #[inline(always)]
    pub fn lead(text: &[u8]) -> Option<(Self, &[u8])> {
        const WORDS: [(&[u8], Verb); 7] = [
            (b"GET ", Verb::Get),
            (b"POST ", Verb::Post),
            (b"PUT ", Verb::Put),
            (b"DELETE ", Verb::Delete),
            (b"HEAD ", Verb::Head),
            (b"PATCH ", Verb::Patch),
            (b"OPTIONS ", Verb::Options),
        ];
        for (word, verb) in WORDS {
            if let Some(rest) = text.strip_prefix(word) {
                return Some((verb, rest));
            }
        }
        None
    }

    /// asks for nothing but an answer
    pub const fn is_safe(self) -> bool {
        matches!(self, Self::Get | Self::Head | Self::Options)
    }

    /// does the same whether it arrives once or twice
    pub const fn is_idempotent(self) -> bool {
        self.is_safe() || matches!(self, Self::Put | Self::Delete)
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
            Self::Options => "OPTIONS",
            Self::Connect => "CONNECT",
        }
    }
}

const _: () = assert!(size_of::<Option<Verb>>() == 1);
