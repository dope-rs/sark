use crate::frame;
use std::{fmt, string};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Close(u16);

impl fmt::Display for Close {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WebSocket closed with {}", self.0)
    }
}

impl From<std::str::Utf8Error> for Close {
    fn from(_: std::str::Utf8Error) -> Self {
        Self::TEXT
    }
}

impl From<string::FromUtf8Error> for Close {
    fn from(_: string::FromUtf8Error) -> Self {
        Self::TEXT
    }
}

impl Close {
    pub const REASON: usize = frame::SHORT as usize - 2;
    pub const NORMAL: Self = Self(1000);
    pub const PROTOCOL: Self = Self(1002);
    pub const TEXT: Self = Self(1007);
    pub const POLICY: Self = Self(1008);
    pub const LARGE: Self = Self(1009);
    pub const ERROR: Self = Self(1011);

    pub const fn new(code: u16) -> Option<Self> {
        match code {
            1000..=1003 | 1007..=1014 | 3000..=4999 => Some(Self(code)),
            _ => None,
        }
    }

    pub const fn bytes(self) -> [u8; 2] {
        self.0.to_be_bytes()
    }

    /// the first four bytes of its frame, with a reason of so many bytes behind them
    pub const fn frame(self, reason: usize) -> [u8; 4] {
        use crate::frame::Kind;
        let [a, b] = self.bytes();
        let [first, size] = Kind::Close.head(2 + reason).0;
        [first, size, a, b]
    }

    pub fn read(body: &[u8]) -> Result<(Option<Self>, &str), Self> {
        use o3::data::bytes::text::Str;
        let (code, reason) = match body {
            [] => return Ok((None, "")),
            [_] => return Err(Self::PROTOCOL),
            [a, b, reason @ ..] => (u16::from_be_bytes([*a, *b]), reason),
        };
        let code = Self::new(code).ok_or(Self::PROTOCOL)?;
        Ok((Some(code), Str::new(reason)?.text()))
    }
}
