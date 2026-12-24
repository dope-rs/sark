use crate::head;

const OURS: [&str; 7] = [
    "content-length",
    "content-type",
    "content-encoding",
    "transfer-encoding",
    "connection",
    "date",
    "upgrade",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Name(&'static str);

impl Name {
    /// the letters of a token
    pub const TOKEN: u128 = head::letters(b"!#$%&'*+-.^_`|~");

    pub const fn new(name: &'static str) -> Self {
        let bytes = name.as_bytes();
        assert!(
            !bytes.is_empty() && bytes.len() < 127,
            "a header name has 1 to 126 letters"
        );
        let mut at = 0;
        while at < bytes.len() {
            assert!(
                matches!(bytes[at], b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.'),
                "write a header name in small letters, digits, `-`, `_` and `.`"
            );
            at += 1;
        }
        Self(name)
    }

    pub const fn answer(name: &'static str) -> Self {
        let mut at = 0;
        while at < OURS.len() {
            assert!(
                !name.eq_ignore_ascii_case(OURS[at]),
                "sark writes this header itself"
            );
            at += 1;
        }
        Self::new(name)
    }

    pub(crate) const fn is_link(&self) -> bool {
        use crate::head::Known;
        matches!(Known::find(self.0.as_bytes()), Some(known) if known.is_in(Known::LINK))
    }

    pub const fn as_str(&self) -> &'static str {
        self.0
    }
}
