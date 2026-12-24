use crate::reply;
use std::hash::Hasher as _;

/// an entity tag, from the text of a file or from what the disk says of it: a number, in quotes as 16 digits
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag(u64);

impl Tag {
    pub fn text(bytes: &[u8]) -> Self {
        let mut hash = std::hash::DefaultHasher::new();
        hash.write(bytes);
        Self(hash.finish())
    }

    pub fn stamp(parts: [u64; 4]) -> Self {
        let mut hash = std::hash::DefaultHasher::new();
        for part in parts {
            hash.write_u64(part);
        }
        Self(hash.finish())
    }

    /// two tags are one if their numbers are
    pub const fn number(self) -> u64 {
        self.0
    }

    pub fn spell(self) -> [u8; 18] {
        use o3::proof::decimal::Printer;
        let digits = self.0.to_be_bytes().map(Printer::<u8>::hex);
        let mut text = [b'"'; 18];
        text[1..17].copy_from_slice(digits.as_flattened());
        text
    }

    pub(super) fn is_same(self, text: &[u8]) -> bool {
        self.spell() == text
    }
}

impl reply::Value for Tag {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self.spell());
    }
}
