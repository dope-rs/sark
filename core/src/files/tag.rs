use crate::reply;
use std::hash::Hasher as _;

/// an entity tag in its quotes, from the text of a file or from what the disk says of it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag([u8; 18]);

impl Tag {
    pub fn text(bytes: &[u8]) -> Self {
        let mut hash = std::hash::DefaultHasher::new();
        hash.write(bytes);
        Self::number(hash.finish())
    }

    pub fn stamp(parts: [u64; 4]) -> Self {
        let mut hash = std::hash::DefaultHasher::new();
        for part in parts {
            hash.write_u64(part);
        }
        Self::number(hash.finish())
    }

    fn number(hash: u64) -> Self {
        use o3::proof::decimal::Printer;
        let digits = hash.to_be_bytes().map(Printer::<u8>::hex);
        let mut text = [b'"'; 18];
        text[1..17].copy_from_slice(digits.as_flattened());
        Self(text)
    }

    pub(super) fn is_same(&self, text: &[u8]) -> bool {
        self.0 == text
    }
}

impl reply::Value for Tag {
    fn write(&self, out: &mut reply::Sheet<'_>) {
        out.run(self.0);
    }
}
