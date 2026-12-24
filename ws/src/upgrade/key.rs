use crate::upgrade;

#[derive(Clone, Copy, Debug)]
pub struct Key([u8; 24]);

impl AsRef<[u8]> for Key {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Key {
    pub(crate) fn new(seed: [u8; 16]) -> Self {
        use o3::data::bytes::text::Base64;
        Self(Base64::spell(&seed))
    }

    pub fn read(text: &[u8]) -> Option<Self> {
        use o3::data::bytes::scan::{ALNUM, Class};
        const SET: u128 = ALNUM | 1 << b'+' | 1 << b'/';
        let key: &[u8; 24] = text.as_array()?;
        let [prefix @ .., b'A' | b'Q' | b'g' | b'w', b'=', b'='] = key else {
            return None;
        };
        let is_right = Class::<SET, true>::cut(prefix).1.is_empty();
        is_right.then_some(Self(*key))
    }

    /// SHA-1 of the key and of the letters that RFC 6455 (1.3) puts behind it
    pub fn accept(&self) -> upgrade::Accept {
        use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
        let mut text = *b"________________________258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
        text[..24].copy_from_slice(&self.0);
        let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &text);
        upgrade::Accept::new(hash.as_ref().as_chunks().0[0])
    }
}
