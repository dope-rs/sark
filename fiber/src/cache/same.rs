use std::hash;

/// takes a hash for what it is
#[derive(Default)]
pub(crate) struct Same(u64);

impl hash::Hasher for Same {
    fn write(&mut self, bytes: &[u8]) {
        if let Some(tag) = bytes.first_chunk() {
            self.0 = u64::from_ne_bytes(*tag);
        }
    }

    fn finish(&self) -> u64 {
        self.0
    }
}
