use core::mem;

pub const CLIENT: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

#[derive(Debug, Default)]
pub struct Prefix(u8);

#[derive(Debug)]
pub struct Complete(());

#[derive(Debug)]
pub enum Read {
    Pending(Prefix),
    Complete(Complete),
}

#[derive(Debug)]
pub struct Mismatch {
    prefix: Prefix,
    offset: u8,
    expected: u8,
    actual: u8,
}

impl AsRef<[u8]> for Prefix {
    fn as_ref(&self) -> &[u8] {
        &CLIENT[..self.0 as usize]
    }
}

impl Prefix {
    pub fn is_empty(&self) -> bool {
        self.0 == 0
    }

    pub fn take(&mut self) -> Option<Self> {
        if self.is_empty() {
            return None;
        }
        Some(mem::take(self))
    }

    pub fn read<'a>(
        self,
        chunks: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(usize, Read), Mismatch> {
        let offset = self.0 as usize;
        let mut matched = offset;
        let expected = CLIENT.iter().enumerate().skip(offset);
        for ((index, &expected), &actual) in expected.zip(chunks.into_iter().flatten()) {
            if actual != expected {
                return Err(Mismatch {
                    prefix: self,
                    offset: index as u8,
                    expected,
                    actual,
                });
            }
            matched = index + 1;
        }
        let next = if matched == CLIENT.len() {
            Read::Complete(Complete(()))
        } else {
            Read::Pending(Self(matched as u8))
        };
        Ok((matched - offset, next))
    }
}

impl Mismatch {
    pub fn into_parts(self) -> (Prefix, usize, u8, u8) {
        (
            self.prefix,
            self.offset as usize,
            self.expected,
            self.actual,
        )
    }
}
