use crate::frame;
use dope_manifold::{conn, io};

/// the body of a message, as far as it has come
#[derive(Default)]
pub(crate) struct Heap {
    data: conn::Kept,
    high: u64,
}

impl Heap {
    pub(crate) fn size(&self) -> usize {
        self.data.len()
    }

    /// it will be `most` bytes long, or less
    pub(crate) fn until(&mut self, most: usize) {
        use std::mem::take;
        self.data = take(&mut self.data).until(most);
    }

    pub(crate) fn push<'w>(
        &mut self,
        (seen, input): (&io::Seen<'_, '_>, &io::Input<'w>),
        bytes: &'w mut [u8],
        mask: &mut frame::Mask,
    ) {
        self.high |= mask.strip(bytes);
        self.data.push(seen, input, bytes);
    }

    /// they are its reader's own from here on; what is owed for them
    pub(crate) fn bytes(self) -> (Vec<u8>, Option<conn::Loan>) {
        self.data.into()
    }

    pub(crate) fn text(self) -> Result<(String, Option<conn::Loan>), crate::Close> {
        use crate::frame::sealed::HIGH;
        let high = self.high;
        let (data, loan) = self.bytes();
        let text = if high & HIGH == 0 {
            // SAFETY: high ors every byte of the data
            unsafe { String::from_utf8_unchecked(data) }
        } else {
            String::from_utf8(data)?
        };
        Ok((text, loan))
    }
}
