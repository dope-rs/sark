const WORD: usize = size_of::<u64>();

pub(in crate::frame) struct Bare<'a> {
    body: &'a mut [u8],
    high: u64,
}

impl<'a> Bare<'a> {
    /// the body behind a head of `skip` bytes, whose last four are its key
    #[inline(always)]
    pub(in crate::frame) fn strip(frame: &'a mut [u8], skip: usize) -> Self {
        use crate::frame::Mask;
        let mut high = 0;
        let Some(size) = frame.len().checked_sub(skip) else {
            return Self {
                body: &mut [],
                high,
            };
        };
        let mask = Mask::new(frame[..skip].last_chunk().copied().unwrap_or_default());
        let key = mask.wide();
        if let Some(last) = frame.last_chunk() {
            let last = u64::from_le_bytes(*last) ^ mask.after(size).wide();
            if size >= WORD {
                high = last;
                for word in frame[skip..].as_chunks_mut().0 {
                    let bare = u64::from_le_bytes(*word) ^ key;
                    high |= bare;
                    *word = bare.to_le_bytes();
                }
            } else {
                high = last.unbounded_shr(8 * (WORD - size) as u32);
            }
            if let Some(place) = frame.last_chunk_mut() {
                *place = last.to_le_bytes();
            }
        } else {
            for (byte, key) in frame[skip..].iter_mut().zip(key.to_le_bytes()) {
                *byte ^= key;
                high |= u64::from(*byte);
            }
        }
        Self {
            body: &mut frame[skip..],
            high,
        }
    }

    #[inline(always)]
    pub(in crate::frame) fn bytes(self) -> &'a mut [u8] {
        self.body
    }

    #[inline(always)]
    pub(in crate::frame) fn text(self) -> Result<&'a str, crate::Close> {
        use crate::frame::sealed::HIGH;
        if self.high & HIGH == 0 {
            // SAFETY: high ors every byte of the body
            Ok(unsafe { str::from_utf8_unchecked(self.body) })
        } else {
            use o3::data::bytes::text::Str;
            Ok(Str::new(&*self.body)?.text())
        }
    }
}
