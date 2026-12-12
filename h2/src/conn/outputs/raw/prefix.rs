use core::{mem::MaybeUninit, ptr};
use dope::core::io::transfer;
use o3::buffer::{
    self,
    bytes::window::reserve,
    pool,
    write::{self, consume},
};

use crate::conn::outputs::{limits, payloads::Shared, transfer::Selected};

pub(in crate::conn::outputs) struct Prefix<'s, 'a> {
    ring: &'s reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
    frame: &'s [u8],
    pub(super) len: transfer::Len,
}

impl<'s, 'a> Prefix<'s, 'a> {
    pub(in crate::conn::outputs) fn selected(selected: &'s Selected<'a, '_>) -> Self {
        // SAFETY: selection bounded the ring and this front's inline header together.
        unsafe {
            Self::new(
                &selected.bytes,
                selected
                    .bound
                    .get()
                    .and_then(Shared::data)
                    .map_or(&[][..], |data| data.header.as_ref()),
            )
        }
    }

    /// The selected ring and frame together fit the admitted transfer capacity.
    pub(in crate::conn::outputs) unsafe fn new(
        ring: &'s reserve::Prefix<'a, { limits::Capacity::TERMINAL_SLACK }>,
        frame: &'s [u8],
    ) -> Self {
        use o3::base::num::bounded::raw::U32;

        // SAFETY: the original selection bounded both slices together by transfer::Len.
        let len = unsafe { U32::from_proven((ring.len() + frame.len()) as u32) };
        Self {
            ring,
            frame,
            len: transfer::Len::from(len),
        }
    }

    pub(in crate::conn::outputs) fn copy(
        selected: &mut Selected<'_, '_>,
        prefix: &mut pool::Cursor,
    ) -> Result<(), consume::Error> {
        let mut spare = prefix.spare();
        // SAFETY: the fresh stage has no written bytes; only the chosen prefix is published.
        let out = unsafe { spare.spare_parts() };
        let header = Prefix::selected(selected);
        if let Err(cause) = consume::Error::check(header.len.into_raw(), out.1.len()) {
            selected.bytes.truncate(out.1.len());
            if selected.bytes.is_empty() {
                return Err(cause);
            }
            selected.bound.defer();
            // SAFETY: truncation admits these ring bytes without the deferred frame.
            unsafe { Prefix::new(&selected.bytes, &[]).write(out) };
        } else {
            // SAFETY: the same fresh suffix admits the complete header.
            unsafe { header.write(out) };
        }
        write::Commit::commit(spare);
        Ok(())
    }

    /// # Safety
    /// The output is unused and fits this prefix in both space and count.
    pub(super) unsafe fn write<L: buffer::raw::Length>(
        self,
        (written, spare): (&mut L, &mut [MaybeUninit<u8>]),
    ) {
        use buffer::raw::Initializer;

        let len = self.len.into_raw();
        // SAFETY: the fresh reservation is unused and the selected prefix fits.
        unsafe {
            self.initialize(spare.get_unchecked_mut(..len));
            *written = L::from_usize(len);
        }
    }
}

// SAFETY: the ring and frame remain immutable until their exact byte count has been copied.
unsafe impl buffer::raw::Initializer for Prefix<'_, '_> {
    fn len(&self) -> usize {
        self.len.into_raw()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        let Self { ring, frame, .. } = self;
        let (first, second) = ring.as_slices();
        let target = target.as_mut_ptr().cast();
        // SAFETY: the initializer contract admits their combined length in a disjoint target.
        unsafe {
            if !first.is_empty() {
                ptr::copy_nonoverlapping(first.as_ptr(), target, first.len());
            }
            if !second.is_empty() {
                ptr::copy_nonoverlapping(second.as_ptr(), target.add(first.len()), second.len());
            }
            if !frame.is_empty() {
                ptr::copy_nonoverlapping(frame.as_ptr(), target.add(ring.len()), frame.len());
            }
        }
    }
}
