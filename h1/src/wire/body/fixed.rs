use core::{mem, num::NonZero};

use sark_core::body::{Codec, Intake};

use sark_core::body::ingress::{self, Ranges, Shape};

#[derive(Clone, Copy)]
pub struct Complete {
    pub consumed: usize,
    pub body_len: usize,
}

pub struct Fixed {
    remaining: NonZero<usize>,
}

impl Fixed {
    /// # Safety
    /// Pages and ranges are disjoint fields of the same issuing request root.
    pub unsafe fn begin<'d, C: Codec<'d>>(
        bytes: &[u8],
        declared: NonZero<usize>,
        remaining: NonZero<usize>,
        scan: &mut C::Scan,
        pages: &mut ingress::Ingress<'d, C::Buffer>,
        ranges: &mut Ranges,
    ) -> Result<Self, ingress::Error> {
        match C::INTAKE {
            Intake::Discard => {}
            Intake::Scan => C::scan(scan, bytes),
            Intake::Retain => {
                // SAFETY: the caller owns the unchanged request-root pair.
                unsafe {
                    pages.start(ranges, Shape::Flat);
                    pages.push_flat(ranges, bytes, declared)?;
                }
            }
        }
        Ok(Self { remaining })
    }

    /// # Safety
    /// Pages and ranges retain the association established by begin.
    pub unsafe fn resume<'d, C: Codec<'d>>(
        &mut self,
        wire: &[u8],
        declared: NonZero<usize>,
        scan: &mut C::Scan,
        pages: &mut ingress::Ingress<'d, C::Buffer>,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, ingress::Error> {
        let data = match wire.get(..self.remaining.get()) {
            Some(data) => data,
            None => wire,
        };
        match C::INTAKE {
            Intake::Discard => {}
            Intake::Scan => C::scan(scan, data),
            Intake::Retain => {
                // SAFETY: the original root keeps both fields exclusively borrowed.
                unsafe { pages.push_flat(ranges, data, declared)?; }
            },
        }
        if let Some(remaining) = NonZero::new(self.remaining.get() - data.len()) {
            self.remaining = remaining;
            return Ok(None);
        }
        if C::INTAKE == Intake::Retain {
            // SAFETY: finish consumes no ranges loan beyond this root borrow.
            unsafe { pages.finish(ranges)?; }
        }
        Ok(Some(Complete {
            consumed: data.len(),
            body_len: declared.get(),
        }))
    }
}

const _: () = {
    assert!(mem::size_of::<Fixed>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Fixed>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Fixed>());
};
