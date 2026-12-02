use core::{mem, num::NonZero};

use sark_core::body::{Buffer, Codec, Intake};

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
        scan: &mut <C::Buffer as sark_core::body::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Self, ingress::Error> {
        match <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE {
            Intake::Discard => {}
            Intake::Scan => {
                <C::Buffer as Buffer<'d>>::scan(scan, bytes)
            }
            Intake::Retain => {
                // SAFETY: the caller owns the unchanged request-root pair.
                unsafe {
                    ingress::Ingress::<'d, C::Buffer>::start(pages, ranges, Shape::Flat);
                    ingress::Ingress::<'d, C::Buffer>::push_flat(pages, ranges, bytes, declared)?;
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
        scan: &mut <C::Buffer as sark_core::body::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, ingress::Error> {
        let data = match wire.get(..self.remaining.get()) {
            Some(data) => data,
            None => wire,
        };
        match <C::Buffer as sark_core::body::Buffer<'d>>::INTAKE {
            Intake::Discard => {}
            Intake::Scan => {
                <C::Buffer as Buffer<'d>>::scan(scan, data)
            }
            Intake::Retain => {
                // SAFETY: the original root keeps both fields exclusively borrowed.
                unsafe {
                    ingress::Ingress::<'d, C::Buffer>::push_flat(pages, ranges, data, declared)?;
                }
            }
        }
        if let Some(remaining) = NonZero::new(self.remaining.get() - data.len()) {
            self.remaining = remaining;
            return Ok(None);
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
