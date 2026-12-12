use crate::wire::body::Complete;
use core::{mem, num::NonZero};
use o3::mem::slot;
use sark_core::body::{
    Intake, flow,
    ingress::{self, Ranges, Shape},
};

type Started<'pages, 'd, C> = Result<
    (
        Fixed,
        slot::Occupied<
            'pages,
            <<C as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
    ),
    ingress::Error,
>;

pub struct Fixed {
    left: NonZero<usize>,
}

impl Fixed {
    /// # Safety
    /// Pages is vacant in the issuing request root; ranges is its unchanged companion.
    pub unsafe fn begin<'pages, 'd, C: flow::raw::Codec<'d>>(
        bytes: &[u8],
        declared: NonZero<usize>,
        left: NonZero<usize>,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &'pages mut mem::MaybeUninit<<C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        ranges: &mut Ranges,
    ) -> Started<'pages, 'd, C> {
        let mut pages = flow::raw::Ingress::<'d, C::Buffer>::start(
            slot::Vacant::new(pages),
            ranges,
            Shape::Flat,
        );
        // SAFETY: start initialized this request's paired ingress and ranges.
        unsafe { Self::feed::<C::Buffer>(pages.get_mut(), ranges, scan, bytes, declared)? };
        Ok((Self { left }, pages))
    }

    /// # Safety
    /// Pages and ranges retain the association established by begin.
    pub unsafe fn resume<'d, C: flow::raw::Codec<'d>>(
        &mut self,
        wire: &[u8],
        declared: NonZero<usize>,
        scan: &mut <C::Buffer as flow::raw::Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, ingress::Error> {
        let data = &wire[..self.left.get().min(wire.len())];
        // SAFETY: the original root keeps both fields exclusively borrowed.
        unsafe { Self::feed::<C::Buffer>(pages, ranges, scan, data, declared)? };
        if let Some(left) = NonZero::new(self.left.get() - data.len()) {
            self.left = left;
            return Ok(None);
        }
        Ok(Some(Complete {
            consumed: data.len(),
            body_len: declared.get(),
        }))
    }

    unsafe fn feed<'d, B: flow::raw::Buffer<'d>>(
        pages: &mut B::Ingress,
        ranges: &mut Ranges,
        scan: &mut B::Scan,
        data: &[u8],
        declared: NonZero<usize>,
    ) -> Result<(), ingress::Error> {
        match B::INTAKE {
            Intake::Discard => Ok(()),
            Intake::Scan => {
                B::scan(scan, data);
                Ok(())
            }
            // SAFETY: the caller borrows the issuing root's initialized ingress and ranges.
            Intake::Retain => unsafe {
                flow::raw::Ingress::<'d, B>::push_flat(pages, ranges, data, declared)
            },
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Fixed>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Fixed>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Fixed>());
};
