use crate::wire::body::Complete;
use core::{mem, num::NonZero};
use o3::mem::slot;
use sark_core::body::{
    Intake,
    flow::{Buffer, Codec, Ingress},
    ingress::{self, Ranges, Shape},
};

type Started<'pages, 'd, C, G> = Result<
    (
        Fixed,
        slot::Occupied<'pages, <<C as Codec<'d>>::Buffer as Buffer<'d>>::Ingress, G>,
    ),
    ingress::Error,
>;

pub struct Fixed {
    left: NonZero<usize>,
}

impl Fixed {
    pub fn begin<'pages, 'd, C: Codec<'d>, G>(
        bytes: &[u8],
        declared: NonZero<usize>,
        left: NonZero<usize>,
        scan: &mut <C::Buffer as Buffer<'d>>::Scan,
        pages: slot::Vacant<'pages, <C::Buffer as Buffer<'d>>::Ingress, G>,
        ranges: &mut Ranges,
    ) -> Started<'pages, 'd, C, G> {
        let mut pages = Ingress::<'d, C::Buffer>::start(pages, Shape::Flat);
        Self::feed::<C::Buffer>(pages.get_mut(), ranges, scan, bytes, declared)?;
        Ok((Self { left }, pages))
    }

    pub fn resume<'d, C: Codec<'d>>(
        &mut self,
        wire: &[u8],
        declared: NonZero<usize>,
        scan: &mut <C::Buffer as Buffer<'d>>::Scan,
        pages: &mut <C::Buffer as Buffer<'d>>::Ingress,
        ranges: &mut Ranges,
    ) -> Result<Option<Complete>, ingress::Error> {
        let (data, left) = match wire.get(..self.left.get()) {
            Some(data) => (data, None),
            None => (wire, NonZero::new(self.left.get() - wire.len())),
        };
        Self::feed::<C::Buffer>(pages, ranges, scan, data, declared)?;
        if let Some(left) = left {
            self.left = left;
            return Ok(None);
        }
        Ok(Some(Complete {
            consumed: data.len(),
            body_len: declared.get(),
        }))
    }

    fn feed<'d, B: Buffer<'d>>(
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
            Intake::Retain => Ingress::<'d, B>::push_flat(pages, ranges, data, declared),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Fixed>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Fixed>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<Fixed>());
};
