use std::ops;

use o3::{
    base::Either,
    buffer::{self, resident, storage::Shared},
    mem::rc,
};
use sark_http::request::{Bytes, Form, Source};

use crate::{
    request::{
        self,
        binding::{Head, Parsed},
        field,
        frame::proof,
    },
    route,
};

pub struct Path<'a, H, const I: usize = 0>(&'a H);

impl<'a, H, R, const C: usize> Path<'a, Parsed<H, R>>
where
    R: route::Schema<RawParams = route::Captures<R, C>>,
{
    pub const fn at<const I: usize>(req: &'a Parsed<H, R>) -> Path<'a, H, I> {
        const { assert!(I < C) };
        Path(req.owner())
    }
}

impl<
    'a,
    O: Source,
    const N: usize,
    const M: usize,
    const C: usize,
    H,
    A: proof::Authority,
    const I: usize,
> Path<'a, Head<O, proof::Plan<N, M, C, H, A>>, I>
{
    fn select<'literal>(&self) -> Either<buffer::View<'a, O::Storage>, &'literal [u8]> {
        let set = &self.0.owner;
        if set.slot::<0>().is_some() {
            return Either::Left(set.fixed::<I>());
        }
        let (start, len) = set.extent::<I>();
        let literal = if self.0.form == Form::Root {
            b"/"
        } else {
            b"*"
        };
        Either::Right(match (start.get(), len) {
            (1, 0) => literal.split_at(0).0,
            (_, 0) => literal.split_at(1).1,
            _ => literal,
        })
    }

    fn range(&self) -> ops::Range<usize> {
        let set = &self.0.owner;
        let (first, len) = set.extent::<I>();
        let base = set.slot::<0>().map_or(1, |slot| slot.0.get());
        let start = (first.get() - base) as usize;
        start..start + len as usize
    }

    pub fn get(self) -> &'a [u8] {
        match self.select() {
            Either::Left(view) => view.as_slice(),
            Either::Right(bytes) => bytes,
        }
    }

    pub fn try_parse<T: field::Value>(self) -> Result<T, field::Error> {
        let range = self.range();
        T::parse(self.get(), range)
    }
}

impl<'d, const N: usize, const M: usize, const C: usize, H, A: proof::Authority, const I: usize>
    Path<'_, request::Parts<'d, proof::Plan<N, M, C, H, A>>, I>
{
    pub fn try_get(self) -> Result<Bytes<'d>, rc::Error> {
        Ok(match Path::<_, I>(&self.0.head).select() {
            Either::Left(view) => Bytes::from_shared(self.0.id, view.try_retain()?),
            Either::Right(bytes) => {
                Bytes::new(self.0.id, Shared::<resident::State<'_>>::from(bytes))
            }
        })
    }

    pub fn try_parse<T: field::Value>(self) -> Result<T, field::Error> {
        Path::<_, I>(&self.0.head).try_parse()
    }
}

const _: () = assert!(size_of::<Path<'_, ()>>() == size_of::<usize>());
