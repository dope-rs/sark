use crate::{
    View,
    wire::{Failure, InputError, recv::BODY_CAPACITY},
};
use o3::buffer::{
    self,
    bytes::window::Snapshot,
    resident, segments,
    storage::{self, range},
};
use o3::mem::slot;
use sark_core::{
    http::h1::head::line::{Parts, Request},
    request::Layout,
};
use sark_core::{
    request::{self, Read, Values, Wire, frame::proof},
    route,
};
use std::{borrow::Borrow, num::NonZero};

mod chunked;
mod fixed;
mod seal;
pub(crate) use chunked::Borrowed;
pub use chunked::Chunked;
pub use fixed::Fixed;
pub(in crate::wire::read) use seal::Seal;

#[derive(Clone, Copy)]
pub enum Flow {
    Borrowed,
    Streamed,
}

trait Line {}
impl Line for Request<Snapshot<BODY_CAPACITY>> {}
impl Line for Parts {}

pub trait Storage<R: route::Schema, L>: Seal<L> + Read<R> {
    type Source: Borrow<Parts> + Borrow<L>;
    type Owner;

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(Self::Owner, Option<segments::raw::Data<'d>>), Failure>;

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<Self::Owner, Failure>;

    fn owned(
        owner: Self::Owner,
        layout: Self::Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure>;

    fn release(head: slot::Occupied<'_, Self::Data<storage::Shared>>) -> Self::Owner;
}

impl<R: route::Schema, L: Line> Storage<R, L> for Wire
where
    Request<Snapshot<BODY_CAPACITY>>: Borrow<L>,
{
    type Source = Request<Snapshot<BODY_CAPACITY>>;
    type Owner = storage::Shared;

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<(storage::Shared, Option<segments::raw::Data<'d>>), Failure> {
        let mut head = input.try_prefix(consumed).map_err(Failure::Input)?;
        let tail = buffer::raw::Retained::try_split(&mut head, start)
            .map_err(|error| Failure::Bind(request::BindError::Retain(error)))?;
        let body = tail.map(|tail| {
            segments::raw::Data::from(
                storage::NonEmpty::<storage::Shared<resident::State<'_>>>::from(tail),
            )
        });
        Ok((head, body))
    }

    fn shared(source: &storage::Shared, len: NonZero<u32>) -> Result<storage::Shared, Failure> {
        let range = 0..len.get() as usize;
        match source.try_get(range.clone()) {
            Ok(Some(owner)) => Ok(owner),
            Ok(None) => Err(Failure::Input(InputError::Range(range::Error::new(
                range,
                source.len(),
            )))),
            Err(error) => Err(Failure::Input(InputError::Share(error))),
        }
    }

    fn owned(
        owner: storage::Shared,
        layout: Layout,
        params: R::RawParams,
        raw: R::RawHeaders,
    ) -> Result<Self::Data<storage::Shared>, Failure> {
        Wire::try_bind::<R, _>(owner, layout, params, raw)
            .map_err(|rejected| Failure::Bind(rejected.discard()))
    }

    fn release(head: slot::Occupied<'_, Self::Data<storage::Shared>>) -> Self::Owner {
        head.into_inner().release()
    }
}

impl<R, L, T> Storage<R, L> for Values<T>
where
    R: route::Schema<Frame = proof::Plan, RawParams = ()>,
    T: From<R::RawHeaders> + Copy,
    L: Line + Borrow<Parts>,
{
    type Source = L;
    type Owner = ();

    fn retain_pair<'d>(
        input: View<'_>,
        start: usize,
        consumed: usize,
    ) -> Result<((), Option<segments::raw::Data<'d>>), Failure> {
        let body = input
            .try_get(start..consumed)
            .map_err(|error| Failure::Input(InputError::Range(error)))?
            .try_retain()
            .map_err(Failure::Input)?;
        let body = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(body));
        Ok(((), body))
    }

    fn shared(_: &storage::Shared, _: NonZero<u32>) -> Result<(), Failure> {
        Ok(())
    }

    fn owned(_: (), _: (), _: (), raw: R::RawHeaders) -> Result<T, Failure> {
        Ok(T::from(raw))
    }

    fn release(head: slot::Occupied<'_, T>) {
        drop(head);
    }
}
