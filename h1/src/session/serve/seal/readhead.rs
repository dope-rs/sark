use crate::{
    Cursor, View,
    session::serve::{self, Seal as _},
    wire::{self, InputError},
};
use core::num::NonZero;
use o3::buffer::{
    Residency as _,
    storage::{self, range},
};
use sark_core::{
    body::ingress,
    request::{Projection, Values, Wire, frame::proof},
    route::{self, field::query},
};
use sark_core::{http::h1::head::line, request::Layout};

impl<'input, 'cursor, 'fresh, Q, B> serve::ReadHead<'input, 'cursor, 'fresh, B, Wire>
    for line::Request<&'input mut Cursor<'cursor, 'fresh>>
where
    B: query::Plan<0, Request = Q>,
    Q: route::Schema,
{
    fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
        let bytes = self.as_ref();
        let end = end.get() as usize;
        let Some(prefix) = bytes.get(..end) else {
            return Err(wire::Failure::Input(InputError::Range(range::Error::new(
                0..end,
                bytes.len(),
            ))));
        };
        Wire::try_bind::<B, _>(prefix, layout, params, fields)
            .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
    }

    fn retained(
        &self,
        end: NonZero<u32>,
        layout: Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
        let owner = match self
            .input()
            .try_get(0..end.get() as usize)
            .map_err(|error| wire::Failure::Input(InputError::Range(error)))?
        {
            View::Buffered(view)
                if view.resident().saturating_sub(view.len()) > ingress::PAGE_BYTES =>
            {
                storage::Shared::try_copy(view.as_slice())
                    .map_err(|error| wire::Failure::Input(InputError::Storage(error)))?
            }
            input => input.try_retain().map_err(wire::Failure::Input)?,
        };
        Wire::try_bind::<B, _>(owner, layout, params, fields)
            .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
    }
}

impl<'input, 'cursor, 'fresh, Q, T, B, O> serve::ReadHead<'input, 'cursor, 'fresh, B, Values<T>>
    for O
where
    B: query::Plan<0, Request = Q>,
    Q: route::Schema<Frame = proof::Plan, RawParams = ()>,
    T: From<Q::RawHeaders> + Copy,
    O: serve::Seal<'input, 'cursor, 'fresh>,
{
    fn borrowed(
        &self,
        _: NonZero<u32>,
        _: (),
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }

    fn retained(
        &self,
        _: NonZero<u32>,
        _: (),
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }
}
