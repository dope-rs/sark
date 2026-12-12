use crate::{
    Cursor, View, session,
    wire::{self, InputError},
};
use core::num::NonZero;
use o3::{
    buffer::{
        Residency as _,
        storage::{self, range},
    },
    mem::Rejected,
};
use sark_core::{
    body::ingress,
    request::{self, Projection, Values, Wire, frame::proof},
    route,
};
use sark_http::{h1::head::line, request::Layout};

impl<'input, 'cursor, 'fresh, Q, Line>
    session::raw::ReadHead<'input, 'cursor, 'fresh, Q, Wire, Line>
    for line::Request<&'input mut Cursor<'cursor, 'fresh>>
where
    Q: route::Schema,
{
    type Complete<'loan> = <Wire as Projection<Q>>::Data<&'loan [u8]>;
    type Rejected = ();

    unsafe fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
        unsafe { borrowed_head::<Q>(self.as_ref(), end, layout, params, fields) }
    }

    unsafe fn retained(
        &self,
        end: NonZero<u32>,
        layout: Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
        unsafe { retained_head::<Q>(self.owner().view(), end, layout, params, fields) }
    }

    unsafe fn complete<'loan>(
        _: (),
        input: View<'loan>,
        end: NonZero<u32>,
        layout: Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<(), wire::Failure>> {
        unsafe { borrowed_head::<Q>(input.as_slice(), end, layout, params, fields) }
            .map_err(|error| Rejected::new((), error))
    }
}

impl<'input, 'cursor, 'fresh, Q, T, Line, O>
    session::raw::ReadHead<'input, 'cursor, 'fresh, Q, Values<T>, Line> for O
where
    Q: route::Schema<Frame = proof::Maybe, RawParams = ()>,
    T: From<Q::RawHeaders> + Copy,
    O: session::raw::Seal<'input, 'cursor, 'fresh>,
{
    type Complete<'loan> = Values<T, Self::Source>;
    type Rejected = ();

    unsafe fn borrowed(
        &self,
        _: NonZero<u32>,
        _: Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }

    unsafe fn retained(
        &self,
        _: NonZero<u32>,
        _: Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }

    unsafe fn complete<'loan>(
        source: Self::Source,
        _: View<'loan>,
        _: NonZero<u32>,
        _: Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<(), wire::Failure>> {
        Ok(Values {
            value: T::from(fields),
            owner: source,
        })
    }
}

/// # Safety
/// Layout and fields belong to this unchanged admitted head prefix.
unsafe fn borrowed_head<Q: route::Schema>(
    bytes: &[u8],
    end: NonZero<u32>,
    layout: Layout,
    params: Q::RawParams,
    fields: Q::RawHeaders,
) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
    let end = end.get() as usize;
    let Some(prefix) = bytes.get(..end) else {
        return Err(wire::Failure::Input(InputError::Range(range::Error::new(
            0..end,
            bytes.len(),
        ))));
    };
    unsafe { request::raw::Parsed::try_bind(prefix, layout, params, fields) }
        .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
}

/// # Safety
/// Layout and fields belong to this unchanged admitted head prefix.
unsafe fn retained_head<Q: route::Schema>(
    input: View<'_>,
    end: NonZero<u32>,
    layout: Layout,
    params: Q::RawParams,
    fields: Q::RawHeaders,
) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
    let owner = match input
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
    unsafe { request::raw::Parsed::try_bind(owner, layout, params, fields) }
        .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
}
