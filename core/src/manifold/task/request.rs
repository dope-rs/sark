use crate::{body, request, route};
use dope_core::executor::task::Fiber;
use o3::{buffer::storage, mem::slot};
use sark_http::request::Id;
use std::{convert::Infallible, ops::ControlFlow};

pub enum Input<'d, Q: route::Own<'d, I, R>, I: Copy = (), R: Copy = ()> {
    Buffered {
        head: <Q::Head as request::raw::Projection<Q>>::Data<storage::Shared>,
        id: Id<'d>,
        body: body::Body<
            'd,
            <Q::Codec as body::Codec<'d>>::Buffer,
            I,
            R,
            body::admit::Buffered,
            <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts,
        >,
    },
    Ready {
        request: Q::Ready,
    },
}

pub trait Normalize<'d, Q: route::Own<'d, I, R>, I: Copy = (), R: Copy = ()> {
    type Input;
    type Fields;
    type Body;
    type Error;
    type Part;
    type Wait<'a>: Fiber<'d, Output = Self::Part>
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a,
        Self::Body: 'a;
    type Output<V>;

    fn start<'a>(
        input: Self::Input,
        output: slot::raw::Vacant<'a, Self::Body>,
    ) -> Result<
        ControlFlow<Q::Ready, (slot::Occupied<'a, Self::Body>, Self::Fields, Id<'d>)>,
        Self::Error,
    >;

    fn wait<'a>(body: &'a mut Self::Body) -> Self::Wait<'a>
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a;

    fn finish(
        owner: slot::Occupied<'_, Self::Body>,
        fields: Self::Fields,
        part: Self::Part,
        id: Id<'d>,
    ) -> Result<Q::Ready, Self::Error>;

    fn success<V>(value: V) -> Self::Output<V>;
    fn failure<V>(error: Self::Error) -> Self::Output<V>;
}

pub struct Ready;

impl<'d, Q: route::Own<'d, I, R>, I: Copy, R: Copy> Normalize<'d, Q, I, R> for Ready {
    type Input = Q::Ready;
    type Fields = Infallible;
    type Body = Infallible;
    type Error = Infallible;
    type Part = Infallible;
    type Wait<'a>
        = Infallible
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a;
    type Output<V> = V;

    fn start<'a>(
        input: Self::Input,
        _: slot::raw::Vacant<'a, Self::Body>,
    ) -> Result<
        ControlFlow<Q::Ready, (slot::Occupied<'a, Self::Body>, Self::Fields, Id<'d>)>,
        Self::Error,
    > {
        Ok(ControlFlow::Break(input))
    }

    fn wait<'a>(body: &'a mut Self::Body) -> Self::Wait<'a>
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a,
    {
        match *body {}
    }

    fn finish(
        _: slot::Occupied<'_, Self::Body>,
        fields: Self::Fields,
        _: Self::Part,
        _: Id<'d>,
    ) -> Result<Q::Ready, Self::Error> {
        match fields {}
    }

    fn success<V>(value: V) -> Self::Output<V> {
        value
    }
    fn failure<V>(error: Self::Error) -> Self::Output<V> {
        match error {}
    }
}

impl<'d, I: Copy, R: Copy> Normalize<'d, (), I, R> for () {
    type Input = ();
    type Fields = Infallible;
    type Body = Infallible;
    type Error = Infallible;
    type Part = Infallible;
    type Wait<'a>
        = Infallible
    where
        'd: 'a,
        I: 'a,
        R: 'a;
    type Output<V> = Result<V, Infallible>;

    fn start<'a>(
        _: (),
        _: slot::raw::Vacant<'a, Self::Body>,
    ) -> Result<ControlFlow<(), (slot::Occupied<'a, Self::Body>, Self::Fields, Id<'d>)>, Self::Error>
    {
        Ok(ControlFlow::Break(()))
    }

    fn wait<'a>(body: &'a mut Self::Body) -> Self::Wait<'a>
    where
        'd: 'a,
        I: 'a,
        R: 'a,
    {
        match *body {}
    }

    fn finish(
        _: slot::Occupied<'_, Self::Body>,
        fields: Self::Fields,
        _: Self::Part,
        _: Id<'d>,
    ) -> Result<(), Self::Error> {
        match fields {}
    }

    fn success<V>(value: V) -> Self::Output<V> {
        Ok(value)
    }
    fn failure<V>(error: Self::Error) -> Self::Output<V> {
        match error {}
    }
}

impl<'d, Q: route::Own<'d, I, R>, I: Copy, R: Copy> Normalize<'d, Q, I, R> for Input<'d, Q, I, R> {
    type Input = Self;
    type Fields = Q::Fields;
    type Body = body::Body<
        'd,
        Q::Codec,
        I,
        R,
        body::admit::Finished,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts,
    >;
    type Error = route::Reject;
    type Part = Result<<Q::Codec as body::Codec<'d>>::Part, <Q::Codec as body::Codec<'d>>::Error>;
    type Wait<'a>
        = &'a mut Self::Body
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a,
        Self::Body: 'a;
    type Output<V> = Result<V, route::Reject>;

    fn start<'a>(
        input: Self,
        output: slot::raw::Vacant<'a, Self::Body>,
    ) -> Result<
        ControlFlow<Q::Ready, (slot::Occupied<'a, Self::Body>, Self::Fields, Id<'d>)>,
        Self::Error,
    > {
        let (head, id, body) = match input {
            Self::Ready { request } => return Ok(ControlFlow::Break(request)),
            Self::Buffered { head, id, body } => (head, id, body),
        };
        let fields = Q::fields(head, id).map_err(Q::reject)?;
        let owner = body::Body::buffered(output, <Q::Codec as body::Codec<'d>>::context(id), body)
            .map_err(|error| <Q::Codec as body::Codec<'d>>::reject_init(&error))?;
        Ok(ControlFlow::Continue((owner, fields, id)))
    }

    fn wait<'a>(body: &'a mut Self::Body) -> Self::Wait<'a>
    where
        'd: 'a,
        I: 'a,
        R: 'a,
        Q::Codec: 'a,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Parts: 'a,
    {
        body
    }

    fn finish(
        owner: slot::Occupied<'_, Self::Body>,
        fields: Self::Fields,
        result: Self::Part,
        id: Id<'d>,
    ) -> Result<Q::Ready, Self::Error> {
        let part = match result {
            Ok(part) => part,
            Err(ref error) => {
                let rejected = <Q::Codec as body::Codec<'d>>::reject(error);
                drop(result);
                drop(fields);
                drop(owner);
                return Err(rejected);
            }
        };
        let len = owner.len();
        let value = body::Body::finish_buffered(owner, part);
        Ok(Q::finish(fields, value, len, id))
    }

    fn success<V>(value: V) -> Self::Output<V> {
        Ok(value)
    }
    fn failure<V>(error: Self::Error) -> Self::Output<V> {
        Err(error)
    }
}
