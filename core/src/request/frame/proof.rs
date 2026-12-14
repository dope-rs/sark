use std::{marker::PhantomData, num::NonZero};

use o3::{
    buffer::{self, storage, storage::Shared},
    mem::Rejected,
};

use crate::{
    http::field::metadata::section::storage::Bytes,
    request::{self, Error, Form, Layout, binding::Head, frame, span::Span},
    route::{self, Schema, field::query},
};

type Slot = (NonZero<u32>, u32);
type Set<S, const N: usize, const M: usize> = storage::raw::Select<S, N, M>;

pub struct Plan<const N: usize = 2, const M: usize = 0, const C: usize = 0, H = (), A = ()>(
    PhantomData<fn() -> (H, A)>,
);

pub enum Peer {}

pub trait Authority: frame::Seal {
    const REQUIRED: bool;
    fn read<'a, const N: usize, const M: usize, const C: usize>(
        set: &Set<&'a [u8], N, M>,
    ) -> Option<&'a [u8]>;
    fn view<S: buffer::raw::Source, const N: usize, const M: usize, const C: usize>(
        set: &Set<S, N, M>,
    ) -> Option<buffer::View<'_, S>>;
}

impl frame::Seal for Peer {}

impl Authority for () {
    const REQUIRED: bool = false;

    fn read<'a, const N: usize, const M: usize, const C: usize>(
        set: &Set<&'a [u8], N, M>,
    ) -> Option<&'a [u8]> {
        set.get::<1>()
    }

    fn view<S: buffer::raw::Source, const N: usize, const M: usize, const C: usize>(
        set: &Set<S, N, M>,
    ) -> Option<buffer::View<'_, S>> {
        set.view::<1>()
    }
}

impl Authority for Peer {
    const REQUIRED: bool = true;

    fn read<'a, const N: usize, const M: usize, const C: usize>(
        set: &Set<&'a [u8], N, M>,
    ) -> Option<&'a [u8]> {
        Some(set.exact::<C>())
    }

    fn view<S: buffer::raw::Source, const N: usize, const M: usize, const C: usize>(
        set: &Set<S, N, M>,
    ) -> Option<buffer::View<'_, S>> {
        Some(set.fixed::<C>())
    }
}

pub trait Shape: frame::Seal + Sized {
    type Set<S: buffer::raw::Source>;
    fn bytes<S: buffer::raw::Source>(set: &Self::Set<S>) -> &[u8];
    fn take(head: Head<Shared, Self>) -> Shared;
    fn route<S: buffer::raw::Source>(set: &Self::Set<S>) -> Option<&[u8]>;
    fn peer<S: buffer::raw::Source>(set: &Self::Set<S>) -> Option<&[u8]>;
    fn wire<'a>(set: &Self::Set<&'a [u8]>) -> (&'a [u8], Option<&'a [u8]>);
    fn retain(head: Head<Bytes, Self>) -> Head<Shared, Self>;
}

impl<const N: usize, const M: usize, const C: usize, H, A> frame::Seal for Plan<N, M, C, H, A> {}

impl<const N: usize, const M: usize, const C: usize, H, A: Authority> Shape
    for Plan<N, M, C, H, A>
{
    type Set<S: buffer::raw::Source> = Set<S, N, M>;

    fn bytes<S: buffer::raw::Source>(set: &Self::Set<S>) -> &[u8] {
        set.source().as_ref()
    }

    fn take(head: Head<Shared, Self>) -> Shared {
        head.owner.into_source()
    }

    fn route<S: buffer::raw::Source>(set: &Self::Set<S>) -> Option<&[u8]> {
        Some(set.view::<0>()?.as_slice())
    }

    fn peer<S: buffer::raw::Source>(set: &Self::Set<S>) -> Option<&[u8]> {
        Some(A::view::<S, N, M, C>(set)?.as_slice())
    }

    fn wire<'a>(set: &Self::Set<&'a [u8]>) -> (&'a [u8], Option<&'a [u8]>) {
        (*set.source(), A::read::<N, M, C>(set))
    }

    fn retain(head: Head<Bytes, Self>) -> Head<Shared, Self> {
        Head {
            owner: head.owner.into(),
            form: head.form,
        }
    }
}

pub trait Headers<R>: frame::Seal {
    type Values;
    const LEN: usize;
    fn split(raw: R, output: &mut [Option<Slot>]) -> Self::Values;
}

impl<R> Headers<R> for () {
    type Values = R;
    const LEN: usize = 0;

    fn split(raw: R, _: &mut [Option<Slot>]) -> R {
        raw
    }
}

impl<T, const B: usize, R: Into<Self>> Headers<R> for frame::Fields<T, B> {
    type Values = T;
    const LEN: usize = B;

    fn split(raw: R, output: &mut [Option<Slot>]) -> T {
        let fields = raw.into();
        for (slot, span) in output.iter_mut().zip(fields.spans) {
            *slot = span.map(Span::slot);
        }
        fields.values
    }
}

trait Params<const C: usize> {
    fn captures(self) -> [route::PathCapture; C];
}

impl Params<0> for () {
    fn captures(self) -> [route::PathCapture; 0] {
        []
    }
}

impl<R, const C: usize> Params<C> for route::Captures<R, C> {
    fn captures(self) -> [route::PathCapture; C] {
        self.values
    }
}

type Binding<S, T, V> = Result<(T, V), Rejected<S, Error>>;

pub trait Bind<P, R>: Shape {
    type Values;
    fn bind<
        B: query::Plan<0, Request: Schema<RawParams = P, RawHeaders = R>>,
        S: buffer::raw::Source,
    >(
        source: S,
        layout: Layout,
        params: <B::Request as Schema>::RawParams,
        headers: <B::Request as request::Fields>::RawHeaders,
    ) -> Binding<S, Self::Set<S>, Self::Values>;
}

impl<const N: usize, const M: usize, const C: usize, H: Headers<R>, A: Authority, P: Params<C>, R>
    Bind<P, R> for Plan<N, M, C, H, A>
{
    type Values = H::Values;

    fn bind<
        B: query::Plan<0, Request: Schema<RawParams = P, RawHeaders = R>>,
        S: buffer::raw::Source,
    >(
        source: S,
        layout: Layout,
        params: <B::Request as Schema>::RawParams,
        headers: <B::Request as request::Fields>::RawHeaders,
    ) -> Binding<S, Self::Set<S>, H::Values> {
        const {
            assert!(N == H::LEN + 2 - A::REQUIRED as usize);
            assert!(M == C + A::REQUIRED as usize);
        }
        let mut optional = [None; N];
        let mut fixed = [(NonZero::<u32>::MIN, 0); M];
        if A::REQUIRED {
            let Some(peer) = layout.authority() else {
                return Err(Rejected::new(source, Error::MissingAuthority));
            };
            fixed[C] = peer.slot();
        } else {
            optional[1] = layout.authority().map(Span::slot);
        }
        let (base, len) = match layout.target().form() {
            Form::Path | Form::Extended => {
                let Some(route) = layout.route() else {
                    return Err(Rejected::new(source, Error::InvalidRange));
                };
                optional[0] = Some(route.slot());
                (route.start(), route.len())
            }
            Form::Root | Form::Authority | Form::Asterisk => (0, 1),
        };
        for (slot, capture) in fixed.iter_mut().zip(params.captures()) {
            let range = capture.range();
            if range.end > len {
                return Err(Rejected::new(source, Error::InvalidRange));
            }
            let span = match Span::checked(base + range.start, range.len()) {
                Ok(span) => span,
                Err(error) => return Err(Rejected::new(source, Error::Span(error))),
            };
            *slot = span.slot();
        }
        let values = H::split(headers, &mut optional[N - H::LEN..]);
        match Set::try_both(source, optional, fixed) {
            Ok(set) => Ok((set, values)),
            Err(rejected) => Err(Rejected::new(rejected.into_parts().0, Error::InvalidRange)),
        }
    }
}

const _: () = {
    assert!(size_of::<Plan>() == 0);
    assert!(size_of::<Plan<1, 1, 0, (), Peer>>() == 0);
};
