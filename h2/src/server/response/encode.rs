use core::{convert::Infallible, marker::PhantomData, mem::MaybeUninit, num::NonZero};

use crate::block::Plan;
use crate::{
    conn::{
        self,
        machine::streams::{self, encode},
    },
    server::{
        lane,
        response::{self, Head},
    },
};
use o3::buffer::{segments, storage};
use o3::depot::array::Len;
use sark_core::{
    http::{
        field::{self, date},
        payload::{
            owned,
            response::{
                Body, Destination, Encoded, Method,
                dispatch::{self, chunk::Chunk, route::PolicyOf},
                encoded,
                status::Code,
            },
        },
    },
    life::Mode as _,
    manifold::{
        stream::Boundary,
        task::{StreamSlot, response::State},
    },
    request,
};
use std::time::Instant;

type Native<'a, 'd> = (streams::Egress<'a, 'd, Plan>, crate::Key);
type Prepared<'a, 'd, S> =
    Result<(streams::Writer<'a, 'd, Plan, true>, S), (streams::Writer<'a, 'd, Plan>, conn::Error)>;

pub(in crate::server) struct Encoder<
    'a,
    'head,
    'd,
    X,
    A,
    R: PolicyOf,
    const FRESH: bool = false,
    const METHOD: u8 = { u8::MAX },
> {
    native: Native<'a, 'd>,
    target: &'head mut Head<'d>,
    id: Option<request::Id<'d>>,
    storage: A,
    stamp: Option<R::Stamp>,
    mode: PhantomData<X>,
}

impl<'a, 'head, 'd, X, A, R: PolicyOf, const FRESH: bool, const METHOD: u8>
    Encoder<'a, 'head, 'd, X, A, R, FRESH, METHOD>
{
    pub(in crate::server) fn new(
        native: Native<'a, 'd>,
        target: &'head mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
        clock: &date::Sampled,
        now: Instant,
    ) -> Self {
        Self {
            native,
            target,
            id,
            storage,
            stamp: <R::Stamp as date::Value>::at(clock, now),
            mode: PhantomData,
        }
    }
}

impl<'a, 'head, 'd, X, A, R, S, const FRESH: bool, const METHOD: u8> dispatch::Stage<'d, S>
    for Encoder<'a, 'head, 'd, X, A, R, FRESH, METHOD>
where
    X: lane::Plan<'d>,
    R: PolicyOf,
    A: StreamSlot<S>,
{
    type Stamp = R::Stamp;
    type Entry = Native<'a, 'd>;
    type Grant = streams::Writer<'a, 'd, Plan>;
    type Target = (&'head mut Head<'d>, Option<request::Id<'d>>);
    type Storage = A;
    type Done = Result<Prepared<'a, 'd, A::Owner>, conn::Error>;
    const METHOD: u8 = METHOD;

    fn stamp(&self) -> Option<Self::Stamp> {
        self.stamp
    }

    fn split(self) -> (Self::Entry, Self::Target, Self::Storage) {
        (self.native, (self.target, self.id), self.storage)
    }

    fn admit(
        (egress, key): Self::Entry,
        status: Code,
        method: Option<Method>,
    ) -> Result<(Self::Grant, Method), Self::Done> {
        if status.is_info() {
            return Err(Err(conn::Error::Informational(status)));
        }
        let writer = streams::Writer::new(egress, key).map_err(Err)?;
        let method = match method {
            Some(method) => method,
            None => match writer.method() {
                Some(method) => method,
                None => return Err(Ok(Err((writer, conn::Error::InactiveStream(key))))),
            },
        };
        Ok((writer, method))
    }

    fn resident(
        native: Self::Grant,
        target: Self::Target,
        storage: A,
        fields: impl field::Source,
        body: Chunk<'d>,
        _: usize,
    ) -> Self::Done
    where
        S: From<Chunk<'d>>,
    {
        Self::prepare(
            native,
            target,
            storage,
            fields,
            segments::raw::Data::from(body.into_owner()),
            None::<S>,
        )
    }

    fn prepare<V: Body<'d, Infallible>>(
        native: Self::Grant,
        (target, id): Self::Target,
        storage: A,
        fields: impl field::Source,
        value: V,
        source: Option<S>,
    ) -> Self::Done {
        let boundary = if value.is_empty() && source.is_none() {
            Boundary::End
        } else {
            Boundary::More
        };
        let native = match native.prepare::<true, _>(fields, boundary) {
            Ok(native) => native,
            Err(error) => return Ok(Err(error)),
        };
        if source.is_some() {
            target.state = State::Streaming;
        }
        let value = match value.try_prepare() {
            Ok(value) => value,
            Err(error) => return Ok(Err((native.discard(), conn::Error::Response(error)))),
        };
        if let Err(error) = V::store::<false, S, Self>(value, target, id) {
            return Ok(Err((native.discard(), error)));
        }
        Ok(Ok((native, storage.insert(source))))
    }

    fn encode<const EXACT: bool>(
        native: Self::Grant,
        (target, _): Self::Target,
        storage: A,
        fields: impl field::Source,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        use encoded::Prepared as _;

        let body = match body.try_prepare() {
            Ok(prepared) => prepared,
            Err(error) => return Ok(Err((native, conn::Error::Size(error.discard().into())))),
        };
        let limit = body.limit();
        let direct = if FRESH && !X::Mode::ENABLED {
            u16::try_from(limit).ok().and_then(NonZero::new)
        } else {
            None
        };
        if let Ok(extent) = Len::try_from(limit) {
            let built = if EXACT && let Some(length) = direct {
                native.inline((&mut target.pending, extent), &fields, body, length)
            } else {
                let boundary = match target.pending.spill(extent).body::<EXACT>(body) {
                    Ok(0) => Boundary::End,
                    Ok(_) => Boundary::More,
                    Err(error) => return Ok(Err((native, error))),
                };
                native.prepare::<true, _>(&fields, boundary)
            };
            return Ok(match built {
                Ok(native) => Ok((native, storage.insert(None))),
                Err(error) => Err(error),
            });
        }
        let (native, body) = match direct {
            Some(length) => match encode::direct::<EXACT, _, _, _>(native, &fields, length, body) {
                Ok(Ok(native)) => return Ok(Ok((native, storage.insert(None)))),
                Ok(Err(rejected)) => rejected,
                Err(error) => return Ok(Err(error)),
            },
            _ => (native, body),
        };
        let body = if EXACT {
            match Encoded::<true>.build(body.into_parts().1, limit) {
                Ok(body) => body.into_shared(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        } else {
            match body.build_bound(limit) {
                Ok(body) => body.freeze(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        };
        let body = storage::NonEmpty::try_new(body);
        let boundary = if body.is_ok() {
            Boundary::More
        } else {
            Boundary::End
        };
        let native = match native.prepare::<true, _>(fields, boundary) {
            Ok(native) => native,
            Err(error) => return Ok(Err(error)),
        };
        match body {
            Ok(body) => target.pending = response::Pending::single(body.into()),
            Err(empty) => drop(empty),
        }
        Ok(Ok((native, storage.insert(None))))
    }
}

impl<'place, 'd: 'place, X, A, R: PolicyOf, S, const FRESH: bool, const METHOD: u8>
    Destination<'place, 'd, S, Infallible> for Encoder<'_, '_, 'd, X, A, R, FRESH, METHOD>
where
    X: lane::Plan<'d>,
{
    type Place = &'place mut Head<'d>;
    type Stored = Result<(), conn::Error>;

    fn empty(_: Self::Place) -> Self::Stored {
        Ok(())
    }

    fn owned(head: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        let body = storage::NonEmpty::<storage::Shared>::try_from(body)
            .map_err(|error| conn::Error::Response(owned::Error::Storage(error.into())))?;
        head.pending = response::Pending::single(body.into());
        Ok(())
    }

    fn allocated(head: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        head.pending =
            response::Pending::single(storage::NonEmpty::<storage::Shared>::from(body).into());
        Ok(())
    }

    fn shared<const COPIED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if COPIED {
            head.copied = true;
        }
        head.pending = response::Pending::single(body.into());
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if INPUT && X::Mode::ENABLED {
            head.linked = *body.write_charge(&mut MaybeUninit::uninit());
        }
        head.pending = response::Pending::from(body);
        Ok(())
    }

    fn fixed<const DEFERRED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        head.pending = response::Pending::single(body.into());
        Ok(())
    }
}
