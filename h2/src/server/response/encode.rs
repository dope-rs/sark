use core::{
    convert::Infallible, fmt::NumBuffer, marker::PhantomData, mem::MaybeUninit, num::NonZero,
};

use crate::block::Plan;
use crate::{
    conn::{
        self,
        machine::streams::{self, encode},
    },
    server::response::{self, Head},
};
use o3::buffer::{hold, segments, storage};
use sark_core::{
    life,
    manifold::{
        stream::Boundary,
        task::response::{State, StreamSlot},
    },
};
use sark_http::{
    field::{self, date, head::Length},
    payload::{
        fixed, owned,
        response::{
            Body, Content, Destination, Encoded, Method,
            dispatch::{self, chunk::Chunk, route::PolicyOf},
            encoded, headers,
            status::{self, Code},
        },
    },
    request,
};
use std::time::Instant;

type Native<'a, 'd> = (streams::Egress<'a, 'd, Plan>, crate::Key);
type Prepared<'a, 'd, S> =
    Result<(streams::Writer<'a, 'd, Plan, true>, S), (streams::Writer<'a, 'd, Plan>, conn::Error)>;

pub(in crate::server) struct Encoder<
    'head,
    'd,
    W,
    M,
    A,
    C,
    R: PolicyOf,
    const FRESH: bool = false,
    const METHOD: u8 = { u8::MAX },
> {
    native: W,
    target: &'head mut Head<'d>,
    id: Option<request::Id<'d>>,
    storage: A,
    stamp: Option<R::Stamp>,
    mode: PhantomData<(M, C)>,
}

impl<'head, 'd, W, M, A, C, R: PolicyOf, const FRESH: bool, const METHOD: u8>
    Encoder<'head, 'd, W, M, A, C, R, FRESH, METHOD>
{
    pub(in crate::server) fn new(
        native: W,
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

impl<'connection, 'd, M, A, C, R, const FRESH: bool, const METHOD: u8>
    Encoder<'_, 'd, Native<'connection, 'd>, M, A, C, R, FRESH, METHOD>
where
    C: Copy,
    R: PolicyOf,
    M: life::Mode<C, crate::Key>,
{
    fn writer(
        native: Native<'connection, 'd>,
        status: Code,
    ) -> Result<(streams::Writer<'connection, 'd, Plan>, Option<Method>), conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        let writer = streams::Writer::new(native.0, native.1)?;
        let method = match METHOD {
            code if code == Method::Other as u8 => Some(Method::Other),
            code if code == Method::Head as u8 => Some(Method::Head),
            code if code == Method::Connect as u8 => Some(Method::Connect),
            _ => writer.method(),
        };
        Ok((writer, method))
    }

    fn prepare<S, H, V>(
        native: streams::Writer<'connection, 'd, Plan>,
        target: &mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
        fields: H,
        value: V,
        source: Option<S>,
    ) -> Prepared<'connection, 'd, A::Owner>
    where
        H: field::Source,
        V: Body<'d, Infallible>,
        A: StreamSlot<S>,
    {
        let boundary = if value.is_empty() && source.is_none() {
            Boundary::End
        } else {
            Boundary::More
        };
        let native = native.prepare::<true, _>(fields, boundary)?;
        if source.is_some() {
            target.state = State::Streaming;
        }
        let value = match <V as Body<'d, Infallible>>::try_prepare(value) {
            Ok(value) => value,
            Err(error) => return Err((native.discard(), conn::Error::Response(error))),
        };
        if let Err(error) = <V as Body<'d, Infallible>>::store::<false, S, Self>(value, target, id)
        {
            return Err((native.discard(), error));
        }
        Ok((native, storage.insert(source)))
    }

    fn encode<const EXACT: bool, S>(
        self,
        status: Code,
        fields: impl field::Source,
        body: impl encoded::Source<EXACT>,
    ) -> Result<Prepared<'connection, 'd, A::Owner>, conn::Error>
    where
        A: StreamSlot<S>,
    {
        let storage = self.storage;
        let key = self.native.1;
        let (native, method) = Self::writer(self.native, status)?;
        let Some(method) = method else {
            return Ok(Err((native, conn::Error::InactiveStream(key))));
        };
        if !Content::new(method, status.as_u16()).allows_data() {
            return Ok(Self::prepare(
                native,
                self.target,
                self.id,
                storage,
                fields,
                fixed::Body::new(&[]),
                None::<S>,
            ));
        }
        use encoded::Prepared as _;

        let body = match body.try_prepare() {
            Ok(prepared) => prepared,
            Err(error) => return Ok(Err((native, conn::Error::Size(error.discard().into())))),
        };
        let limit = body.limit();
        if let Some(grant) = self.target.pending.try_inline(limit) {
            let built = grant.body(|row| {
                if FRESH && EXACT && !M::ENABLED && limit != 0 {
                    return encode::inline(native, fields, body, row);
                }
                let written = match encode::write::<EXACT>(body, row) {
                    Ok(written) => written,
                    Err(error) => return Err((native, error)),
                };
                let boundary = if written == 0 {
                    Boundary::End
                } else {
                    Boundary::More
                };
                native.prepare::<true, _>(fields, boundary)
            });
            return Ok(match built {
                Ok(native) => Ok((native, storage.insert(None))),
                Err(error) => Err(error),
            });
        }
        let direct = u16::try_from(limit).ok().and_then(NonZero::new);
        let (native, body) = match direct {
            Some(length) if FRESH && !M::ENABLED => {
                match encode::direct::<EXACT, _, _, _>(native, &fields, length, body) {
                    Ok(Ok(native)) => return Ok(Ok((native, storage.insert(None)))),
                    Ok(Err(rejected)) => rejected,
                    Err(error) => return Ok(Err(error)),
                }
            }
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
            Ok(body) => self.target.pending = response::Pending::single(body.into()),
            Err(empty) => drop(empty),
        }
        Ok(Ok((native, storage.insert(None))))
    }
}

impl<
    'connection,
    'response,
    'd: 'response,
    M,
    A,
    C,
    R,
    S,
    Kind,
    const FRESH: bool,
    const METHOD: u8,
> dispatch::Transaction<'response, 'd, S, Infallible, Kind>
    for Encoder<'_, 'd, Native<'connection, 'd>, M, A, C, R, FRESH, METHOD>
where
    C: Copy,
    R: PolicyOf,
    M: life::Mode<C, crate::Key>,
    A: StreamSlot<S>,
{
    type Done = Result<Prepared<'connection, 'd, A::Owner>, conn::Error>;

    const RESIDENT: bool = true;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        V: Body<'d, Infallible>,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: V,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp);
        let storage = self.storage;
        let key = self.native.1;
        let (native, method) = Self::writer(self.native, status)?;
        let Some(method) = method else {
            return Ok(Err((native, conn::Error::InactiveStream(key))));
        };
        let (target, id, empty) = (self.target, self.id, fixed::Body::new(&[]));
        Ok(if Content::new(method, status.as_u16()).allows_data() {
            Self::prepare(native, target, id, storage, fields, body, None::<S>)
        } else {
            Self::prepare(native, target, id, storage, fields, empty, None::<S>)
        })
    }

    fn sized_static<
        'body: 'd,
        Status: status::Source,
        H: field::Source<headers::Application>,
        const N: usize,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp);
        let storage = self.storage;
        let key = self.native.1;
        let (native, method) = Self::writer(self.native, status)?;
        let Some(method) = method else {
            return Ok(Err((native, conn::Error::InactiveStream(key))));
        };
        let (length, body) = Content::new(method, status.as_u16()).sized_static(status, body);
        Ok(Self::prepare(
            native,
            self.target,
            self.id,
            storage,
            (fields, length),
            body,
            None::<S>,
        ))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp);
        self.encode::<EXACT, S>(status, fields, body)
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: dispatch::Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields, self.stamp);
        let storage = self.storage;
        let key = self.native.1;
        let (native, method) = Self::writer(self.native, status)?;
        let Some(method) = method else {
            return Ok(Err((native, conn::Error::InactiveStream(key))));
        };
        let content = Content::new(method, status.as_u16());
        let mut digits = NumBuffer::new();
        let length = Length::new(
            content.length::<S, Kind>(status, source.as_ref()),
            &mut digits,
        );
        let stream = if content.allows_data() { source } else { None };
        Ok(Self::prepare(
            native,
            self.target,
            self.id,
            storage,
            (fields, length),
            fixed::Body::new(&[]),
            stream,
        ))
    }

    fn resident<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: Chunk<'d>,
    ) -> Self::Done
    where
        S: From<Chunk<'d>> + dispatch::Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields, self.stamp);
        let storage = self.storage;
        let key = self.native.1;
        let (native, method) = Self::writer(self.native, status)?;
        let Some(method) = method else {
            return Ok(Err((native, conn::Error::InactiveStream(key))));
        };
        let content = Content::new(method, status.as_u16());
        let known = content.is_counted::<S, Kind>(status);
        let mut digits = NumBuffer::new();
        let length = Length::new(known.then_some(body.owner().len() as u64), &mut digits);
        let (target, id, fields) = (self.target, self.id, (fields, length));
        Ok(if content.allows_data() {
            let body = segments::raw::Data::from(body.into_owner());
            Self::prepare(native, target, id, storage, fields, body, None::<S>)
        } else {
            let empty = fixed::Body::new(&[]);
            Self::prepare(native, target, id, storage, fields, empty, None::<S>)
        })
    }
}

impl<'place, 'd: 'place, W, M, A, C: Copy, R: PolicyOf, S, const FRESH: bool, const METHOD: u8>
    Destination<'place, 'd, S, Infallible> for Encoder<'_, 'd, W, M, A, C, R, FRESH, METHOD>
where
    M: life::Mode<C, crate::Key>,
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
        if M::ENABLED {
            head.linked = hold::Charge::default();
        }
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
        } else if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending = response::Pending::single(body.into());
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            head.linked = if INPUT {
                *body.write_charge(&mut MaybeUninit::uninit())
            } else {
                hold::Charge::default()
            };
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
