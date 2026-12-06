use crate::block::Plan;
use crate::{
    conn::{self, machine::streams},
    server::response::{self, Head},
    stream,
};
use o3::buffer::{hold, segments, storage, write};
use sark_core::{
    life,
    manifold::{
        stream::Boundary,
        task::response::{State, StreamSlot},
    },
};
use sark_http::{
    field,
    payload::{
        fixed, owned,
        response::{
            Body, Content, Destination, Encoded, dispatch, encoded, exact, headers,
            status::{self, Code},
        },
    },
    request,
};
use std::{convert::Infallible, fmt::NumBuffer, marker::PhantomData};

type Native<'a, 'd> = (streams::Egress<'a, 'd, Plan>, stream::Key);
type Prepared<'a, 'd, S> =
    Result<(streams::Writer<'a, 'd, Plan, true>, S), (streams::Writer<'a, 'd, Plan>, conn::Error)>;

#[doc(hidden)]
pub struct Encoder<'head, 'd, W, M, A, C, const READY: bool = false, const FRESH: bool = false> {
    native: W,
    target: &'head mut Head<'d>,
    id: Option<request::Id<'d>>,
    storage: A,
    mode: PhantomData<(M, C)>,
}

impl<'head, 'd, W, M, A, C, const READY: bool, const FRESH: bool>
    Encoder<'head, 'd, W, M, A, C, READY, FRESH>
{
    /// # Safety
    /// The original native head has initialized Empty pending storage.
    /// READY preserves the same connection's prior idle-header admission.
    pub unsafe fn new(
        native: W,
        target: &'head mut Head<'d>,
        id: Option<request::Id<'d>>,
        storage: A,
    ) -> Self {
        Self {
            native,
            target,
            id,
            storage,
            mode: PhantomData,
        }
    }
}

impl<'connection, 'd, M, A, C, const READY: bool, const FRESH: bool>
    Encoder<'_, 'd, Native<'connection, 'd>, M, A, C, READY, FRESH>
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
{
    fn writer(
        native: Native<'connection, 'd>,
        status: Code,
    ) -> Result<streams::Writer<'connection, 'd, Plan>, conn::Error> {
        if status.is_info() {
            return Err(conn::Error::Informational(status));
        }
        if READY {
            streams::Writer::new(native.0, native.1)
        } else {
            native.try_into()
        }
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

    fn encode<const EXACT: bool, const DECLARED: bool, S>(
        self,
        status: Code,
        fields: impl field::Source,
        body: impl encoded::Source<EXACT>,
    ) -> Result<Prepared<'connection, 'd, A::Owner>, conn::Error>
    where
        A: StreamSlot<S>,
    {
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let (method, state) = match native.request() {
            Ok(request) => request,
            Err(error) => return Ok(Err((native, error))),
        };
        match Content::new(method, status.as_u16()) {
            Content::Forbidden | Content::Suppressed | Content::Empty => {
                return Ok(Self::prepare(
                    native,
                    target,
                    id,
                    storage,
                    fields,
                    fixed::Body::new(&[]),
                    None::<S>,
                ));
            }
            Content::Allowed | Content::Tunnel => {}
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Ok(Err((native, conn::Error::Size(error.into()))));
            }
        };
        'inline: {
            let bytes = unsafe { target.pending.spare() };
            let Some(row) = bytes.get_mut(..limit) else {
                break 'inline;
            };
            let built = if FRESH && DECLARED && !M::ENABLED && limit != 0 {
                streams::raw::inline(native, state, fields, body, row)
            } else {
                let written = match Encoded::<EXACT>.write(body, write::raw::Slice::uninit(row)) {
                    Ok(written) => written,
                    Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
                };
                let boundary = if written == 0 {
                    Boundary::End
                } else {
                    Boundary::More
                };
                native
                    .prepare::<true, _>(fields, boundary)
                    .map(|writer| (writer, written))
            };
            let (native, extent) = match built {
                Ok(stored) => stored,
                Err(error) => return Ok(Err(error)),
            };
            unsafe { target.pending.commit(extent) };
            return Ok(Ok((native, storage.insert(None))));
        }
        let body = if EXACT {
            match Encoded::<true>.build(body, limit) {
                Ok(body) => body.into_shared(),
                Err(error) => return Ok(Err((native, conn::Error::Build(error)))),
            }
        } else {
            match Encoded::<false>.build(body, limit) {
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
            Ok(body) => target.pending = response::raw::Pending::single(body.into()),
            Err(empty) => drop(empty),
        }
        Ok(Ok((native, storage.insert(None))))
    }
}

impl<'connection, 'response, 'd: 'response, M, A, C, S, Kind, const READY: bool, const FRESH: bool>
    dispatch::Transaction<'response, 'd, S, Infallible, Kind>
    for Encoder<'_, 'd, Native<'connection, 'd>, M, A, C, READY, FRESH>
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    A: StreamSlot<S>,
{
    type Done = Result<Prepared<'connection, 'd, A::Owner>, conn::Error>;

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
        let (status, fields) = Status::fields(status, fields);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        match native
            .request()
            .map(|(method, _state)| Content::new(method, status.as_u16()))
        {
            Ok(Content::Forbidden | Content::Suppressed | Content::Empty) => Ok(Self::prepare(
                native,
                target,
                id,
                storage,
                fields,
                fixed::Body::new(&[]),
                None::<S>,
            )),
            Ok(Content::Allowed | Content::Tunnel) => Ok(Self::prepare(
                native, target, id, storage, fields, body, None::<S>,
            )),
            Err(error) => Ok(Err((native, error))),
        }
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
        let (status, fields) = Status::fields(status, fields);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let length = field::Entry::fixed_len::<N>();
        let (length, bytes): (_, &[u8]) = match native
            .request()
            .map(|(method, _state)| Content::new(method, status.as_u16()))
        {
            Ok(Content::Allowed) => (Some(length), body),
            Ok(Content::Suppressed) => ((status != Code::RESET_CONTENT).then_some(length), &[]),
            Ok(Content::Forbidden | Content::Empty) => (None, &[]),
            Ok(Content::Tunnel) => (None, body),
            Err(error) => return Ok(Err((native, error))),
        };
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            (fields, length),
            fixed::Body::new(bytes),
            None::<S>,
        ))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields);
        self.encode::<EXACT, false, S>(status, fields, body)
    }

    fn exact<R: exact::Reply>(self, value: R) -> Self::Done {
        let (status, fields, body) = value.into_parts();
        let (status, fields) = <R::Status as status::Source>::fields(status, fields);
        self.encode::<true, true, S>(status, fields, body)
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
        let (status, fields) = Status::fields(status, fields);
        let Self {
            native,
            target,
            id,
            storage,
            ..
        } = self;
        let mut native = Self::writer(native, status)?;
        let content = match native.request() {
            Ok((method, _state)) => Content::new(method, status.as_u16()),
            Err(error) => return Ok(Err((native, error))),
        };
        let mut digits = NumBuffer::new();
        let length = content
            .length::<S, Kind>(status, source.as_ref())
            .map(|length| field::Entry::length(length, &mut digits));
        let stream = match content {
            Content::Allowed | Content::Tunnel => source,
            Content::Forbidden | Content::Suppressed | Content::Empty => None,
        };
        Ok(Self::prepare(
            native,
            target,
            id,
            storage,
            (fields, length),
            fixed::Body::new(&[]),
            stream,
        ))
    }
}

impl<'place, 'd: 'place, W, M, A, C: Copy, S, const READY: bool, const FRESH: bool>
    Destination<'place, 'd, S, Infallible> for Encoder<'_, 'd, W, M, A, C, READY, FRESH>
where
    M: life::Mode<C, stream::Key>,
{
    type Place = &'place mut Head<'d>;
    type Stored = Result<(), conn::Error>;

    fn empty(_: Self::Place) -> Self::Stored {
        Ok(())
    }

    fn owned(head: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        let body = storage::NonEmpty::<storage::Shared>::try_from(body)
            .map_err(storage::AllocError::Exhausted)
            .map_err(owned::Error::Storage)
            .map_err(conn::Error::Response)?;
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }

    fn allocated(head: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored {
        if M::ENABLED {
            head.linked = hold::Charge::default();
        }
        head.pending =
            response::raw::Pending::single(storage::NonEmpty::<storage::Shared>::from(body).into());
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
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }

    fn retained<const INPUT: bool>(
        head: Self::Place,
        body: segments::raw::Data<'d, (), Infallible>,
    ) -> Self::Stored {
        if M::ENABLED {
            head.linked = if INPUT {
                body.charge()
            } else {
                hold::Charge::default()
            };
        }
        head.pending = response::raw::Pending::Retained(body);
        Ok(())
    }

    fn fixed<const DEFERRED: bool>(
        head: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        head.pending = response::raw::Pending::single(body.into());
        Ok(())
    }
}
