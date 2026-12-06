use crate::{
    Counted,
    wire::{
        Failure,
        response::{self, Writer, framing},
    },
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::{exec, reserve},
        listener::conn::write::{self, HEADER_CAPACITY},
        wire,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{resident::bound, storage},
    mem::slot,
};
use sark_core::{
    life::response::{Capture, Record},
    manifold::{self, task::response::StreamSlot},
};
use sark_http::{
    field,
    owner::evidence,
    payload::{
        compress::{Compression, Gzip},
        fixed,
        response::{
            Body, Content, Destination, Encode, dispatch, encoded, headers::Application, status,
        },
    },
};

mod encoder;
mod error;
mod headers;
mod mode;
pub use encoder::Encoder;
pub use error::Error;
pub use headers::Headers;
pub use mode::Mode;

fn external(base: usize, len: usize, body: impl Encode) -> Result<storage::Exact, Error> {
    use sark_http::payload::response::Encoded;

    if base.checked_add(len).is_none() {
        return Err(Error::Overflow { base, added: len });
    }
    Encoded::<true>.build(body, len).map_err(Error::Build)
}

pub(crate) fn copied<const POLLED: bool>(
    capture: &mut impl Capture<dispatch::Sync>,
    read: usize,
    written: usize,
    cause: evidence::Cause,
) {
    if !POLLED && let Some(record) = capture.record() {
        *record = Record::Copied(evidence::Copy {
            read,
            written,
            cause,
        });
    }
}

pub struct Select<const GZIP: bool>;

pub trait Selected {
    type Compression: Compression;
}

impl Selected for Select<false> {
    type Compression = ();
}

impl Selected for Select<true> {
    type Compression = Gzip;
}

type Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G, const FULL: bool = false> = slot::Occupied<
    'out,
    write::raw::Output<
        'a,
        'w,
        'd,
        ID,
        W,
        manifold::Content<'d, P>,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        FULL,
    >,
>;

pub enum Written<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd + 'w,
    P: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    I,
    G: bound::Bound = <M as exec::Mode>::Bound,
> {
    Inline(Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>),
    Fixed(Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, fixed::Body<'d>),
    External(Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G, true>),
    Stream(Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, I),
    Rejected(Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, Failure),
}

impl<
    'e,
    'req,
    'a,
    'w,
    'd: 'req + 'a + 'w,
    ID,
    W,
    P,
    K,
    M,
    G,
    C,
    E,
    A,
    S,
    Kind,
    Key,
    Member,
    const POLLED: bool,
> dispatch::Transaction<'req, 'd, S, (), Kind>
    for Encoder<'e, 'd, Slot<'_, 'a, 'w, 'd, ID, W, P, K, M, G>, C, E, A, POLLED>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    E: Capture<dispatch::Sync>,
    S: dispatch::Extent<Kind>,
    A: StreamSlot<Counted<S, Kind>, Owner = Option<(Key, Member)>>,
{
    type Done = <Self as Destination<'e, 'd, Counted<S, Kind>>>::Stored;

    fn fixed<Status: status::Source, F, B>(
        mut self,
        status: Status::Value,
        fields: F,
        body: B,
    ) -> Self::Done
    where
        F: field::Source<Application>,
        B: Body<'d, ()>,
    {
        match self.omit::<Status>(status, &fields) {
            Ok(false) => self.resident::<Status, _, Counted<S, Kind>, _, _>(status, &fields, body),
            Ok(true) => Written::Inline(self.native),
            Err(error) => Written::Rejected(self.native, error.into()),
        }
    }

    fn statics<'body: 'd, Status: status::Source, F>(
        mut self,
        status: Status::Value,
        fields: F,
        body: fixed::Body<'body>,
    ) -> Self::Done
    where
        F: field::Source<Application>,
    {
        match self.omit::<Status>(status, &fields) {
            Ok(false) => {}
            Ok(true) => return Written::Inline(self.native),
            Err(error) => return Written::Rejected(self.native, error.into()),
        }
        if self.mode.is_required() {
            return self.resident::<Status, _, Counted<S, Kind>, _, _>(status, &fields, body);
        }
        let mut out = Writer::exact(self.native.get_mut().header());
        match self
            .date
            .fixed::<Status>(&mut out, status, &fields, body.len())
        {
            Ok(()) => Written::Fixed(self.native, body),
            Err(error) => Written::Rejected(self.native, error.into()),
        }
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        use sark_http::payload::response::Encoded;

        let error = 'write: {
            match self.omit::<Status>(status, &fields) {
                Ok(false) => {}
                Ok(true) => return Written::Inline(self.native),
                Err(error) => break 'write error,
            }
            let limit = match body.try_limit() {
                Ok(limit) => limit,
                Err(error) => {
                    drop(body);
                    break 'write Error::Size(error.into());
                }
            };
            if EXACT {
                return self.exact::<Status, _>(status, &fields, body, limit);
            }
            let (head, count) = match framing::Padded::plan::<Status>(
                self.date.response,
                status,
                &fields,
                self.date.policy,
                self.date.value,
            ) {
                Ok(plan) => plan,
                Err(error) => break 'write Error::Wire(error),
            };
            let mut out = Writer::exact(self.native.get_mut().header());
            let mut split = match out.try_split(head, limit) {
                Ok(split) => split,
                Err(_) => {
                    if head.checked_add(limit).is_none() {
                        break 'write Error::Wire(response::Error::PlanOverflow {
                            current: head,
                            added: limit,
                        });
                    }
                    let body = match Encoded::<false>.build(body, limit) {
                        Ok(body) => body,
                        Err(error) => break 'write Error::Build(error),
                    };
                    let body = if body.is_empty() {
                        drop(body);
                        storage::Owned::default()
                    } else {
                        body
                    };
                    return self
                        .resident::<Status, _, Counted<S, Kind>, _, _>(status, &fields, body);
                }
            };
            let len = match Encoded::<false>.write(body, split.body()) {
                Ok(len) => len,
                Err(error) => break 'write Error::Build(error),
            };
            if let Mode::Compress { gzip, required } = &mut self.mode
                && (self.date.policy.is_required() || count == 0)
            {
                let required = *required;
                match Mode::encode(&mut **gzip, split.body().into_mut(), required) {
                    Ok(None) => {}
                    Err(error) => break 'write error,
                    Ok(Some(zipped)) => {
                        if let Err(error) =
                            self.date
                                .gzip::<Status, _>(&mut out, status, &fields, zipped.len())
                        {
                            break 'write error;
                        }
                        return Self::compressed(self.native, self.capture, required, zipped, len);
                    }
                }
            }
            if let Err(error) = self.date.padded::<Status>(split, status, &fields, len) {
                break 'write error;
            }
            copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
            return Written::Inline(self.native);
        };
        Written::Rejected(self.native, error.into())
    }

    fn stream<Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: dispatch::Source<Kind>,
    {
        let code = Status::code(status);
        let content = match self.date.content(code) {
            Ok(content) => content,
            Err(error) => return Written::Rejected(self.native, error.into()),
        };
        let length = content.length::<S, Kind>(code, source.as_ref());
        let declined =
            code == status::Code::NOT_ACCEPTABLE && source.is_none() && length == Some(0);
        let source = if content == Content::Allowed {
            source
        } else {
            None
        };
        let mut out = Writer::exact(self.native.get_mut().header());
        let head = if source.is_some()
            || content == Content::Suppressed && length.is_some() && !declined
        {
            self.date
                .stream::<Status>(&mut out, status, &fields, length, &self.mode)
        } else {
            let frame = if declined {
                framing::Empty::Zero
            } else {
                framing::Empty::omission(content).unwrap_or(framing::Empty::Zero)
            };
            self.date
                .framed::<Status, _, _, ()>(&mut out, status, &fields, frame)
                .map_err(Error::Wire)
        };
        if let Err(error) = head {
            return Written::Rejected(self.native, error.into());
        }
        let source = source.map(|stream| {
            let mut count = S::Count::default();
            if let Some(left) = S::remaining(&mut count) {
                *left = length.unwrap_or_default();
            }
            (stream, count)
        });
        match self.stream.insert(source) {
            Some(member) => Written::Stream(self.native, member),
            None => Written::Inline(self.native),
        }
    }
}
