use crate::{
    Counted,
    session::Admitted,
    wire::{
        output::{Encoder, Error, Grant, Written, compress, copied},
        response::{self, Writer, framing},
    },
};
use dope::net::link::egress::data;
use o3::buffer::{segments, storage, write::Digits};
use sark_core::http::{
    field,
    owner::evidence,
    payload::{
        compress::Compression,
        fixed,
        response::{
            Body, Content, Destination,
            dispatch::{self, chunk::Chunk, route::PolicyOf},
            encoded,
            headers::Application,
            status,
        },
    },
};
use sark_core::life::response::{Capture, Record};
use sark_core::manifold::task::StreamSlot;

pub(super) mod encoder;
pub(super) mod head;
use head::{compressed, written};

type Target<'e, 'd, N, C, E, A, R, const POLLED: bool, const ROOM: usize> =
    Encoder<'e, 'd, Admitted<N, ROOM>, C, E, A, R, POLLED>;

impl<
    'e,
    'req,
    'd: 'req,
    N,
    P,
    C,
    E,
    A,
    S,
    Kind,
    Key,
    Member,
    R,
    const POLLED: bool,
    const ROOM: usize,
> dispatch::Transaction<'req, 'd, S, (), Kind> for Target<'e, 'd, N, C, E, A, R, POLLED, ROOM>
where
    N: Grant<Body = crate::Content<'d, P>>,
    P: data::Payload<'d>,
    C: Compression,
    R: PolicyOf,
    E: Capture<dispatch::Sync>,
    S: dispatch::Extent<Kind>,
    A: StreamSlot<Counted<S, Kind>, Owner = Option<(Key, Member)>>,
{
    type Done = <Self as Destination<'e, 'd, Counted<S, Kind>>>::Stored;

    const RESIDENT: bool = true;

    fn resident<Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        body: Chunk<'d>,
    ) -> Self::Done
    where
        S: From<Chunk<'d>> + dispatch::Source<Kind>,
    {
        let code = Status::code(status);
        if self.gzip.is_some()
            || S::remaining(&mut S::Count::default()).is_none()
            || !matches!(self.date.content(code), Ok(Content::Allowed))
        {
            return self.stream::<Status>(status, fields, Some(S::from(body)));
        }
        let length = Some(body.owner().len() as u64);
        let mut out = Writer::exact(self.native.0.header());
        match self.date.stream(&mut out, code, &fields, length, false) {
            Ok(()) => <Self as Destination<'e, 'd, Counted<S, Kind>>>::retained::<false>(
                (self.native.0, self.capture),
                segments::raw::Data::from(body.into_owner()),
            ),
            Err(error) => Written::Rejected(self.native.0, error.into()),
        }
    }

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
        let code = Status::code(status);
        match self.omit(code, &fields) {
            Ok(None) => self.resident::<_, Counted<S, Kind>, _, _, _>(code, &fields, body),
            Ok(Some(end)) => Written::Inline(self.native.0, end),
            Err(error) => Written::Rejected(self.native.0, error.into()),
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
        let code = Status::code(status);
        match self.omit(code, &fields) {
            Ok(None) => {}
            Ok(Some(end)) => return Written::Inline(self.native.0, end),
            Err(error) => return Written::Rejected(self.native.0, error.into()),
        }
        if self.gzip.is_some() && self.date.is_required() {
            return self.resident::<_, Counted<S, Kind>, _, _, _>(code, &fields, body);
        }
        let mut out = Writer::exact(self.native.0.header());
        match self.date.fixed(&mut out, code, &fields, body.len()) {
            Ok(()) => Written::Fixed(self.native.0, body),
            Err(error) => Written::Rejected(self.native.0, error.into()),
        }
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        use encoded::Prepared as _;

        let error = 'write: {
            let code = Status::code(status);
            match self.omit(code, &fields) {
                Ok(None) => {}
                Ok(Some(end)) => return Written::Inline(self.native.0, end),
                Err(error) => break 'write error,
            }
            if EXACT {
                return self.write_exact::<EXACT, _, _, _>(code, &fields, body);
            }
            let body = match body.try_prepare() {
                Ok(prepared) => prepared,
                Err(error) => break 'write Error::Size(error.discard().into()),
            };
            let limit = body.limit();
            let (head, count) =
                match framing::Padded::plan::<R, _>(self.date.response, code, &fields) {
                    Ok(plan) => plan,
                    Err(error) => break 'write Error::Wire(error),
                };
            let Some(total) = head.checked_add(limit) else {
                break 'write Error::Wire(response::Error::PlanOverflow {
                    current: head,
                    added: limit,
                });
            };
            let mut out = self.native.0.header();
            let Ok(mut frame) = out.try_stage(total).and_then(|stage| stage.try_split(head)) else {
                let body = match body.build_bound(limit) {
                    Ok(body) => body,
                    Err(error) => break 'write Error::Build(error),
                };
                let body = if body.is_empty() {
                    drop(body);
                    storage::Owned::default()
                } else {
                    body
                };
                return self.resident::<_, Counted<S, Kind>, _, _, _>(code, &fields, body);
            };
            let mut payload = frame.body();
            if let Err(error) = body.write_to(&mut payload) {
                break 'write Error::Build(storage::BuildError::Build(error));
            }
            let len = payload.len();
            if let Some(gzip) = self.gzip.as_deref_mut()
                && (const { R::POLICY.is_required() } || count == 0)
            {
                let required = self.date.is_required();
                match compress(gzip, payload.as_ref(), required) {
                    Ok(None) => {}
                    Err(error) => break 'write error,
                    Ok(Some(zipped)) => {
                        let length = framing::Length::bounded(zipped.wire_len());
                        let mut out = Writer::exact(out);
                        if let Err(error) = self.date.gzip(&mut out, code, &fields, &length) {
                            break 'write error;
                        }
                        let body = compressed::<POLLED>(&mut out, self.capture, zipped, len);
                        return written(out.reborrow().len(), self.native.0, body);
                    }
                }
            }
            let encoded = if let Some(count) = head::grouped(
                &self.date,
                code,
                &fields,
                &Digits::padded(len),
                &[],
                &mut frame.head(),
            ) {
                count != 0
            } else {
                match self.date.framed(
                    &mut Writer::exact(frame.head()),
                    code,
                    &fields,
                    framing::Padded(len),
                ) {
                    Ok(encoded) => encoded,
                    Err(error) => break 'write Error::Wire(error),
                }
            };
            if let Err(error) = frame.try_commit() {
                let (required, actual) = error.into_parts();
                break 'write Error::Wire(response::Error::HeadLength {
                    expected: required.get(),
                    actual,
                });
            }
            if let Err(error) = self.date.identity(encoded) {
                break 'write error;
            }
            copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
            let end = out.len();
            return Written::Inline(self.native.0, end);
        };
        Written::Rejected(self.native.0, error.into())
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
            Err(error) => return Written::Rejected(self.native.0, error.into()),
        };
        let length = content.length::<S, Kind>(code, source.as_ref());
        let declined =
            code == status::Code::NOT_ACCEPTABLE && source.is_none() && length == Some(0);
        let source = if content == Content::Allowed {
            source
        } else {
            None
        };
        let mut out = Writer::exact(self.native.0.header());
        let head = if source.is_some()
            || content == Content::Suppressed && length.is_some() && !declined
        {
            self.date
                .stream(&mut out, code, &fields, length, self.gzip.is_some())
        } else {
            let frame = if declined {
                framing::Empty::Zero
            } else {
                framing::Empty::omission(content).unwrap_or(framing::Empty::Zero)
            };
            self.date
                .framed::<_, _, ()>(&mut out, code, &fields, frame)
                .map_err(Error::Wire)
        };
        if let Err(error) = head {
            return Written::Rejected(self.native.0, error.into());
        }
        let source = source.map(|stream| {
            let mut count = S::Count::default();
            if let Some(left) = S::remaining(&mut count) {
                *left = length.unwrap_or_default();
            }
            (stream, count)
        });
        match self.stream.insert(source) {
            Some(member) => Written::Stream(self.native.0, member),
            None => {
                let end = out.reborrow().len();
                Written::Inline(self.native.0, end)
            }
        }
    }
}

impl<'place, 'e, 'd, N, P, C, E, A, S, Key, Member, R, const POLLED: bool, const ROOM: usize>
    Destination<'place, 'd, S, ()> for Target<'e, 'd, N, C, E, A, R, POLLED, ROOM>
where
    N: Grant<Body = crate::Content<'d, P>>,
    P: data::Payload<'d>,
    C: Compression,
    E: Capture<dispatch::Sync>,
    A: StreamSlot<S, Owner = Option<(Key, Member)>>,
    R: PolicyOf,
{
    type Place = (N, &'e mut E);
    type Stored = Written<'d, (Key, Member), N>;

    fn empty((mut native, _): Self::Place) -> Self::Stored {
        let end = native.header().len();
        Written::Inline(native, end)
    }

    fn owned((native, _): Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        native.stage(body)
    }

    fn allocated(
        (native, _): Self::Place,
        body: storage::NonEmpty<storage::Owned>,
    ) -> Self::Stored {
        native.stage(body)
    }

    fn shared<const COPIED: bool>(
        (native, capture): Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored {
        if !POLLED
            && COPIED
            && let Some(record) = capture.record()
        {
            *record = Record::Copied(evidence::Copy::borrowed(body.len().get()));
        }
        native.stage(body)
    }

    fn retained<const INPUT: bool>(
        (native, capture): Self::Place,
        body: segments::raw::Data<'d>,
    ) -> Self::Stored {
        if !POLLED
            && INPUT
            && let Some(record) = capture.record()
        {
            *record = Record::Linked;
        }
        native.stage(body)
    }

    fn fixed<const DEFERRED: bool>(
        (native, _): Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        let body = body.into_storage();
        if DEFERRED {
            Written::Fixed(native, fixed::Body::new(body))
        } else {
            native.stage(body)
        }
    }
}
