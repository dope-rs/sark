use crate::session::Admitted;
use std::slice;

use crate::{
    Counted,
    wire::{
        output::{self, Encoder, Error, compress, copied, headers::GZIP},
        response::{self, Writer, framing},
    },
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::{egress::exec, setup},
        listener::conn::write,
        wire,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{resident::bound, segments, storage},
    mem::{self, lease},
};
use sark_core::{
    life::response::{Capture, Record},
    manifold::{self, task::response::StreamSlot},
};
use sark_http::payload::response::dispatch::route::PolicyOf;
use sark_http::{
    field,
    owner::evidence,
    payload::{
        compress::Compression,
        fixed,
        response::{
            Body, Content, Destination,
            dispatch::{self, chunk::Chunk},
            encoded,
            headers::Application,
            status,
        },
    },
};

pub(super) mod encoder;
mod head;
use head::{compressed, written};

type Native<'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N> =
    crate::Egress<'turn, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, N, G>;

type Target<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, const ROOM: usize> =
    Admitted<&'out mut Native<'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N>, ROOM>;

type Written<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, I> = output::raw::Written<
    'd,
    I,
    mem::Lease<
        write::raw::Borrowed<'out, Native<'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N>>,
        lease::Open,
    >,
>;

impl<
    'e,
    'req,
    'out,
    'turn,
    'a,
    'w,
    'd: 'req + 'a + 'w,
    ID,
    W,
    P,
    K,
    M,
    G,
    N: setup::Native<'d>,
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
> dispatch::Transaction<'req, 'd, S, (), Kind>
    for Encoder<
        'e,
        'd,
        Target<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, ROOM>,
        C,
        E,
        A,
        R,
        POLLED,
    >
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    R: PolicyOf,
    E: Capture<dispatch::Sync>,
    S: dispatch::Extent<Kind>,
    A: StreamSlot<Counted<S, Kind>, Owner = Option<(Key, Member)>>,
{
    type Done = <Self as Destination<'e, 'd, Counted<S, Kind>>>::Stored;

    const RESIDENT: bool = true;

    fn resident<Status: status::Source>(
        self,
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
            Err(error) => output::raw::Written::Rejected(error.into()),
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
            Ok(false) => self.resident::<_, Counted<S, Kind>, _, _, _>(code, &fields, body),
            Ok(true) => output::raw::Written::Inline,
            Err(error) => output::raw::Written::Rejected(error.into()),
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
            Ok(false) => {}
            Ok(true) => return output::raw::Written::Inline,
            Err(error) => return output::raw::Written::Rejected(error.into()),
        }
        if self.gzip.is_some() && self.date.is_required() {
            return self.resident::<_, Counted<S, Kind>, _, _, _>(code, &fields, body);
        }
        let mut out = Writer::exact(self.native.0.header());
        match self.date.fixed(&mut out, code, &fields, body.len()) {
            Ok(()) => output::raw::Written::Fixed(body),
            Err(error) => output::raw::Written::Rejected(error.into()),
        }
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        use o3::buffer::write::raw::Slice;

        let error = 'write: {
            let code = Status::code(status);
            match self.omit(code, &fields) {
                Ok(false) => {}
                Ok(true) => return output::raw::Written::Inline,
                Err(error) => break 'write error,
            }
            if EXACT {
                return self.write_exact::<EXACT, _, _, _>(code, &fields, body);
            }
            use encoded::raw::Prepared as _;

            let body = match body.try_prepare() {
                Ok(prepared) => prepared,
                Err(error) => break 'write Error::Size(error.discard().into()),
            };
            let limit = body.limit();
            let (head, count, group) =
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
            // SAFETY: only a complete head and initialized body advance the count.
            let (used, spare) = unsafe { out.spare_parts() };
            let Some(admitted) = spare.get_mut(..total) else {
                // SAFETY: this is the original limit of the unchanged preparation.
                let body = match unsafe { body.build_bound(limit) } {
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
            // SAFETY: the admitted total covers the entire head and the disjoint body limit.
            let body_out = unsafe { admitted.get_unchecked_mut(head..) };
            // SAFETY: this target covers the same preparation's admitted limit.
            let len = match unsafe { body.write_ref(body_out) } {
                Some(len) => {
                    drop(body);
                    len
                }
                // SAFETY: the same preparation still owns its admitted target.
                None => match unsafe { body.write_bound(body_out) } {
                    Ok(len) => len,
                    Err(error) => break 'write Error::Build(error),
                },
            };
            if let Some(gzip) = self.gzip.as_deref_mut()
                && (const { R::POLICY.is_required() } || count == 0)
            {
                let required = self.date.is_required();
                // SAFETY: the preparation initialized the returned prefix in this target.
                let bytes = unsafe { slice::from_raw_parts(body_out.as_ptr().cast(), len) };
                match compress(gzip, bytes, required) {
                    Ok(None) => {}
                    Err(error) => break 'write error,
                    Ok(Some(zipped)) => {
                        let length = framing::Length::bounded(zipped.wire_len());
                        let width = if let Some(group) = group {
                            let fields = group.wire();
                            // SAFETY: the exact length fits the padded width and the only
                            // growth is the gzip field. Otherwise the renderer checks spare.
                            unsafe {
                                if limit >= GZIP.len() {
                                    head::declared::<_, true, true, false>(
                                        &self.date, code, fields, &length, 0, admitted,
                                    )
                                } else {
                                    head::declared::<_, true, false, false>(
                                        &self.date, code, fields, &length, 0, spare,
                                    )
                                }
                            }
                        } else {
                            None
                        };
                        if let Some((width, _)) = width {
                            *used += width;
                            if count != 0 {
                                break 'write Error::Encoding { actual: count + 1 };
                            }
                        } else if let Err(error) = self.date.gzip(
                            &mut Writer::exact(out.reborrow()),
                            code,
                            &fields,
                            &length,
                        ) {
                            break 'write error;
                        }
                        let mut out = Writer::exact(out);
                        let body = compressed::<POLLED>(&mut out, self.capture, zipped, len);
                        return written(self.native.0, body);
                    }
                }
            }
            // SAFETY: the original admission includes the padded head.
            let head_out = unsafe { admitted.get_unchecked_mut(..head) };
            let padded = framing::Padded(len);
            let encoded = if let Some(group) = group {
                // SAFETY: the padded plan and renderer use the same field and wire widths.
                unsafe { head::write_padded(&self.date, code, group.wire(), padded, head_out) };
                count != 0
            } else {
                let mut target = Slice::uninit(head_out);
                let encoded = match self.date.framed::<_, _, bool>(
                    &mut Writer::exact(target.reborrow()),
                    code,
                    &fields,
                    padded,
                ) {
                    Ok(encoded) => encoded,
                    Err(error) => break 'write Error::Wire(error),
                };
                let actual = target.len();
                if actual != head {
                    break 'write Error::Wire(response::Error::HeadLength {
                        expected: head,
                        actual,
                    });
                }
                encoded
            };
            *used += head + len;
            if let Err(error) = self.date.identity(encoded) {
                break 'write error;
            }
            copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
            return output::raw::Written::Inline;
        };
        output::raw::Written::Rejected(error.into())
    }

    fn stream<Status: status::Source>(
        self,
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
            Err(error) => return output::raw::Written::Rejected(error.into()),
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
            return output::raw::Written::Rejected(error.into());
        }
        let source = source.map(|stream| {
            let mut count = S::Count::default();
            if let Some(left) = S::remaining(&mut count) {
                *left = length.unwrap_or_default();
            }
            (stream, count)
        });
        match self.stream.insert(source) {
            Some(member) => output::raw::Written::Stream(member),
            None => output::raw::Written::Inline,
        }
    }
}

impl<
    'place,
    'e,
    'out,
    'turn,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    P,
    K,
    M,
    G,
    N: setup::Native<'d>,
    C,
    E,
    A,
    S,
    Key,
    Member,
    R,
    const POLLED: bool,
    const ROOM: usize,
> Destination<'place, 'd, S, ()>
    for Encoder<
        'e,
        'd,
        Target<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, ROOM>,
        C,
        E,
        A,
        R,
        POLLED,
    >
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    E: Capture<dispatch::Sync>,
    A: StreamSlot<S, Owner = Option<(Key, Member)>>,
    R: PolicyOf,
{
    type Place = (
        &'out mut Native<'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N>,
        &'e mut E,
    );
    type Stored = Written<'out, 'turn, 'a, 'w, 'd, ID, W, P, K, M, G, N, (Key, Member)>;

    fn empty(_: Self::Place) -> Self::Stored {
        output::raw::Written::Inline
    }

    fn owned((native, _): Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        output::raw::Written::External(native.stage_body(body))
    }

    fn allocated(
        (native, _): Self::Place,
        body: storage::NonEmpty<storage::Owned>,
    ) -> Self::Stored {
        output::raw::Written::External(native.stage_body(body))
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
        output::raw::Written::External(native.stage_body(body))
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
        output::raw::Written::External(native.stage_body(body))
    }

    fn fixed<const DEFERRED: bool>(
        (native, _): Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        let body = fixed::Body::new(body.into_storage());
        if DEFERRED {
            output::raw::Written::Fixed(body)
        } else {
            output::raw::Written::External(native.stage_body(body))
        }
    }
}
