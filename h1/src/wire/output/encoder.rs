use crate::wire::output::{Error, Headers, Mode, Slot, Written};
use crate::wire::response::{Writer, framing::Empty};
use dope::{
    core::driver::route::Identity,
    manifold::network::{conn::egress::exec, listener::conn::write, wire},
    net::link::egress::data,
};
use o3::buffer::{resident::bound, segments, storage, write::Sink as _};
use sark_core::{
    life::response::{Capture, Record},
    manifold::task::response::StreamSlot,
};
use sark_http::{
    field,
    owner::evidence,
    payload::{
        compress::{self, Compression},
        fixed,
        response::{Body, Destination, Encode, dispatch, encoded, headers::Application, status},
    },
    request::Id,
};
use std::ops::ControlFlow;

pub struct Encoder<'e, 'd, N, C: Compression, E, A, const POLLED: bool> {
    pub native: N,
    pub date: Headers<'e>,
    pub mode: Mode<'e, C>,
    pub id: Option<Id<'d>>,
    pub capture: &'e mut E,
    pub stream: A,
}

impl<'e, 'out, 'a, 'w, 'd: 'a + 'w, ID, W, P, K, M, G, C, E, A, const POLLED: bool>
    Encoder<'e, 'd, Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, C, E, A, POLLED>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    E: Capture<dispatch::Sync>,
{
    pub(super) fn omit<Status: status::Source>(
        &mut self,
        status: Status::Value,
        fields: &impl field::Source<Application>,
    ) -> Result<bool, Error> {
        let Some(frame) = Empty::omission(self.date.content(Status::code(status))?) else {
            return Ok(false);
        };
        self.date.framed::<Status, _, _, ()>(
            &mut Writer::exact(self.native.get_mut().header()),
            status,
            fields,
            frame,
        )?;
        Ok(true)
    }

    pub(super) fn compressed<I>(
        mut native: Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>,
        capture: &mut E,
        required: bool,
        zipped: compress::Frozen,
        read: usize,
    ) -> Written<
        'd,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G, true>,
        I,
    > {
        super::copied::<POLLED>(capture, read, zipped.len(), evidence::Cause::Compressed);
        if required
            && native
                .get_mut()
                .header()
                .write_slice(zipped.as_ref())
                .is_ok()
        {
            return Written::Inline(native);
        }
        Written::External(write::raw::Output::stage(native, zipped))
    }

    pub(super) fn resident<Status, B, S, Key, Member>(
        mut self,
        status: Status::Value,
        fields: &impl field::Source<Application>,
        body: B,
    ) -> <Self as Destination<'e, 'd, S>>::Stored
    where
        Status: status::Source,
        B: Body<'d, ()>,
        A: StreamSlot<S, Owner = Option<(Key, Member)>>,
    {
        let mut out = Writer::exact(self.native.get_mut().header());
        let error = 'write: {
            match &mut self.mode {
                Mode::Plain => {
                    let encoded = match self.date.head::<Status, _, bool>(
                        &mut out,
                        status,
                        fields,
                        body.len(),
                    ) {
                        Ok(encoded) => encoded,
                        Err(error) => break 'write Error::Wire(error),
                    };
                    if B::INLINE
                        && let Some(raw) = body.as_slice()
                    {
                        let head = out.len();
                        if head.checked_add(raw.len()).is_none() {
                            break 'write Error::Overflow {
                                base: head,
                                added: raw.len(),
                            };
                        }
                        if out.reborrow().write_slice(raw).is_ok() {
                            if let Err(error) = self.date.identity(encoded) {
                                break 'write error;
                            }
                            super::copied::<POLLED>(
                                self.capture,
                                raw.len(),
                                raw.len(),
                                evidence::Cause::Inline,
                            );
                            return Written::Inline(self.native);
                        }
                    }
                    let body = match body.try_prepare() {
                        Ok(body) => body,
                        Err(error) => break 'write Error::Owner(error),
                    };
                    if let Err(error) = self.date.identity(encoded) {
                        break 'write error;
                    }
                    return B::store::<false, S, Self>(body, (self.native, self.capture), self.id);
                }
                Mode::Compress { gzip, required } => {
                    let required = *required;
                    let count = match self.date.fields::<Status>(&mut out, status, fields) {
                        Ok(count) => count,
                        Err(error) => break 'write Error::Wire(error),
                    };
                    let mut tail = match self.date.negotiated(&mut out, body.len(), count) {
                        Ok(tail) => tail,
                        Err(error) => break 'write error,
                    };
                    if count == 0 {
                        if let Some(raw) = body.as_slice() {
                            let read = raw.len();
                            match Mode::encode(&mut **gzip, raw, required) {
                                Err(error) => break 'write error,
                                Ok(Some(zipped)) => {
                                    if let Err(error) = self.date.compressed(&mut out, zipped.len())
                                    {
                                        break 'write error;
                                    }
                                    return Self::compressed(
                                        self.native,
                                        self.capture,
                                        required,
                                        zipped,
                                        read,
                                    );
                                }
                                Ok(None) => {
                                    let prepared = match body.try_inline(&mut tail.body()) {
                                        Ok(prepared) => prepared,
                                        Err(error) => break 'write Error::Owner(error),
                                    };
                                    tail.commit();
                                    return match prepared {
                                        ControlFlow::Break(written) => {
                                            super::copied::<POLLED>(
                                                self.capture,
                                                written,
                                                written,
                                                evidence::Cause::Inline,
                                            );
                                            Written::Inline(self.native)
                                        }
                                        ControlFlow::Continue(body) => B::store::<false, S, Self>(
                                            body,
                                            (self.native, self.capture),
                                            self.id,
                                        ),
                                    };
                                }
                            }
                        } else if required {
                            break 'write Error::Compression(compress::Error::Unavailable);
                        }
                    }
                    tail.commit();
                    let body = match body.try_prepare() {
                        Ok(body) => body,
                        Err(error) => break 'write Error::Owner(error),
                    };
                    return B::store::<true, S, Self>(body, (self.native, self.capture), self.id);
                }
            }
        };
        Written::Rejected(self.native, error.into())
    }

    pub(super) fn exact<Status: status::Source, I>(
        mut self,
        status: Status::Value,
        fields: &impl field::Source<Application>,
        body: impl Encode,
        len: usize,
    ) -> Written<
        'd,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G, true>,
        I,
    > {
        let mut out = Writer::exact(self.native.get_mut().header());
        let error = 'write: {
            let stored = 'stored: {
                let encoded = match &mut self.mode {
                    Mode::Plain => match self
                        .date
                        .head::<Status, _, bool>(&mut out, status, fields, len)
                    {
                        Ok(encoded) => encoded,
                        Err(error) => break 'write Error::Wire(error),
                    },
                    Mode::Compress { gzip, required } => {
                        let count = match self.date.fields::<Status>(&mut out, status, fields) {
                            Ok(count) => count,
                            Err(error) => break 'write Error::Wire(error),
                        };
                        let base = out.len();
                        let mut tail = match self.date.negotiated(&mut out, len, count) {
                            Ok(tail) => tail,
                            Err(error) => break 'write error,
                        };
                        if count == 0 {
                            let head = base + tail.body().len();
                            if head.checked_add(len).is_none() {
                                break 'write Error::Overflow {
                                    base: head,
                                    added: len,
                                };
                            }
                            let required = *required;
                            let zipped = {
                                let mut suffix = tail.body();
                                let mut bytes = suffix.stage();
                                if let Ok(mut target) = bytes.body().try_limit(len, 0) {
                                    if let Err(error) =
                                        encoded::write::<true, _, _>(body, target.reborrow())
                                    {
                                        break 'write Error::Build(error);
                                    }
                                    match Mode::encode(&mut **gzip, target.as_ref(), required) {
                                        Ok(None) => {
                                            bytes.commit();
                                            tail.commit();
                                            super::copied::<POLLED>(
                                                self.capture,
                                                len,
                                                len,
                                                evidence::Cause::Inline,
                                            );
                                            return Written::Inline(self.native);
                                        }
                                        Ok(Some(zipped)) => zipped,
                                        Err(error) => break 'write error,
                                    }
                                } else {
                                    let body = match encoded::build::<_, storage::Exact>(body, len)
                                    {
                                        Ok(body) => body,
                                        Err(error) => break 'write Error::Build(error),
                                    };
                                    match Mode::encode(&mut **gzip, body.as_ref(), required) {
                                        Ok(None) => {
                                            tail.commit();
                                            break 'stored body;
                                        }
                                        Ok(Some(zipped)) => zipped,
                                        Err(error) => break 'write error,
                                    }
                                }
                            };
                            if let Err(error) = self.date.compressed(&mut out, zipped.len()) {
                                break 'write error;
                            }
                            return Self::compressed(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        tail.commit();
                        true
                    }
                };
                let stored = match Headers::body(&mut out, body, len) {
                    Ok(body) => body,
                    Err(error) => break 'write error,
                };
                if let Err(error) = self.date.identity(encoded) {
                    break 'write error;
                }
                match stored {
                    Some(body) => body,
                    None => {
                        super::copied::<POLLED>(self.capture, len, len, evidence::Cause::Inline);
                        return Written::Inline(self.native);
                    }
                }
            };
            return Written::External(write::raw::Output::stage(self.native, stored));
        };
        Written::Rejected(self.native, error.into())
    }
}

impl<
    'place,
    'e,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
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
    Key,
    Member,
    const POLLED: bool,
> Destination<'place, 'd, S, ()>
    for Encoder<'e, 'd, Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, C, E, A, POLLED>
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
{
    type Place = (Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>, &'e mut E);
    type Stored = Written<
        'd,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G>,
        Slot<'out, 'a, 'w, 'd, ID, W, P, K, M, G, true>,
        (Key, Member),
    >;

    fn empty((native, _): Self::Place) -> Self::Stored {
        Written::Inline(native)
    }

    fn owned((native, _): Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Written::External(write::raw::Output::stage(native, body))
    }

    fn allocated(
        (native, _): Self::Place,
        body: storage::NonEmpty<storage::Owned>,
    ) -> Self::Stored {
        Written::External(write::raw::Output::stage(native, body.into_storage()))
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
        Written::External(write::raw::Output::stage(native, body))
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
        Written::External(write::raw::Output::stage(native, body))
    }

    fn fixed<const DEFERRED: bool>(
        (native, _): Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        let body = fixed::Body::new(body.into_storage());
        if DEFERRED {
            Written::Fixed(native, body)
        } else {
            Written::External(write::raw::Output::stage(native, body))
        }
    }
}
