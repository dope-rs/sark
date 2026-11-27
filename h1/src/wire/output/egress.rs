use std::{convert::Infallible, mem::MaybeUninit};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        connection::egress::{exec, reserve},
        listener::conn::write::{Output, HEADER_CAPACITY},
        wire,
    },
    net::link::egress::{Charge, data},
};
use o3::{buffer::{bytes::scope, resident::bound}, mem::slot};
use sark_core::{life::response::Capture, manifold::Content};
use sark_http::{
    owner::handoff::{self, stage},
    payload::{compress::Compression, response::dispatch},
};
use super::{Continuation, Error, Headers, Mode};
use crate::wire::response::Writer;

pub trait Destination {
    type Stream;
    type Key;
    fn insert(self, stream: Self::Stream) -> Option<Self::Key>;
}

impl Destination for () {
    type Stream = dispatch::Never;
    type Key = Infallible;

    fn insert(self, stream: dispatch::Never) -> Option<Infallible> {
        match stream {}
    }
}

pub struct Transaction<'e, 'req, 'd: 'req, N, Q, O, C, E, A>
where
    Q: scope::Source,
    O: stage::Body<'req, 'd>,
    C: Compression,
{
    pub native: N,
    pub date: Headers<'e>,
    pub mode: Mode<'e, C>,
    pub slot: handoff::Slot<'req, 'd, Q, O>,
    pub capture: &'e mut E,
    pub stream: A,
}

type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M, G> = slot::Occupied<'out,
    Output<'a, 'w, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, G, MaybeUninit<Charge>, false>>;
type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, G> = slot::Occupied<'out,
    Output<'a, 'w, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, G, MaybeUninit<Charge>, true>>;

impl<'e, 'input, 'req, 'out, 'a, 'w, 'd: 'req + 'a + 'w,
    ID, W, P, K, M, G, Q, O, C, E, A> dispatch::Transaction<'req, 'd>
    for Transaction<'e, 'req, 'd, Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        Q, O, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    Q: scope::Source,
    Q::Selection: Into<crate::Input<'input>>,
    O: stage::Body<'req, 'd>,
    C: Compression,
    E: Capture,
    A: Destination,
{
    type Stream = A::Stream;
    type Done = Continuation<'d,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        O::Deferred, A::Key>;

    fn fixed<F, Body>(
        mut self,
        status: sark_http::payload::response::status::Code,
        fields: F,
        body: Body,
    ) -> Self::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
        Body: sark_http::payload::response::Body<'d>,
    {
        use o3::buffer::write::Sink as _;
        use sark_http::owner::handoff::Selection;
        if let Some(frame) = match self.date.omission(status) {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match super::head::emit_framed_head::<_, _, ()>(
                &mut out, self.date, status, &fields, frame,
            ) {
                Ok(_) => Continuation::Inline(self.native),
                Err(error) => Continuation::Rejected(self.native, Error::Wire(error).into()),
            };
        }
        let selected: handoff::Selection<'d, Q::Selection, O> = 'selected: {
            match &mut self.mode {
            Mode::Plain => {
                let mut out = Writer::exact(self.native.get_mut().header());
                let (head, encoded) = match super::head::emit_head::<_, bool>(
                    &mut out, self.date, status, &fields, body.len(),
                ) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                };
                if Body::INLINE && let Some(raw) = body.as_slice() {
                    if head.checked_add(raw.len()).is_none() {
                        return Continuation::Rejected(
                            self.native, Error::Overflow { base: head, added: raw.len() }.into(),
                        );
                    }
                    if out.reborrow().write_slice(raw).is_ok() {
                        if let Err(error) = super::identity(self.date.response, encoded) {
                            return Continuation::Rejected(self.native, error.into());
                        }
                        if let Some(record) = self.capture.record() {
                            *record = sark_core::life::response::Record::Copied(
                                sark_http::owner::evidence::Copy {
                                    read: raw.len(),
                                    written: raw.len(),
                                    cause: sark_http::owner::evidence::Cause::Inline,
                                },
                            );
                        }
                        return Continuation::Inline(self.native);
                    }
                }
                let selected = match body.try_resolve(&self.slot) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Owner(error).into()),
                };
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Continuation::Rejected(self.native, error.into());
                }
                break 'selected selected.into();
            }
            Mode::Compress { gzip, required: force } => {
                let required = *force || !self.date.response.coding().identity();
                let mut out = Writer::exact(self.native.get_mut().header());
                let encodings = match super::head::emit_fields(
                    &mut out, self.date, status, &fields,
                ) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                };
                let mut tail = match super::gzip::staged_tail(&mut out, self.date, body.len()) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, error.into()),
                };
                if encodings != 0 {
                    if *force {
                        return Continuation::Rejected(
                            self.native, Error::Encoding { actual: encodings }.into(),
                        );
                    }
                } else if let Some(raw) = body.as_slice() {
                    let read = raw.len();
                    let zipped = match super::gzip::encode(&mut **gzip, raw, required) {
                        Ok(value) => value,
                        Err(error) => return Continuation::Rejected(self.native, error.into()),
                    };
                    match zipped {
                        sark_http::payload::compress::Output::Plain => {
                            let selected = match body.try_resolve_into(&self.slot, &mut tail.body()) {
                                Ok(value) => value,
                                Err(error) => return Continuation::Rejected(self.native, Error::Owner(error).into()),
                            };
                            tail.commit();
                            match selected {
                                core::ops::ControlFlow::Break(written) => {
                                    if let Some(record) = self.capture.record() {
                                        *record = sark_core::life::response::Record::Copied(
                                            sark_http::owner::evidence::Copy {
                                                read: written,
                                                written,
                                                cause: sark_http::owner::evidence::Cause::Inline,
                                            },
                                        );
                                    }
                                    return Continuation::Inline(self.native);
                                }
                                core::ops::ControlFlow::Continue(selected) =>
                                    break 'selected selected.into(),
                            }
                        }
                        sark_http::payload::compress::Output::Compressed(zipped) => {
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len()) {
                                return Continuation::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output(self.native, self.capture, required, zipped, read);
                        }
                    }
                } else if required {
                    return Continuation::Rejected(
                        self.native,
                        Error::Compression(sark_http::payload::compress::Error::Unavailable).into(),
                    );
                }
                tail.commit();
                let selected = match body.try_resolve(&self.slot) {
                    Ok(value) => value.into(),
                    Err(error) => return Continuation::Rejected(self.native, Error::Owner(error).into()),
                };
                break 'selected match selected {
                    Selection::Fixed(body) => return Continuation::Fixed(self.native, body),
                    selected => selected,
                };
            }
            }
        };
        let segments = match selected {
            Selection::Empty => return Continuation::Inline(self.native),
            Selection::Body(body) => return Continuation::Deferred(self.native, body.defer()),
            Selection::Head(input) => return match input.into() {
                crate::Input::Borrowed(bytes) => {
                    let owner = match o3::buffer::storage::Shared::try_copy(bytes) {
                        Ok(owner) => owner,
                        Err(error) => return Continuation::Rejected(self.native,
                            crate::wire::Failure::Input(crate::wire::InputError::Storage(error))),
                    };
                    if let Some(record) = self.capture.record() {
                        *record = sark_core::life::response::Record::Copied(
                            sark_http::owner::evidence::Copy::borrowed(bytes.len()));
                    }
                    Continuation::External(Output::stage(self.native, owner))
                }
                crate::Input::Buffered(view) => {
                    let owner = match view.try_retain() {
                        Ok(owner) => owner,
                        Err(error) => return Continuation::Rejected(self.native,
                            crate::wire::Failure::Input(crate::wire::InputError::Share(error))),
                    };
                    Continuation::External(Output::stage(self.native, owner))
                }
            },
            Selection::Owned(body) => return Continuation::External(Output::stage(self.native, body)),
            Selection::Copied(body) => {
                if let Some(record) = self.capture.record() {
                    *record = sark_core::life::response::Record::Copied(
                        sark_http::owner::evidence::Copy::borrowed(body.len()));
                }
                return Continuation::External(Output::stage(self.native, body));
            }
            Selection::Retained(body) => return Continuation::External(Output::stage(self.native, body)),
            Selection::Fixed(body) => return Continuation::External(Output::stage(self.native, body)),
            Selection::Linked(body) => {
                if let Some(record) = self.capture.record() {
                    *record = sark_core::life::response::Record::Linked;
                }
                body
            }
            Selection::Segmented(body) => body,
        };
        if segments.is_empty() {
            Continuation::Inline(self.native)
        } else {
            Continuation::External(Output::stage(self.native, segments))
        }
    }

    fn statics<'body: 'd, F>(
        mut self,
        status: sark_http::payload::response::status::Code,
        fields: F,
        body: sark_http::payload::fixed::Body<'body>,
    ) -> Self::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
    {
        if matches!(self.mode, Mode::Compress { required, .. }
            if required || !self.date.response.coding().identity()) {
            return self.fixed(status, fields, body);
        }
        if let Some(frame) = match self.date.omission(status) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, error.into()), } {
            let mut out = crate::wire::response::Writer::exact(self.native.get_mut().header());
            match crate::wire::output::head::emit_framed_head::<_, _, ()>(&mut out, self.date, status, &fields, frame) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()), };
            return Continuation::Inline(self.native);
        }
        let mut out = Writer::exact(self.native.get_mut().header());
        let (_, encoded) = match crate::wire::output::head::emit_head::<_, bool>(
            &mut out, self.date, status, &fields, body.len(),
        ) {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
        };
        if let Err(error) = crate::wire::output::identity(self.date.response, encoded) {
            return Continuation::Rejected(self.native, error.into());
        }
        Continuation::Fixed(self.native, body)
    }


    fn encoded<const EXACT: bool>(
        mut self,
        status: sark_http::payload::response::status::Code,
        fields: impl sark_http::field::Source<sark_http::payload::response::headers::Application>,
        body: impl sark_http::payload::response::encoded::Source<EXACT>,
    ) -> Self::Done {
        if let Some(frame) = match self.date.omission(status) {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match super::head::emit_framed_head::<_, _, ()>(
                &mut out, self.date, status, &fields, frame,
            ) {
                Ok(_) => Continuation::Inline(self.native),
                Err(error) => Continuation::Rejected(self.native, Error::Wire(error).into()),
            };
        }
        let plan = match body.try_plan() {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, Error::Size(error.into()).into()),
        };
        let mut out = Writer::exact(self.native.get_mut().header());
        if EXACT {
            let len = plan.limit();
            let (head, encoded) = match &mut self.mode {
                Mode::Plain => match super::head::emit_head::<_, bool>(
                    &mut out, self.date, status, &fields, len,
                ) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                },
                Mode::Compress { gzip, required: force } => {
                    let required = *force || !self.date.response.coding().identity();
                    let encodings = match super::head::emit_fields(
                        &mut out, self.date, status, &fields,
                    ) {
                        Ok(value) => value,
                        Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                    };
                    let base = out.len();
                    let mut tail = match super::gzip::staged_tail(&mut out, self.date, len) {
                        Ok(value) => value,
                        Err(error) => return Continuation::Rejected(self.native, error.into()),
                    };
                    let tail_head = tail.body().len();
                    let head = base + tail_head;
                    if encodings != 0 {
                        if *force {
                            return Continuation::Rejected(
                                self.native, Error::Encoding { actual: encodings }.into(),
                            );
                        }
                        tail.commit();
                        (head, true)
                    } else {
                        if head.checked_add(len).is_none() {
                            return Continuation::Rejected(
                                self.native, Error::Overflow { base: head, added: len }.into(),
                            );
                        }
                        if len <= tail.body().remaining() {
                            if let Err(error) = plan.write(&mut tail.body()) {
                                return Continuation::Rejected(self.native, Error::Build(error).into());
                            }
                            let zipped = match super::gzip::encode(
                                &mut **gzip, &tail.body().into_mut()[tail_head..], required,
                            ) {
                                Ok(sark_http::payload::compress::Output::Plain) => {
                                    tail.commit();
                                    if let Some(record) = self.capture.record() {
                                        *record = sark_core::life::response::Record::Copied(
                                            sark_http::owner::evidence::Copy {
                                                read: len, written: len,
                                                cause: sark_http::owner::evidence::Cause::Inline,
                                            },
                                        );
                                    }
                                    return Continuation::Inline(self.native);
                                }
                                Ok(sark_http::payload::compress::Output::Compressed(value)) => value,
                                Err(error) => return Continuation::Rejected(self.native, error.into()),
                            };
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len()) {
                                return Continuation::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output(self.native, self.capture, required, zipped, len);
                        }
                        let body = match plan.into_shared() {
                            Ok(value) => value,
                            Err(error) => return Continuation::Rejected(self.native, Error::Build(error).into()),
                        };
                        let zipped = match super::gzip::encode(&mut **gzip, body.as_ref(), required) {
                            Ok(sark_http::payload::compress::Output::Plain) => {
                                tail.commit();
                                if body.is_empty() { return Continuation::Inline(self.native); }
                                return Continuation::External(Output::stage(
                                    self.native,
                                    body,
                                ));
                            }
                            Ok(sark_http::payload::compress::Output::Compressed(value)) => value,
                            Err(error) => return Continuation::Rejected(self.native, error.into()),
                        };
                        drop(body);
                        drop(tail);
                        if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len()) {
                            return Continuation::Rejected(self.native, error.into());
                        }
                        return Self::encoded_output(self.native, self.capture, required, zipped, len);
                    }
                }
            };
            if head.checked_add(len).is_none() {
                return Continuation::Rejected(
                    self.native, Error::Overflow { base: head, added: len }.into(),
                );
            }
            if len <= out.reborrow().remaining() {
                if let Err(error) = plan.write(&mut out.reborrow()) {
                    return Continuation::Rejected(self.native, Error::Build(error).into());
                }
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Continuation::Rejected(self.native, error.into());
                }
                if let Some(record) = self.capture.record() {
                    *record = sark_core::life::response::Record::Copied(
                        sark_http::owner::evidence::Copy {
                            read: len, written: len,
                            cause: sark_http::owner::evidence::Cause::Inline,
                        },
                    );
                }
                return Continuation::Inline(self.native);
            }
            let body = match plan.into_shared() {
                Ok(value) => value,
                Err(error) => return Continuation::Rejected(self.native, Error::Build(error).into()),
            };
            if let Err(error) = super::identity(self.date.response, encoded) {
                return Continuation::Rejected(self.native, error.into());
            }
            return if body.is_empty() {
                Continuation::Inline(self.native)
            } else {
                Continuation::External(Output::stage(
                    self.native, body,
                ))
            };
        }
        if let Some(mut pending) = match super::head::Pending::try_place(
            &mut out, self.date, status, &fields, plan.limit(),
        ) {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, error.into()),
        } {
            let len = match pending.encode(plan.into_body()) {
                Ok(value) => value,
                Err(error) => return Continuation::Rejected(self.native, error.into()),
            };
            if let Mode::Compress { gzip, required } = &mut self.mode {
                if *required || pending.encodings() == 0 {
                    let required = *required || !self.date.response.coding().identity();
                    match super::gzip::encode(&mut **gzip, pending.body(), required) {
                        Ok(sark_http::payload::compress::Output::Compressed(zipped)) => {
                            drop(pending);
                            if let Err(error) = super::gzip::head(
                                &mut out, self.date, status, &fields, zipped.len(),
                            ) {
                                return Continuation::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output(
                                self.native, self.capture, required, zipped, len,
                            );
                        }
                        Ok(sark_http::payload::compress::Output::Plain) => {}
                        Err(error) => return Continuation::Rejected(self.native, error.into()),
                    }
                }
            }
            let encoded = match pending.finish::<bool>() {
                Ok(value) => value,
                Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
            };
            if let Err(error) = super::identity(self.date.response, encoded) {
                return Continuation::Rejected(self.native, error.into());
            }
            if let Some(record) = self.capture.record() {
                *record = sark_core::life::response::Record::Copied(
                    sark_http::owner::evidence::Copy {
                        read: len, written: len,
                        cause: sark_http::owner::evidence::Cause::Inline,
                    },
                );
            }
            return Continuation::Inline(self.native);
        }
        let body = match plan.into_shared() {
            Ok(value) => value,
            Err(error) => return Continuation::Rejected(self.native, Error::Build(error).into()),
        };
        let len = body.len();
        match &mut self.mode {
            Mode::Plain => {
                let (_, encoded) = match super::head::emit_head::<_, bool>(
                    &mut out, self.date, status, &fields, len,
                ) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                };
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Continuation::Rejected(self.native, error.into());
                }
            }
            Mode::Compress { gzip, required: force } => {
                let required = *force || !self.date.response.coding().identity();
                let encodings = match super::head::emit_fields(&mut out, self.date, status, &fields) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                };
                let tail = match super::gzip::staged_tail(&mut out, self.date, len) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, error.into()),
                };
                if encodings != 0 {
                    if *force {
                        return Continuation::Rejected(
                            self.native, Error::Encoding { actual: encodings }.into(),
                        );
                    }
                    tail.commit();
                } else {
                    match super::gzip::encode(&mut **gzip, body.as_ref(), required) {
                        Ok(sark_http::payload::compress::Output::Plain) => tail.commit(),
                        Ok(sark_http::payload::compress::Output::Compressed(zipped)) => {
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len()) {
                                return Continuation::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output(
                                self.native, self.capture, required, zipped, len,
                            );
                        }
                        Err(error) => return Continuation::Rejected(self.native, error.into()),
                    }
                }
            }
        }
        if body.is_empty() {
            Continuation::Inline(self.native)
        } else {
            Continuation::External(Output::stage(
                self.native, body,
            ))
        }
    }
        fn stream(
            mut self,
            status: sark_http::payload::response::status::Code,
            fields: impl sark_http::field::Source<sark_http::payload::response::headers::Application>,
            source: Option<Self::Stream>,
        ) -> Self::Done {
            let omitted = match self.date.omission(status) {
                Ok(frame) => frame,
                Err(error) => return Continuation::Rejected(
                    self.native, error.into(),
                ),
            };
            let mut out = Writer::exact(self.native.get_mut().header());
            let frame = match (omitted, source) {
                (Some(frame), _) => frame,
                (None, None) => crate::wire::response::framing::Empty::Zero,
                (None, Some(stream)) => {
                    if self.date.response.version() == sark_http::h1::head::line::Version::Ten {
                        return Continuation::Rejected(
                            self.native,
                            Error::StreamingVersion(
                                sark_http::h1::head::line::Version::Ten,
                            ).into(),
                        );
                    }
                    let (_, encoded) =
                        match crate::wire::output::head::emit_framed_head::<_, _, bool>(
                            &mut out, self.date,
                            status, &fields, crate::wire::response::framing::Chunked,
                        ) {
                            Ok(value) => value,
                            Err(error) => return Continuation::Rejected(
                                self.native, Error::Wire(error).into(),
                            ),
                        };
                    if matches!(self.mode, Mode::Compress { required, .. }
                        if required || !self.date.response.coding().identity()) {
                        return Continuation::Rejected(
                            self.native,
                            Error::Compression(
                                sark_http::payload::compress::Error::Unavailable,
                            ).into(),
                        );
                    }
                    if let Err(error) = crate::wire::output::identity(self.date.response, encoded) {
                        return Continuation::Rejected(self.native, error.into());
                    }
                    return { match self.stream.insert(stream) {
    Some(key) => Continuation::Stream(self.native, key),
    None => Continuation::Inline(self.native),
} };
                }
            };
            match crate::wire::output::head::emit_framed_head::<_, _, ()>(
                &mut out, self.date,
                status, &fields, frame,
            ) {
                Ok(_) => Continuation::Inline(self.native),
                Err(error) => Continuation::Rejected(
                    self.native, Error::Wire(error).into(),
                ),
            }
        }
}

impl<'e, 'input, 'req, 'out, 'a, 'w, 'd: 'req + 'a + 'w,
    ID, W, P, K, M, G, Q, O, C, E, A>
    Transaction<'e, 'req, 'd, Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        Q, O, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    Q: scope::Source,
    Q::Selection: Into<crate::Input<'input>>,
    O: stage::Body<'req, 'd>,
    C: Compression,
    E: Capture,
    A: Destination,
{
    fn encoded_output(
        mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        capture: &mut E,
        required: bool,
        zipped: sark_http::payload::compress::Frozen,
        read: usize,
    ) -> <Self as dispatch::Transaction<'req, 'd>>::Done {
        use o3::buffer::write::Sink as _;
        let written = zipped.len();
        if let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Copied(
                sark_http::owner::evidence::Copy {
                    read, written, cause: sark_http::owner::evidence::Cause::Compressed,
                },
            );
        }
        if required && native.get_mut().header().write_slice(zipped.as_ref()).is_ok() {
            return Continuation::Inline(native);
        }
        Continuation::External(Output::stage(
            native, zipped,
        ))
    }

}
