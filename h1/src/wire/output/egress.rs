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

type Empty<'out, 'a, 'w, 'io, 'd, ID, W, B, K, M, G> = slot::Occupied<'out,
    Output<'a, 'w, 'io, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, G, MaybeUninit<Charge>, false>>;
type Full<'out, 'a, 'w, 'io, 'd, ID, W, B, K, M, G> = slot::Occupied<'out,
    Output<'a, 'w, 'io, 'd, ID, W, B, K, M,
        reserve::Capacity<HEADER_CAPACITY>, G, MaybeUninit<Charge>, true>>;

impl<'e, 'input, 'req, 'out, 'a, 'w, 'io, 'd: 'req + 'a + 'w,
    ID, W, P, K, M, G, Q, O, C, E, A> dispatch::Transaction<'req, 'd>
    for Transaction<'e, 'req, 'd, Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        Q, O, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d> + From<Content<'d>>,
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
        Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        Full<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        O::Deferred, A::Key>;

    fn fixed<F, Body>(mut self, status: sark_http::payload::response::status::Code, fields: F, body: Body) -> Self::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
        Body: sark_http::payload::response::Body<'d>,
    {
        use o3::buffer::write::Sink as _;
        if let Some(frame) = match self.date.omission(status) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, error.into()), } {
            let mut out = crate::wire::response::Writer::exact(self.native.get_mut().header());
            match crate::wire::output::head::emit_framed_head::<_, _, ()>(&mut out, self.date, status, &fields, frame) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()), };
            return Continuation::Inline(self.native);
        }
        match &mut self.mode {
            Mode::Plain => {
                let mut out = Writer::exact(self.native.get_mut().header());
                let (head, encoded) = match crate::wire::output::head::emit_head::<_, bool>(&mut out, self.date, status, &fields, body.len()) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()), };
        if Body::INLINE && let Some(raw) = body.as_slice() {
            if head.checked_add(raw.len()).is_none() {
                return Continuation::Rejected(
                    self.native,
                    Error::Overflow { base: head, added: raw.len() }.into(),
                );
            }
            if out.reborrow().write_slice(raw).is_ok() {
                match crate::wire::output::identity(self.date.response, encoded) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, error.into()), };
                if let Some(record) = self.capture.record() {
            *record = sark_core::life::response::Record::Copied(sark_http::owner::evidence::Copy {
                read: raw.len(),
                written: raw.len(),
                cause: sark_http::owner::evidence::Cause::Inline,
            });
        };
                return Continuation::Inline(self.native);
            }
        }
        let selected = match body.try_resolve(&self.slot) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, Error::Owner(error).into()), };
        match crate::wire::output::identity(self.date.response, encoded) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, error.into()), };
        let selected = selected.into();
        Self::select::<true>(self.native, self.capture, selected)
            }
            Mode::Compress { gzip, required } => Self::compressed(
                self.native, self.date, &self.slot, self.capture,
                &mut **gzip, *required, status, fields, body,
            ),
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
        if let Some(frame) = match self.date.omission(status) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, error.into()), } {
            let mut out = crate::wire::response::Writer::exact(self.native.get_mut().header());
            match crate::wire::output::head::emit_framed_head::<_, _, ()>(&mut out, self.date, status, &fields, frame) { Ok(value) => value, Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()), };
            return Continuation::Inline(self.native);
        }
        if let Mode::Compress { gzip, required: true } = &mut self.mode {
            return Self::compressed(
                self.native, self.date, &self.slot, self.capture,
                &mut **gzip, true, status, fields, body,
            );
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
                Mode::Compress { gzip, required } => {
                    let required = *required;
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
                        if required {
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
                                    Content::Left(sark_core::manifold::Bytes::Retained(body.into())).into(),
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
                    self.native, Content::Left(sark_core::manifold::Bytes::Retained(body.into())).into(),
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
            match &mut self.mode {
                Mode::Plain => {
                    let encoded = match pending.finish::<bool>() {
                        Ok(value) => value,
                        Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                    };
                    if let Err(error) = super::identity(self.date.response, encoded) {
                        return Continuation::Rejected(self.native, error.into());
                    }
                }
                Mode::Compress { gzip, required } => {
                    let required = *required;
                    if required || pending.encodings() == 0 {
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
                    if let Err(error) = pending.finish::<()>() {
                        return Continuation::Rejected(self.native, Error::Wire(error).into());
                    }
                }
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
            Mode::Compress { gzip, required } => {
                let required = *required;
                let encodings = match super::head::emit_fields(&mut out, self.date, status, &fields) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, Error::Wire(error).into()),
                };
                let tail = match super::gzip::staged_tail(&mut out, self.date, len) {
                    Ok(value) => value,
                    Err(error) => return Continuation::Rejected(self.native, error.into()),
                };
                if encodings != 0 {
                    if required {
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
                self.native, Content::Left(sark_core::manifold::Bytes::Retained(body.into())).into(),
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
                    if matches!(self.mode, Mode::Compress { required: true, .. }) {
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

impl<'e, 'input, 'req, 'out, 'a, 'w, 'io, 'd: 'req + 'a + 'w,
    ID, W, P, K, M, G, Q, O, C, E, A>
    Transaction<'e, 'req, 'd, Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        Q, O, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d> + From<Content<'d>>,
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
    fn compressed<F, Body>(
        mut native: Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        date: Headers<'e>,
        slot: &handoff::Slot<'req, 'd, Q, O>,
        capture: &mut E,
        gzip: &mut C,
        required: bool,
        status: sark_http::payload::response::status::Code,
        fields: F,
        body: Body,
    ) -> <Self as dispatch::Transaction<'req, 'd>>::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
        Body: sark_http::payload::response::Body<'d>,
    {
        let mut out = Writer::exact(native.get_mut().header());
        let encodings = match crate::wire::output::head::emit_fields(&mut out, date, status, &fields) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, Error::Wire(error).into()), };
        let mut tail = match crate::wire::output::gzip::staged_tail(&mut out, date, body.len()) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, error.into()), };
        if encodings != 0 {
            if required {
                return Continuation::Rejected(
                    native, Error::Encoding { actual: encodings }.into(),
                );
            }
            tail.commit();
            let selected = (match body.try_resolve(slot) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, Error::Owner(error).into()), }).into();
            Self::select::<false>(native, capture, selected)
        } else if let Some(raw) = body.as_slice() {
            let read = raw.len();
            let zipped = match match crate::wire::output::gzip::encode(gzip, raw, required) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, error.into()), } {
                sark_http::payload::compress::Output::Plain => {
                    let selected = match body.try_resolve_into(slot, &mut tail.body()) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, Error::Owner(error).into()), };
                    tail.commit();
                    match selected {
                        ::core::ops::ControlFlow::Break(written) => {
                            if let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Copied(sark_http::owner::evidence::Copy {
                read: written,
                written: written,
                cause: sark_http::owner::evidence::Cause::Inline,
            });
        };
                            return Continuation::Inline(native);
                        }
                        ::core::ops::ControlFlow::Continue(selected) => {
                            return Self::select::<true>(native, capture, selected);
                        }
                    }
                }
                sark_http::payload::compress::Output::Compressed(zipped) => zipped,
            };
            drop(tail);
            match crate::wire::output::gzip::tail(&mut out, date, zipped.len()) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, error.into()), };
            Self::encoded_output(native, capture, required, zipped, read)
        } else {
            if required {
                return Continuation::Rejected(
                    native,
                    Error::Compression(
                        sark_http::payload::compress::Error::Unavailable,
                    ).into(),
                );
            }
            tail.commit();
            let selected = (match body.try_resolve(slot) { Ok(value) => value, Err(error) => return Continuation::Rejected(native, Error::Owner(error).into()), }).into();
            Self::select::<false>(native, capture, selected)
        }
    }

    fn encoded_output(
        mut native: Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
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
            native, Content::Left(sark_core::manifold::Bytes::Frozen(zipped)).into(),
        ))
    }

    fn select<const EXTERNAL: bool>(
        native: Empty<'out, 'a, 'w, 'io, 'd, ID, W, P, K, M, G>,
        capture: &mut E,
        selected: handoff::Selection<'d, Q::Selection, O>,
    ) -> <Self as dispatch::Transaction<'req, 'd>>::Done {
        use sark_http::owner::handoff::Selection;
        let content = 'content: {
            let body = 'segments: {
                let content = match selected {
            Selection::Empty => return Continuation::Inline(native),
            Selection::Body(body) => return Continuation::Deferred(native, body.defer()),
            Selection::Head(input) => match input.into() {
                crate::Input::Borrowed(bytes) => {
                    let owner = match sark_http::o3::buffer::storage::Shared::try_copy(bytes) {
                        Ok(owner) => owner,
                        Err(error) => return Continuation::Rejected(native,
                            crate::wire::Failure::Input(crate::wire::InputError::Storage(error))),
                    };
                    if let Some(record) = capture.record() {
                        *record = sark_core::life::response::Record::Copied(
                            sark_http::owner::evidence::Copy::borrowed(bytes.len()));
                    }
                    sark_core::manifold::Content::Left(sark_core::manifold::Bytes::Retained(owner.into()))
                }
                crate::Input::Buffered(view) => {
                    let owner = match view.try_retain() {
                        Ok(owner) => owner,
                        Err(error) => return Continuation::Rejected(native,
                            crate::wire::Failure::Input(crate::wire::InputError::Share(error))),
                    };
                    sark_core::manifold::Content::Left(sark_core::manifold::Bytes::Retained(owner.into()))
                }
            },
            Selection::Owned(body) => sark_core::manifold::Content::Left(
                sark_core::manifold::Bytes::Owned(body)),
            Selection::Copied(body) => {
                if let Some(record) = capture.record() {
                    *record = sark_core::life::response::Record::Copied(
                        sark_http::owner::evidence::Copy::borrowed(body.len()));
                }
                sark_core::manifold::Content::Left(sark_core::manifold::Bytes::Retained(body.into()))
            }
            Selection::Retained(body) => sark_core::manifold::Content::Left(
                sark_core::manifold::Bytes::Retained(body.into())),
            Selection::Fixed(body) => if EXTERNAL {
    Content::Left(sark_core::manifold::Bytes::Fixed(body))
} else {
    return Continuation::Fixed(native, body);
},
            Selection::Linked(body) => {
                if let Some(record) = capture.record() {
                    *record = sark_core::life::response::Record::Linked;
                }
                break 'segments body
            }
            Selection::Segmented(body) => break 'segments body,
                };
                break 'content content;
            };
            match body {
    o3::buffer::segments::Shape::Empty => return Continuation::Inline(native),
    o3::buffer::segments::Shape::One(owner) =>
        Content::Left(sark_core::manifold::Bytes::Retained(owner.into_storage())),
    o3::buffer::segments::Shape::Many(chain) => Content::Right(chain.into()),
}
        };
        Continuation::External(
            Output::stage(native, content.into()))
    }
}
