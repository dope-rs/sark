use super::{Error, Headers, Mode, Written};
use crate::wire::response::Writer;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        connection::egress::{exec, reserve},
        listener::conn::write::{HEADER_CAPACITY, Output},
        wire,
    },
    net::link::egress::{Charge, data},
};
use o3::{buffer::resident::bound, mem::slot};
use sark_core::{life::response::Capture, manifold::Content};
use sark_http::payload::{
    compress::Compression,
    response::{dispatch, status},
};
use std::{convert::Infallible, mem::MaybeUninit};

pub trait Destination<S> {
    type Capture;
    type Key;
    type Member;
    type Future;
    type Completed;
    type Id;
    type End;
    fn insert(self, stream: S) -> Option<(Self::Key, Self::Member)>;
    fn start(
        self,
        future: Self::Future,
        id: Self::Id,
        response: crate::wire::response::Context,
    ) -> (Self::Key, Self::Member);
    /// # Safety
    /// This is the original member destination and its previous value has ended.
    unsafe fn defer(
        self,
        completed: Self::Completed,
        id: Self::Id,
        response: crate::wire::response::Context,
    );
    /// # Safety
    /// This is the original Body member destination and its stream has ended.
    unsafe fn end(&self, end: Self::End);
}

impl Destination<dispatch::Never> for () {
    type Capture = dispatch::Sync;
    type Key = Infallible;
    type Member = Infallible;
    type Future = Infallible;
    type Completed = Infallible;
    type Id = Infallible;
    type End = Infallible;
    fn insert(self, stream: dispatch::Never) -> Option<(Infallible, Infallible)> {
        match stream {}
    }
    fn start(
        self,
        future: Infallible,
        _: Infallible,
        _: crate::wire::response::Context,
    ) -> (Infallible, Infallible) {
        match future {}
    }
    unsafe fn defer(self, completed: Infallible, _: Infallible, _: crate::wire::response::Context) {
        match completed {}
    }
    unsafe fn end(&self, end: Infallible) {
        match end {}
    }
}

pub struct Encoder<'e, 'd, N, C: Compression, E, A> {
    pub native: N,
    pub date: Headers<'e>,
    pub mode: Mode<'e, C>,
    pub id: Option<sark_http::request::Id<'d>>,
    pub capture: &'e mut E,
    pub stream: A,
}

type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M, G> = slot::Occupied<
    'out,
    Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        MaybeUninit<Charge>,
        false,
    >,
>;
type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, G> = slot::Occupied<
    'out,
    Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        MaybeUninit<Charge>,
        true,
    >,
>;

impl<'e, 'req, 'out, 'a, 'w, 'd: 'req + 'a + 'w, ID, W, P, K, M, G, C, E, A, S, Kind>
    dispatch::Transaction<'req, 'd, S, (), Kind>
    for Encoder<'e, 'd, Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    E: Capture<A::Capture>,
    A: Destination<S>,
{
    type Done = Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        (A::Key, A::Member),
    >;

    fn fixed<Status: status::Source, F, Body>(
        mut self,
        status: Status::Value,
        fields: F,
        body: Body,
    ) -> Self::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
        Body: sark_http::payload::response::Body<'d, ()>,
    {
        use o3::buffer::write::Sink as _;
        if let Some(frame) = match self.date.omission::<Status>(status) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match super::head::emit_framed_head::<Status, _, _, ()>(
                &mut out, self.date, status, &fields, frame,
            ) {
                Ok(_) => Written::Inline(self.native),
                Err(error) => Written::Rejected(self.native, Error::Wire(error).into()),
            };
        }
        match &mut self.mode {
            Mode::Plain => {
                let mut out = Writer::exact(self.native.get_mut().header());
                let encoded = match super::head::emit_head::<Status, _, bool>(
                    &mut out,
                    self.date,
                    status,
                    &fields,
                    body.len(),
                ) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
                };
                if Body::INLINE
                    && let Some(raw) = body.as_slice()
                {
                    let head = out.len();
                    if head.checked_add(raw.len()).is_none() {
                        return Written::Rejected(
                            self.native,
                            Error::Overflow {
                                base: head,
                                added: raw.len(),
                            }
                            .into(),
                        );
                    }
                    if out.reborrow().write_slice(raw).is_ok() {
                        if let Err(error) = super::identity(self.date.response, encoded) {
                            return Written::Rejected(self.native, error.into());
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
                        return Written::Inline(self.native);
                    }
                }
                let body = match body.try_prepare() {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Owner(error).into());
                    }
                };
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                Body::store::<false, S, Self>(body, (self.native, self.capture), self.id)
            }
            Mode::Compress {
                gzip,
                required: force,
            } => {
                let required = *force || !self.date.response.coding().identity();
                let mut out = Writer::exact(self.native.get_mut().header());
                let encodings = match super::head::emit_fields::<Status>(
                    &mut out, self.date, status, &fields,
                ) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
                };
                let mut tail = match super::gzip::staged_tail(&mut out, self.date, body.len()) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, error.into()),
                };
                if encodings != 0 {
                    if *force {
                        return Written::Rejected(
                            self.native,
                            Error::Encoding { actual: encodings }.into(),
                        );
                    }
                } else if let Some(raw) = body.as_slice() {
                    let read = raw.len();
                    match super::gzip::encode(&mut **gzip, raw, required) {
                        Ok(sark_http::payload::compress::Output::Plain) => {
                            let body = match body.try_prepare_into(&mut tail.body()) {
                                Ok(value) => value,
                                Err(error) => {
                                    return Written::Rejected(
                                        self.native,
                                        Error::Owner(error).into(),
                                    );
                                }
                            };
                            tail.commit();
                            return match body {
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
                                    Written::Inline(self.native)
                                }
                                core::ops::ControlFlow::Continue(body) => {
                                    Body::store::<false, S, Self>(
                                        body,
                                        (self.native, self.capture),
                                        self.id,
                                    )
                                }
                            };
                        }
                        Ok(sark_http::payload::compress::Output::Compressed(zipped)) => {
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len())
                            {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output::<S>(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                read,
                            );
                        }
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    }
                } else if required {
                    return Written::Rejected(
                        self.native,
                        Error::Compression(sark_http::payload::compress::Error::Unavailable).into(),
                    );
                }
                tail.commit();
                let body = match body.try_prepare() {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Owner(error).into());
                    }
                };
                Body::store::<true, S, Self>(body, (self.native, self.capture), self.id)
            }
        }
    }

    fn statics<'body: 'd, Status: status::Source, F>(
        mut self,
        status: Status::Value,
        fields: F,
        body: sark_http::payload::fixed::Body<'body>,
    ) -> Self::Done
    where
        F: sark_http::field::Source<sark_http::payload::response::headers::Application>,
    {
        if matches!(self.mode, Mode::Compress { required, .. }
            if required || !self.date.response.coding().identity())
        {
            return <Self as dispatch::Transaction<'req, 'd, S, (), Kind>>::fixed::<Status, _, _>(
                self, status, fields, body,
            );
        }
        if let Some(frame) = match self.date.omission::<Status>(status) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, error.into()),
        } {
            let mut out = crate::wire::response::Writer::exact(self.native.get_mut().header());
            match crate::wire::output::head::emit_framed_head::<Status, _, _, ()>(
                &mut out, self.date, status, &fields, frame,
            ) {
                Ok(value) => value,
                Err(error) => {
                    return Written::Rejected(self.native, Error::Wire(error).into());
                }
            };
            return Written::Inline(self.native);
        }
        let mut out = Writer::exact(self.native.get_mut().header());
        let encoded = match crate::wire::output::head::emit_head::<Status, _, bool>(
            &mut out,
            self.date,
            status,
            &fields,
            body.len(),
        ) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
        };
        if let Err(error) = crate::wire::output::identity(self.date.response, encoded) {
            return Written::Rejected(self.native, error.into());
        }
        Written::Fixed(self.native, body)
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl sark_http::field::Source<sark_http::payload::response::headers::Application>,
        body: impl sark_http::payload::response::encoded::Source<EXACT>,
    ) -> Self::Done {
        if let Some(frame) = match self.date.omission::<Status>(status) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match super::head::emit_framed_head::<Status, _, _, ()>(
                &mut out, self.date, status, &fields, frame,
            ) {
                Ok(_) => Written::Inline(self.native),
                Err(error) => Written::Rejected(self.native, Error::Wire(error).into()),
            };
        }
        let limit = match body.try_limit() {
            Ok(limit) => limit,
            Err(error) => {
                drop(body);
                return Written::Rejected(self.native, Error::Size(error.into()).into());
            }
        };
        let mut out = Writer::exact(self.native.get_mut().header());
        if EXACT {
            let len = limit;
            let (head, encoded) = match &mut self.mode {
                Mode::Plain => {
                    let encoded = match super::head::emit_head::<Status, _, bool>(
                        &mut out, self.date, status, &fields, len,
                    ) {
                        Ok(value) => value,
                        Err(error) => {
                            return Written::Rejected(self.native, Error::Wire(error).into());
                        }
                    };
                    (out.len(), encoded)
                }
                Mode::Compress {
                    gzip,
                    required: force,
                } => {
                    let required = *force || !self.date.response.coding().identity();
                    let encodings = match super::head::emit_fields::<Status>(
                        &mut out, self.date, status, &fields,
                    ) {
                        Ok(value) => value,
                        Err(error) => {
                            return Written::Rejected(self.native, Error::Wire(error).into());
                        }
                    };
                    let base = out.len();
                    let mut tail = match super::gzip::staged_tail(&mut out, self.date, len) {
                        Ok(value) => value,
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    };
                    let head = base + tail.body().len();
                    if encodings != 0 {
                        if *force {
                            return Written::Rejected(
                                self.native,
                                Error::Encoding { actual: encodings }.into(),
                            );
                        }
                        tail.commit();
                        (head, true)
                    } else {
                        if head.checked_add(len).is_none() {
                            return Written::Rejected(
                                self.native,
                                Error::Overflow {
                                    base: head,
                                    added: len,
                                }
                                .into(),
                            );
                        }
                        'inline: {
                            let zipped = match {
                                let mut target = tail.body();
                                let mut stage = target.stage();
                                let target = match stage.body().try_limit(len, 0) {
                                    Ok(target) => target,
                                    Err(_) => break 'inline,
                                };
                                if let Err(error) =
                                    sark_http::payload::response::encoded::write::<true, _, _>(
                                        body, target,
                                    )
                                {
                                    return Written::Rejected(
                                        self.native,
                                        Error::Build(error).into(),
                                    );
                                }
                                let zipped = super::gzip::encode(
                                    &mut **gzip,
                                    stage.body().into_mut(),
                                    required,
                                );
                                stage.commit();
                                zipped
                            } {
                                Ok(sark_http::payload::compress::Output::Plain) => {
                                    tail.commit();
                                    if let Some(record) = self.capture.record() {
                                        *record = sark_core::life::response::Record::Copied(
                                            sark_http::owner::evidence::Copy {
                                                read: len,
                                                written: len,
                                                cause: sark_http::owner::evidence::Cause::Inline,
                                            },
                                        );
                                    }
                                    return Written::Inline(self.native);
                                }
                                Ok(sark_http::payload::compress::Output::Compressed(value)) => {
                                    value
                                }
                                Err(error) => {
                                    return Written::Rejected(self.native, error.into());
                                }
                            };
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len())
                            {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output::<S>(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        let body = match sark_http::payload::response::encoded::build::<
                            _,
                            o3::buffer::storage::Exact,
                        >(body, limit)
                        {
                            Ok(value) => value,
                            Err(error) => {
                                return Written::Rejected(self.native, Error::Build(error).into());
                            }
                        };
                        let zipped =
                            match super::gzip::encode(&mut **gzip, body.as_ref(), required) {
                                Ok(sark_http::payload::compress::Output::Plain) => {
                                    tail.commit();
                                    if body.as_ref().is_empty() {
                                        return Written::Inline(self.native);
                                    }
                                    return Written::External(Output::stage(self.native, body));
                                }
                                Ok(sark_http::payload::compress::Output::Compressed(value)) => {
                                    value
                                }
                                Err(error) => return Written::Rejected(self.native, error.into()),
                            };
                        drop(body);
                        drop(tail);
                        if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len()) {
                            return Written::Rejected(self.native, error.into());
                        }
                        return Self::encoded_output::<S>(
                            self.native,
                            self.capture,
                            required,
                            zipped,
                            len,
                        );
                    }
                }
            };
            if head.checked_add(len).is_none() {
                return Written::Rejected(
                    self.native,
                    Error::Overflow {
                        base: head,
                        added: len,
                    }
                    .into(),
                );
            }
            'inline: {
                let mut stage = out.stage();
                let target = match stage.body().try_limit(len, 0) {
                    Ok(target) => target,
                    Err(_) => break 'inline,
                };
                if let Err(error) =
                    sark_http::payload::response::encoded::write::<true, _, _>(body, target)
                {
                    return Written::Rejected(self.native, Error::Build(error).into());
                }
                stage.commit();
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                if let Some(record) = self.capture.record() {
                    *record = sark_core::life::response::Record::Copied(
                        sark_http::owner::evidence::Copy {
                            read: len,
                            written: len,
                            cause: sark_http::owner::evidence::Cause::Inline,
                        },
                    );
                }
                return Written::Inline(self.native);
            }
            let body = match sark_http::payload::response::encoded::build::<
                _,
                o3::buffer::storage::Exact,
            >(body, limit)
            {
                Ok(value) => value,
                Err(error) => {
                    return Written::Rejected(self.native, Error::Build(error).into());
                }
            };
            if let Err(error) = super::identity(self.date.response, encoded) {
                return Written::Rejected(self.native, error.into());
            }
            return if body.as_ref().is_empty() {
                Written::Inline(self.native)
            } else {
                Written::External(Output::stage(self.native, body))
            };
        }
        let (head, encodings) = match crate::wire::response::framing::Padded::plan::<Status>(
            self.date.response,
            status,
            &fields,
            self.date.server,
            self.date.value,
        ) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
        };
        'inline: {
            let mut split = match out.try_split(head, limit) {
                Ok(split) => split,
                Err(_) => {
                    if head.checked_add(limit).is_none() {
                        return Written::Rejected(
                            self.native,
                            Error::Wire(crate::wire::response::Error::PlanOverflow {
                                current: head,
                                added: limit,
                            })
                            .into(),
                        );
                    }
                    break 'inline;
                }
            };
            let len = match sark_http::payload::response::encoded::write::<false, _, _>(
                body,
                split.body(),
            ) {
                Ok(len) => len,
                Err(error) => return Written::Rejected(self.native, Error::Build(error).into()),
            };
            if let Mode::Compress { gzip, required } = &mut self.mode {
                if *required || encodings == 0 {
                    let required = *required || !self.date.response.coding().identity();
                    match super::gzip::encode(&mut **gzip, split.body().into_mut(), required) {
                        Ok(sark_http::payload::compress::Output::Compressed(zipped)) => {
                            drop(split);
                            if let Err(error) = super::gzip::head::<Status, _>(
                                &mut out,
                                self.date,
                                status,
                                &fields,
                                zipped.len(),
                            ) {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output::<S>(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        Ok(sark_http::payload::compress::Output::Plain) => {}
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    }
                }
            }
            let encoded = {
                let mut writer = Writer::exact(split.head());
                match super::head::emit_framed_head::<Status, _, _, bool>(
                    &mut writer,
                    self.date,
                    status,
                    &fields,
                    crate::wire::response::framing::Padded(len),
                ) {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                }
            };
            if let Err(error) = split.try_commit() {
                let (expected, actual) = error.into_parts();
                return Written::Rejected(
                    self.native,
                    Error::Wire(crate::wire::response::Error::HeadLength {
                        expected: expected.get(),
                        actual,
                    })
                    .into(),
                );
            }
            if let Err(error) = super::identity(self.date.response, encoded) {
                return Written::Rejected(self.native, error.into());
            }
            if let Some(record) = self.capture.record() {
                *record =
                    sark_core::life::response::Record::Copied(sark_http::owner::evidence::Copy {
                        read: len,
                        written: len,
                        cause: sark_http::owner::evidence::Cause::Inline,
                    });
            }
            return Written::Inline(self.native);
        }
        let body = match sark_http::payload::response::encoded::build::<_, o3::buffer::storage::Owned>(
            body, limit,
        ) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, Error::Build(error).into()),
        };
        let body = if body.is_empty() {
            drop(body);
            o3::buffer::storage::Owned::default()
        } else {
            body
        };
        let len = body.len();
        match &mut self.mode {
            Mode::Plain => {
                let encoded = match super::head::emit_head::<Status, _, bool>(
                    &mut out, self.date, status, &fields, len,
                ) {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                };
                if let Err(error) = super::identity(self.date.response, encoded) {
                    return Written::Rejected(self.native, error.into());
                }
            }
            Mode::Compress {
                gzip,
                required: force,
            } => {
                let required = *force || !self.date.response.coding().identity();
                let encodings = match super::head::emit_fields::<Status>(
                    &mut out, self.date, status, &fields,
                ) {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                };
                let tail = match super::gzip::staged_tail(&mut out, self.date, len) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, error.into()),
                };
                if encodings != 0 {
                    if *force {
                        return Written::Rejected(
                            self.native,
                            Error::Encoding { actual: encodings }.into(),
                        );
                    }
                    tail.commit();
                } else {
                    match super::gzip::encode(&mut **gzip, body.as_ref(), required) {
                        Ok(sark_http::payload::compress::Output::Plain) => tail.commit(),
                        Ok(sark_http::payload::compress::Output::Compressed(zipped)) => {
                            drop(tail);
                            if let Err(error) = super::gzip::tail(&mut out, self.date, zipped.len())
                            {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::encoded_output::<S>(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    }
                }
            }
        }
        if body.as_ref().is_empty() {
            Written::Inline(self.native)
        } else {
            Written::External(Output::stage(self.native, body))
        }
    }
    fn stream<Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl sark_http::field::Source<sark_http::payload::response::headers::Application>,
        source: Option<S>,
    ) -> Self::Done {
        let omitted = match self.date.omission::<Status>(status) {
            Ok(frame) => frame,
            Err(error) => return Written::Rejected(self.native, error.into()),
        };
        let mut out = Writer::exact(self.native.get_mut().header());
        let frame = match (omitted, source) {
            (Some(frame), _) => frame,
            (None, None) => crate::wire::response::framing::Empty::Zero,
            (None, Some(stream)) => {
                if self.date.response.version() == sark_http::h1::head::line::Version::Ten {
                    return Written::Rejected(
                        self.native,
                        Error::StreamingVersion(sark_http::h1::head::line::Version::Ten).into(),
                    );
                }
                let encoded = match crate::wire::output::head::emit_framed_head::<Status, _, _, bool>(
                    &mut out,
                    self.date,
                    status,
                    &fields,
                    crate::wire::response::framing::Chunked,
                ) {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                };
                if matches!(self.mode, Mode::Compress { required, .. }
                        if required || !self.date.response.coding().identity())
                {
                    return Written::Rejected(
                        self.native,
                        Error::Compression(sark_http::payload::compress::Error::Unavailable).into(),
                    );
                }
                if let Err(error) = crate::wire::output::identity(self.date.response, encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                return {
                    match self.stream.insert(stream) {
                        Some(member) => Written::Stream(self.native, member),
                        None => Written::Inline(self.native),
                    }
                };
            }
        };
        match crate::wire::output::head::emit_framed_head::<Status, _, _, ()>(
            &mut out, self.date, status, &fields, frame,
        ) {
            Ok(_) => Written::Inline(self.native),
            Err(error) => Written::Rejected(self.native, Error::Wire(error).into()),
        }
    }
}

impl<'e, 'out, 'a, 'w, 'd: 'a + 'w, ID, W, P, K, M, G, C, E, A>
    Encoder<'e, 'd, Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
{
    fn encoded_output<'place, S>(
        mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        capture: &mut E,
        required: bool,
        zipped: sark_http::payload::compress::Frozen,
        read: usize,
    ) -> <Self as sark_http::payload::response::Destination<'place, 'd, S, ()>>::Stored
    where
        A: Destination<S>,
        E: Capture<A::Capture>,
    {
        use o3::buffer::write::Sink as _;
        let written = zipped.len();
        if let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Copied(sark_http::owner::evidence::Copy {
                read,
                written,
                cause: sark_http::owner::evidence::Cause::Compressed,
            });
        }
        if required
            && native
                .get_mut()
                .header()
                .write_slice(zipped.as_ref())
                .is_ok()
        {
            return Written::Inline(native);
        }
        Written::External(Output::stage(native, zipped))
    }
}

impl<'place, 'e, 'out, 'a, 'w, 'd: 'a + 'w, ID, W, P, K, M, G, C, E, A, S>
    sark_http::payload::response::Destination<'place, 'd, S, ()>
    for Encoder<'e, 'd, Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>, C, E, A>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    P: data::raw::Payload<'d>,
    K: Copy + 'd,
    M: exec::Mode,
    G: bound::Bound,
    C: Compression,
    E: Capture<A::Capture>,
    A: Destination<S>,
{
    type Place = (
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        &'e mut E,
    );
    type Stored = Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, P>, K, M, G>,
        (A::Key, A::Member),
    >;

    fn empty((native, _): Self::Place) -> Self::Stored {
        Written::Inline(native)
    }

    fn owned(
        (native, _): Self::Place,
        body: o3::buffer::storage::NonEmpty<Vec<u8>>,
    ) -> Self::Stored {
        Written::External(Output::stage(native, body))
    }

    fn allocated(
        (native, _): Self::Place,
        body: o3::buffer::storage::NonEmpty<o3::buffer::storage::Owned>,
    ) -> Self::Stored {
        Written::External(Output::stage(native, body.into_storage()))
    }

    fn shared<const COPIED: bool>(
        (native, capture): Self::Place,
        body: o3::buffer::storage::NonEmpty<o3::buffer::storage::Shared>,
    ) -> Self::Stored {
        if COPIED && let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Copied(
                sark_http::owner::evidence::Copy::borrowed(body.len().get()),
            );
        }
        Written::External(Output::stage(native, body))
    }

    fn retained<const INPUT: bool>(
        (native, capture): Self::Place,
        body: o3::buffer::segments::raw::Data<'d>,
    ) -> Self::Stored {
        if INPUT && let Some(record) = capture.record() {
            *record = sark_core::life::response::Record::Linked;
        }
        Written::External(Output::stage(native, body))
    }

    fn fixed<const DEFERRED: bool>(
        (native, _): Self::Place,
        body: o3::buffer::storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        let body = sark_http::payload::fixed::Body::new(body.into_storage());
        if DEFERRED {
            Written::Fixed(native, body)
        } else {
            Written::External(Output::stage(native, body))
        }
    }
}
