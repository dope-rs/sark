use crate::{
    route,
    wire::{
        Failure,
        response::{
            self, Context, Writer, consts,
            framing::{self, Framing as _},
        },
    },
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::{exec, reserve},
        listener::conn::{self, write::HEADER_CAPACITY},
        wire,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{
        resident::bound,
        segments, storage,
        write::{self, Sink as _, consume},
    },
    mem::slot,
};
use sark_core::{
    life::response::{Capture, Record},
    manifold::{self, task::response::StreamSlot},
};
use sark_http::{
    field,
    h1::head::{line::Version, request::Coding, response::Server},
    owner::evidence,
    payload::{
        compress::{self, Compression, Gzip},
        fixed,
        response::{
            Body, Content, Destination, dispatch, encoded,
            headers::{self, Application},
            status,
        },
    },
    request::Id,
};
use std::{convert::Infallible, ops::ControlFlow};

mod error;
pub use error::Error;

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

pub enum Written<'d, N, U, I = Infallible> {
    Inline(N),
    Fixed(N, fixed::Body<'d>),
    External(U),
    Stream(N, I),
    Rejected(N, Failure),
}

pub enum Mode<'a, C: Compression> {
    Plain,
    Compress { gzip: &'a mut C, required: bool },
}

impl<'a, C: Compression> Mode<'a, C> {
    pub fn new<const OPTIONAL: bool>(mode: route::Mode, coding: Coding, gzip: &'a mut C) -> Self {
        match mode {
            route::Mode::Plain => Self::Plain,
            route::Mode::Gzip if !OPTIONAL => Self::Plain,
            route::Mode::Gzip | route::Mode::RequiredGzip if !coding.gzip() => Self::Plain,
            route::Mode::Gzip => Self::Compress {
                gzip,
                required: false,
            },
            route::Mode::RequiredGzip => Self::Compress {
                gzip,
                required: true,
            },
        }
    }

    fn encode(gzip: &mut C, bytes: &[u8], required: bool) -> Result<compress::Output, Error> {
        if required {
            gzip.try_encode(bytes)
                .map(compress::Output::Compressed)
                .map_err(Error::Compression)
        } else {
            Ok(gzip.encode(bytes))
        }
    }
}

const ENTRIES: [headers::Entry<'_>; 2] = [
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"content-encoding")),
        field::literal!(field::Value::try_bytes(b"gzip")),
    ),
    headers::Entry::new(
        field::literal!(headers::Name::try_bytes(b"vary")),
        field::literal!(field::Value::try_bytes(b"Accept-Encoding")),
    ),
];
const FIELDS: headers::Group<'_> = field::literal!(headers::Group::try_new(
    &ENTRIES,
    b"content-encoding: gzip\r\nvary: Accept-Encoding\r\n",
));

#[derive(Clone, Copy)]
pub struct Headers<'a> {
    pub value: Option<&'a [u8; 29]>,
    pub server: Server,
    pub response: Context,
}

impl<'a> Headers<'a> {
    pub fn fields<Status: status::Source>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &impl field::Source<headers::Application>,
    ) -> Result<usize, response::Error> {
        out.put_status::<Status>(self.response.version(), status)?;
        out.fields(fields)
    }

    fn tail(self, out: &mut Writer<'_>, len: usize) -> Result<(), response::Error> {
        framing::Length(len).write(out)?;
        out.end_head(self.response, self.value, self.server)
    }

    pub fn head<
        Status: status::Source,
        H: field::Source<headers::Application>,
        C: response::Count,
    >(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        len: usize,
    ) -> Result<C, response::Error> {
        self.framed::<Status, _, _, _>(out, status, fields, framing::Length(len))
    }

    fn framed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        F: framing::Framing,
        C: response::Count,
    >(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        frame: F,
    ) -> Result<C, response::Error> {
        out.put_status::<Status>(self.response.version(), status)?;
        let count = out.fields(fields)?;
        frame.write(out)?;
        out.end_head(self.response, self.value, self.server)?;
        Ok(count)
    }

    pub fn stage<'writer, 'out>(
        self,
        out: &'writer mut Writer<'out>,
        len: usize,
    ) -> Result<write::raw::Stage<'writer, 'out, &'out mut usize>, Error> {
        let base = out.len();
        let mut tail = out.stage();
        self.tail(&mut Writer::exact(tail.body()), len)
            .map_err(|error| match error {
                response::Error::WriteCapacity { required, actual } => {
                    response::Error::WriteCapacity {
                        required: base + required,
                        actual: base + actual,
                    }
                }
                response::Error::WriteOverflow { current, added } => {
                    response::Error::WriteOverflow {
                        current: base + current,
                        added,
                    }
                }
                error => error,
            })?;
        Ok(tail)
    }

    pub fn compressed(self, out: &mut Writer<'_>, len: usize) -> Result<(), Error> {
        out.group(&FIELDS, ())?;
        self.tail(out, len)?;
        Ok(())
    }

    fn gzip<Status: status::Source, H: field::Source<headers::Application>>(
        self,
        out: &mut Writer<'_>,
        status: Status::Value,
        fields: &H,
        len: usize,
    ) -> Result<(), Error> {
        let count = self.fields::<Status>(out, status, fields)?;
        let count = out.group(&FIELDS, count)?;
        self.tail(out, len)?;
        if count != 1 {
            return Err(Error::Encoding { actual: count });
        }
        Ok(())
    }

    pub fn write(
        self,
        prefix: &[u8],
        body: &[u8],
        mut out: write::raw::Slice<'_, &mut usize>,
    ) -> Result<(), consume::Error> {
        let server = match self.server {
            Server::Include => consts::SERVER,
            Server::Omit => &[],
        };
        let (name, value, end): (&[u8], &[u8], &[u8]) = match self.value {
            Some(date) => (consts::DATE, date, b"\r\n\r\n"),
            None => (&[], &[], consts::CRLF),
        };
        out.write_slices([
            self.response.version().as_bytes(),
            prefix,
            self.response.connection_field(),
            server,
            name,
            value,
            end,
            body,
        ])
    }

    pub fn identity(self, encoded: bool) -> Result<(), Error> {
        if encoded || self.response.coding().identity() {
            Ok(())
        } else {
            Err(Error::NotAcceptable(self.response.coding()))
        }
    }

    pub fn omission<Status: status::Source>(
        self,
        status: Status::Value,
    ) -> Result<Option<framing::Empty>, Error> {
        let status = Status::code(status);
        if status.is_info() {
            return Err(Error::Informational(status));
        }
        Ok(
            match Content::new(self.response.method(), status.as_u16()) {
                Content::Forbidden | Content::Suppressed => Some(framing::Empty::Unframed),
                Content::Empty => Some(framing::Empty::Zero),
                Content::Tunnel => return Err(Error::Tunnel(status)),
                Content::Allowed => None,
            },
        )
    }
}

pub struct Encoder<'e, 'd, N, C: Compression, E, A, const POLLED: bool> {
    pub native: N,
    pub date: Headers<'e>,
    pub mode: Mode<'e, C>,
    pub id: Option<Id<'d>>,
    pub capture: &'e mut E,
    pub stream: A,
}

type Empty<'out, 'a, 'w, 'd, ID, W, B, K, M, G> =
    slot::Occupied<'out, conn::write::raw::Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>>;
type Full<'out, 'a, 'w, 'd, ID, W, B, K, M, G> = slot::Occupied<
    'out,
    conn::write::raw::Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true>,
>;

impl<
    'e,
    'req,
    'out,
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
    for Encoder<
        'e,
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        C,
        E,
        A,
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
{
    type Done = Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        (Key, Member),
    >;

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
        if let Some(frame) = match self.date.omission::<Status>(status) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match self
                .date
                .framed::<Status, _, _, ()>(&mut out, status, &fields, frame)
            {
                Ok(_) => Written::Inline(self.native),
                Err(error) => Written::Rejected(self.native, Error::Wire(error).into()),
            };
        }
        match &mut self.mode {
            Mode::Plain => {
                let mut out = Writer::exact(self.native.get_mut().header());
                let encoded =
                    match self
                        .date
                        .head::<Status, _, bool>(&mut out, status, &fields, body.len())
                    {
                        Ok(value) => value,
                        Err(error) => {
                            return Written::Rejected(self.native, Error::Wire(error).into());
                        }
                    };
                if B::INLINE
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
                        if let Err(error) = self.date.identity(encoded) {
                            return Written::Rejected(self.native, error.into());
                        }
                        if !POLLED && let Some(record) = self.capture.record() {
                            *record = Record::Copied(evidence::Copy {
                                read: raw.len(),
                                written: raw.len(),
                                cause: evidence::Cause::Inline,
                            });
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
                if let Err(error) = self.date.identity(encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                B::store::<false, S, Self>(body, (self.native, self.capture), self.id)
            }
            Mode::Compress {
                gzip,
                required: force,
            } => {
                let required = *force || !self.date.response.coding().identity();
                let mut out = Writer::exact(self.native.get_mut().header());
                let count = match self.date.fields::<Status>(&mut out, status, &fields) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
                };
                let mut tail = match self.date.stage(&mut out, body.len()) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, error.into()),
                };
                if count != 0 {
                    if *force {
                        return Written::Rejected(
                            self.native,
                            Error::Encoding { actual: count }.into(),
                        );
                    }
                } else if let Some(raw) = body.as_slice() {
                    let read = raw.len();
                    match Mode::encode(&mut **gzip, raw, required) {
                        Ok(compress::Output::Plain) => {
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
                                ControlFlow::Break(written) => {
                                    if !POLLED && let Some(record) = self.capture.record() {
                                        *record = Record::Copied(evidence::Copy {
                                            read: written,
                                            written,
                                            cause: evidence::Cause::Inline,
                                        });
                                    }
                                    Written::Inline(self.native)
                                }
                                ControlFlow::Continue(body) => B::store::<false, S, Self>(
                                    body,
                                    (self.native, self.capture),
                                    self.id,
                                ),
                            };
                        }
                        Ok(compress::Output::Compressed(zipped)) => {
                            drop(tail);
                            if let Err(error) = self.date.compressed(&mut out, zipped.len()) {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::compressed(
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
                        Error::Compression(compress::Error::Unavailable).into(),
                    );
                }
                tail.commit();
                let body = match body.try_prepare() {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Owner(error).into());
                    }
                };
                B::store::<true, S, Self>(body, (self.native, self.capture), self.id)
            }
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
            let mut out = Writer::exact(self.native.get_mut().header());
            match self
                .date
                .framed::<Status, _, _, ()>(&mut out, status, &fields, frame)
            {
                Ok(value) => value,
                Err(error) => {
                    return Written::Rejected(self.native, Error::Wire(error).into());
                }
            };
            return Written::Inline(self.native);
        }
        let mut out = Writer::exact(self.native.get_mut().header());
        let encoded = match self
            .date
            .head::<Status, _, bool>(&mut out, status, &fields, body.len())
        {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, Error::Wire(error).into()),
        };
        if let Err(error) = self.date.identity(encoded) {
            return Written::Rejected(self.native, error.into());
        }
        Written::Fixed(self.native, body)
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        if let Some(frame) = match self.date.omission::<Status>(status) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, error.into()),
        } {
            let mut out = Writer::exact(self.native.get_mut().header());
            return match self
                .date
                .framed::<Status, _, _, ()>(&mut out, status, &fields, frame)
            {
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
                    let encoded = match self
                        .date
                        .head::<Status, _, bool>(&mut out, status, &fields, len)
                    {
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
                    let count = match self.date.fields::<Status>(&mut out, status, &fields) {
                        Ok(value) => value,
                        Err(error) => {
                            return Written::Rejected(self.native, Error::Wire(error).into());
                        }
                    };
                    let base = out.len();
                    let mut tail = match self.date.stage(&mut out, len) {
                        Ok(value) => value,
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    };
                    let head = base + tail.body().len();
                    if count != 0 {
                        if *force {
                            return Written::Rejected(
                                self.native,
                                Error::Encoding { actual: count }.into(),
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
                                if let Err(error) = encoded::write::<true, _, _>(body, target) {
                                    return Written::Rejected(
                                        self.native,
                                        Error::Build(error).into(),
                                    );
                                }
                                let zipped =
                                    Mode::encode(&mut **gzip, stage.body().into_mut(), required);
                                stage.commit();
                                zipped
                            } {
                                Ok(compress::Output::Plain) => {
                                    tail.commit();
                                    if !POLLED && let Some(record) = self.capture.record() {
                                        *record = Record::Copied(evidence::Copy {
                                            read: len,
                                            written: len,
                                            cause: evidence::Cause::Inline,
                                        });
                                    }
                                    return Written::Inline(self.native);
                                }
                                Ok(compress::Output::Compressed(value)) => value,
                                Err(error) => {
                                    return Written::Rejected(self.native, error.into());
                                }
                            };
                            drop(tail);
                            if let Err(error) = self.date.compressed(&mut out, zipped.len()) {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::compressed(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        let body = match encoded::build::<_, storage::Exact>(body, limit) {
                            Ok(value) => value,
                            Err(error) => {
                                return Written::Rejected(self.native, Error::Build(error).into());
                            }
                        };
                        let zipped = match Mode::encode(&mut **gzip, body.as_ref(), required) {
                            Ok(compress::Output::Plain) => {
                                tail.commit();
                                if body.as_ref().is_empty() {
                                    return Written::Inline(self.native);
                                }
                                return Written::External(conn::write::raw::Output::stage(self.native, body));
                            }
                            Ok(compress::Output::Compressed(value)) => value,
                            Err(error) => return Written::Rejected(self.native, error.into()),
                        };
                        drop(body);
                        drop(tail);
                        if let Err(error) = self.date.compressed(&mut out, zipped.len()) {
                            return Written::Rejected(self.native, error.into());
                        }
                        return Self::compressed(self.native, self.capture, required, zipped, len);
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
                if let Err(error) = encoded::write::<true, _, _>(body, target) {
                    return Written::Rejected(self.native, Error::Build(error).into());
                }
                stage.commit();
                if let Err(error) = self.date.identity(encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                if !POLLED && let Some(record) = self.capture.record() {
                    *record = Record::Copied(evidence::Copy {
                        read: len,
                        written: len,
                        cause: evidence::Cause::Inline,
                    });
                }
                return Written::Inline(self.native);
            }
            let body = match encoded::build::<_, storage::Exact>(body, limit) {
                Ok(value) => value,
                Err(error) => {
                    return Written::Rejected(self.native, Error::Build(error).into());
                }
            };
            if let Err(error) = self.date.identity(encoded) {
                return Written::Rejected(self.native, error.into());
            }
            return if body.as_ref().is_empty() {
                Written::Inline(self.native)
            } else {
                Written::External(conn::write::raw::Output::stage(self.native, body))
            };
        }
        let (head, count) = match framing::Padded::plan::<Status>(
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
                            Error::Wire(response::Error::PlanOverflow {
                                current: head,
                                added: limit,
                            })
                            .into(),
                        );
                    }
                    break 'inline;
                }
            };
            let len = match encoded::write::<false, _, _>(body, split.body()) {
                Ok(len) => len,
                Err(error) => return Written::Rejected(self.native, Error::Build(error).into()),
            };
            if let Mode::Compress { gzip, required } = &mut self.mode {
                if *required || count == 0 {
                    let required = *required || !self.date.response.coding().identity();
                    match Mode::encode(&mut **gzip, split.body().into_mut(), required) {
                        Ok(compress::Output::Compressed(zipped)) => {
                            drop(split);
                            if let Err(error) =
                                self.date
                                    .gzip::<Status, _>(&mut out, status, &fields, zipped.len())
                            {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::compressed(
                                self.native,
                                self.capture,
                                required,
                                zipped,
                                len,
                            );
                        }
                        Ok(compress::Output::Plain) => {}
                        Err(error) => return Written::Rejected(self.native, error.into()),
                    }
                }
            }
            let encoded = {
                let mut writer = Writer::exact(split.head());
                match self.date.framed::<Status, _, _, bool>(
                    &mut writer,
                    status,
                    &fields,
                    framing::Padded(len),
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
                    Error::Wire(response::Error::HeadLength {
                        expected: expected.get(),
                        actual,
                    })
                    .into(),
                );
            }
            if let Err(error) = self.date.identity(encoded) {
                return Written::Rejected(self.native, error.into());
            }
            if !POLLED && let Some(record) = self.capture.record() {
                *record = Record::Copied(evidence::Copy {
                    read: len,
                    written: len,
                    cause: evidence::Cause::Inline,
                });
            }
            return Written::Inline(self.native);
        }
        let body = match encoded::build::<_, storage::Owned>(body, limit) {
            Ok(value) => value,
            Err(error) => return Written::Rejected(self.native, Error::Build(error).into()),
        };
        let body = if body.is_empty() {
            drop(body);
            storage::Owned::default()
        } else {
            body
        };
        let len = body.len();
        match &mut self.mode {
            Mode::Plain => {
                let encoded = match self
                    .date
                    .head::<Status, _, bool>(&mut out, status, &fields, len)
                {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                };
                if let Err(error) = self.date.identity(encoded) {
                    return Written::Rejected(self.native, error.into());
                }
            }
            Mode::Compress {
                gzip,
                required: force,
            } => {
                let required = *force || !self.date.response.coding().identity();
                let count = match self.date.fields::<Status>(&mut out, status, &fields) {
                    Ok(value) => value,
                    Err(error) => {
                        return Written::Rejected(self.native, Error::Wire(error).into());
                    }
                };
                let tail = match self.date.stage(&mut out, len) {
                    Ok(value) => value,
                    Err(error) => return Written::Rejected(self.native, error.into()),
                };
                if count != 0 {
                    if *force {
                        return Written::Rejected(
                            self.native,
                            Error::Encoding { actual: count }.into(),
                        );
                    }
                    tail.commit();
                } else {
                    match Mode::encode(&mut **gzip, body.as_ref(), required) {
                        Ok(compress::Output::Plain) => tail.commit(),
                        Ok(compress::Output::Compressed(zipped)) => {
                            drop(tail);
                            if let Err(error) = self.date.compressed(&mut out, zipped.len()) {
                                return Written::Rejected(self.native, error.into());
                            }
                            return Self::compressed(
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
            Written::External(conn::write::raw::Output::stage(self.native, body))
        }
    }
    fn stream<Status: status::Source>(
        mut self,
        status: Status::Value,
        fields: impl field::Source<Application>,
        source: Option<S>,
    ) -> Self::Done {
        let omitted = match self.date.omission::<Status>(status) {
            Ok(frame) => frame,
            Err(error) => return Written::Rejected(self.native, error.into()),
        };
        let mut out = Writer::exact(self.native.get_mut().header());
        let frame = match (omitted, source) {
            (Some(frame), _) => frame,
            (None, None) => framing::Empty::Zero,
            (None, Some(stream)) => {
                if self.date.response.version() == Version::Ten {
                    return Written::Rejected(
                        self.native,
                        Error::StreamingVersion(Version::Ten).into(),
                    );
                }
                let encoded = match self.date.framed::<Status, _, _, bool>(
                    &mut out,
                    status,
                    &fields,
                    framing::Chunked,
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
                        Error::Compression(compress::Error::Unavailable).into(),
                    );
                }
                if let Err(error) = self.date.identity(encoded) {
                    return Written::Rejected(self.native, error.into());
                }
                return {
                    match self.stream.insert(Some(stream)) {
                        Some(member) => Written::Stream(self.native, member),
                        None => Written::Inline(self.native),
                    }
                };
            }
        };
        match self
            .date
            .framed::<Status, _, _, ()>(&mut out, status, &fields, frame)
        {
            Ok(_) => Written::Inline(self.native),
            Err(error) => Written::Rejected(self.native, Error::Wire(error).into()),
        }
    }
}

impl<'e, 'out, 'a, 'w, 'd: 'a + 'w, ID, W, P, K, M, G, C, E, A, const POLLED: bool>
    Encoder<
        'e,
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        C,
        E,
        A,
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
{
    fn compressed<I>(
        mut native: Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        capture: &mut E,
        required: bool,
        zipped: compress::Frozen,
        read: usize,
    ) -> Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        I,
    >
    where
        E: Capture<dispatch::Sync>,
    {
        let written = zipped.len();
        if !POLLED && let Some(record) = capture.record() {
            *record = Record::Copied(evidence::Copy {
                read,
                written,
                cause: evidence::Cause::Compressed,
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
        Written::External(conn::write::raw::Output::stage(native, zipped))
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
    for Encoder<
        'e,
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        C,
        E,
        A,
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
{
    type Place = (
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        &'e mut E,
    );
    type Stored = Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        Full<'out, 'a, 'w, 'd, ID, W, manifold::Content<'d, P>, K, M, G>,
        (Key, Member),
    >;

    fn empty((native, _): Self::Place) -> Self::Stored {
        Written::Inline(native)
    }

    fn owned((native, _): Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored {
        Written::External(conn::write::raw::Output::stage(native, body))
    }

    fn allocated(
        (native, _): Self::Place,
        body: storage::NonEmpty<storage::Owned>,
    ) -> Self::Stored {
        Written::External(conn::write::raw::Output::stage(native, body.into_storage()))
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
        Written::External(conn::write::raw::Output::stage(native, body))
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
        Written::External(conn::write::raw::Output::stage(native, body))
    }

    fn fixed<const DEFERRED: bool>(
        (native, _): Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored {
        let body = fixed::Body::new(body.into_storage());
        if DEFERRED {
            Written::Fixed(native, body)
        } else {
            Written::External(conn::write::raw::Output::stage(native, body))
        }
    }
}
