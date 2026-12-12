//! HTTP/1 message framing and final admission plans.

use core::num::NonZero;

use crate::{
    field::text::Ascii,
    h1::{
        field::{self, expect},
        head::line::Version,
        switch, target,
    },
    payload::response::{Content, Method},
    request::{self, span},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    ContentLengthWithTransferEncoding,
    UnframedRequestTransferEncoding,
    Http10TransferEncoding,
    ForbiddenResponseFraming,
    SuccessfulConnectIsTransition,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Response {
    Framing(Error),
    Transition(switch::Error),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RequestError {
    Authority(target::Error),
    Framing(Error),
    Expectation(expect::Error),
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Transfer {
    None,
    Chunked,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Message {
    content_length: Option<usize>,
    transfer: Transfer,
}

impl Message {
    pub const fn new(length: Option<usize>, transfer: Transfer) -> Self {
        Self {
            content_length: length,
            transfer,
        }
    }
}

/// Borrow-free state for fields that determine message framing.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Fields(State);

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum State {
    #[default]
    Empty,
    Length(usize),
    Coding(field::Transfer),
}

impl Fields {
    fn admit_length(self) -> Result<(), field::Error> {
        match self.0 {
            State::Empty => Ok(()),
            State::Length(_) => Err(field::Error::DuplicateContentLength),
            State::Coding(_) => Err(field::Error::ContentLengthWithTransferEncoding),
        }
    }

    pub fn try_length(self, value: &[u8]) -> Result<Self, field::Error> {
        self.admit_length()?;
        let length = Ascii::new(crate::field::Error::trim_ows(value))
            .parse_usize()
            .map_err(field::Error::InvalidContentLength)?;
        Ok(Self(State::Length(length)))
    }

    /// Commits a Content-Length already parsed by a scanner's specialized
    /// integer fast path.
    pub fn try_set(self, length: usize) -> Result<Self, field::Error> {
        self.admit_length()?;
        Ok(Self(State::Length(length)))
    }

    fn transfer(self) -> Result<field::Transfer, field::Error> {
        match self.0 {
            State::Empty => Ok(field::Transfer::default()),
            State::Length(_) => Err(field::Error::ContentLengthWithTransferEncoding),
            State::Coding(transfer) => Ok(transfer),
        }
    }

    pub fn try_coding(self, value: &[u8]) -> Result<Self, field::Error> {
        let transfer = self
            .transfer()?
            .parse(value)
            .map_err(field::Error::InvalidTransferEncoding)?;
        Ok(Self(State::Coding(transfer)))
    }

    /// Commits one field value already validated by a scanner's specialized
    /// Transfer-Encoding path.
    pub fn try_append(self, value: field::Transfer) -> Result<Self, field::Error> {
        let transfer = self
            .transfer()?
            .try_join(value)
            .map_err(field::Error::InvalidTransferEncoding)?;
        Ok(Self(State::Coding(transfer)))
    }

    pub const fn length(self) -> Option<usize> {
        match self.0 {
            State::Length(length) => Some(length),
            _ => None,
        }
    }

    pub const fn has_coding(self) -> bool {
        matches!(self.0, State::Coding(_))
    }

    pub const fn is_chunked(self) -> bool {
        matches!(self.0, State::Coding(transfer) if transfer.is_chunked())
    }

    pub(in crate::h1) const fn has_other(self) -> bool {
        matches!(self.0, State::Coding(transfer) if transfer.has_other())
    }

    pub const fn finish(self) -> Message {
        match self.0 {
            State::Empty => Message::new(None, Transfer::None),
            State::Length(length) => Message::new(Some(length), Transfer::None),
            State::Coding(transfer) => Message::new(None, transfer.framing()),
        }
    }

    pub(in crate::h1) fn request(self, version: Version) -> Result<(RequestBody, bool), Error> {
        match self.0 {
            State::Empty => Ok((RequestBody::Empty, false)),
            State::Length(length) => Ok((RequestBody::from_length(length), false)),
            State::Coding(_) if version == Version::Ten => Err(Error::Http10TransferEncoding),
            State::Coding(coding) if coding.is_chunked() => {
                Ok((RequestBody::Chunked, coding.has_other()))
            }
            State::Coding(_) => Err(Error::UnframedRequestTransferEncoding),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestBody<B = NonZero<usize>> {
    Empty,
    Fixed(B),
    Chunked,
}

impl RequestBody {
    const fn from_length(length: usize) -> Self {
        match NonZero::new(length) {
            Some(bytes) => Self::Fixed(bytes),
            None => Self::Empty,
        }
    }
}

/// The protocol-semantic result required before routing may commit an HTTP/1
/// response. It owns only compact metadata; all byte views remain derived from
/// the retained request owner through [`target::Target`] spans.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Admission<T = target::Target, A = target::Source> {
    target: T,
    authority: A,
    body: RequestBody,
    expectation: expect::Decision,
}

impl<T: Copy, A: Copy> Admission<T, A> {
    pub(in crate::h1) const fn new(
        target: T,
        auth: A,
        body: RequestBody,
        expect: expect::Decision,
    ) -> Self {
        Self {
            target,
            authority: auth,
            body,
            expectation: expect,
        }
    }

    pub const fn body(self) -> RequestBody {
        self.body
    }

    pub const fn expectation(self) -> expect::Decision {
        self.expectation
    }
}

impl Admission {
    pub(in crate::h1) fn from_fields(
        fields: Fields,
        expect: expect::State,
        target: target::Target,
        auth: target::Source,
        version: Version,
    ) -> Result<Self, RequestError> {
        let (body, _) = fields.request(version).map_err(RequestError::Framing)?;
        let expect = expect
            .for_version(version, body)
            .map_err(RequestError::Expectation)?;
        Ok(Self::new(target, auth, body, expect))
    }

    pub const fn target(self) -> target::Target {
        self.target
    }

    pub const fn authority(self) -> target::Source {
        self.authority
    }

    pub fn layout(
        self,
        target: span::Span,
        host: Option<span::Span>,
    ) -> Result<request::Layout, target::Error> {
        let span = match self.authority {
            target::Source::Host => host.ok_or(target::Error::InvalidHost)?,
            target::Source::Target => self
                .target
                .authority()
                .ok_or(target::Error::InvalidTarget)?,
            target::Source::Empty => return Err(target::Error::EmptyAuthority),
        };
        let (form, peer, route) = self.target.projection(span);
        request::Layout::try_new(form, target, peer, route).map_err(target::Error::Layout)
    }

    pub fn admit(
        fields: Fields,
        auth: target::Request,
        expect: expect::State,
        target: target::Target,
        version: Version,
        policy: target::Policy,
    ) -> Result<Self, RequestError> {
        let source = auth
            .finish(target, version, policy)
            .map_err(RequestError::Authority)?;
        Self::from_fields(fields, expect, target, source, version)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResponseBody {
    None,
    Fixed(usize),
    Chunked,
    UntilEof,
    Empty(Empty),
}

/// Borrow-free transport decision produced at the same boundary as response
/// framing. Consumers never need to traverse materialized headers again.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct Control {
    keep_alive_timeout_secs: u64,
    connection: field::Connection,
    reuse: Reuse,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Reuse {
    Close = 1,
    Reusable = 2,
    Timed = 3,
}

impl Control {
    pub const fn new(
        version: Version,
        status: u16,
        body: ResponseBody,
        conn: field::Connection,
        peer: field::KeepAlive,
    ) -> Self {
        let (secs, reuse) = if status == 101
            || !conn.can_persist(version)
            || conn.is_upgrade()
            || matches!(
                body,
                ResponseBody::UntilEof | ResponseBody::Empty(Empty::UntilEof)
            ) {
            (0, Reuse::Close)
        } else {
            match peer.timeout_secs() {
                Some(timeout) => (timeout, Reuse::Timed),
                None => (0, Reuse::Reusable),
            }
        };
        Self {
            keep_alive_timeout_secs: secs,
            connection: conn,
            reuse,
        }
    }

    pub const fn connection(self) -> field::Connection {
        self.connection
    }

    pub const fn is_reusable(self) -> bool {
        matches!(self.reuse, Reuse::Reusable | Reuse::Timed)
    }

    pub const fn timeout(self) -> Option<u64> {
        match self.reuse {
            Reuse::Timed => Some(self.keep_alive_timeout_secs),
            Reuse::Close | Reuse::Reusable => None,
        }
    }
}

/// Complete semantic result of admitting one HTTP/1 response head.
/// A protocol switch is not an HTTP message body and therefore cannot be
/// accidentally consumed by a normal body decoder.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Informational,
    Message(ResponseBody),
    Switch(switch::Kind),
}

/// Wire framing that still has to be consumed for a response whose status
/// semantics require the decoded content to remain empty (currently 205).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Empty {
    Fixed,
    Chunked,
    UntilEof,
}

impl Message {
    pub(in crate::h1) fn try_version(self, version: Version) -> Result<Self, Error> {
        if version == Version::Ten && !matches!(self.transfer, Transfer::None) {
            return Err(Error::Http10TransferEncoding);
        }
        Ok(self)
    }

    const fn is_unframed(self) -> bool {
        self.content_length.is_none() && matches!(self.transfer, Transfer::None)
    }

    pub const fn request(self) -> Result<RequestBody, Error> {
        if !matches!(self.transfer, Transfer::None) {
            if self.content_length.is_some() {
                return Err(Error::ContentLengthWithTransferEncoding);
            }
            return match self.transfer {
                Transfer::Chunked => Ok(RequestBody::Chunked),
                Transfer::Other => Err(Error::UnframedRequestTransferEncoding),
                Transfer::None => Ok(RequestBody::Empty),
            };
        }
        Ok(match self.content_length {
            None => RequestBody::Empty,
            Some(length) => RequestBody::from_length(length),
        })
    }

    pub const fn response(self, request: Method, status: u16) -> Result<ResponseBody, Error> {
        self.for_content(Content::new(request, status))
    }

    pub(in crate::h1) const fn for_content(self, content: Content) -> Result<ResponseBody, Error> {
        if self.content_length.is_some() && !matches!(self.transfer, Transfer::None) {
            return Err(Error::ContentLengthWithTransferEncoding);
        }
        match content {
            Content::Forbidden => {
                if !self.is_unframed() {
                    return Err(Error::ForbiddenResponseFraming);
                }
                return Ok(ResponseBody::None);
            }
            Content::Suppressed => return Ok(ResponseBody::None),
            Content::Tunnel => return Err(Error::SuccessfulConnectIsTransition),
            Content::Empty => {
                if !matches!(self.content_length, None | Some(0)) {
                    return Err(Error::ForbiddenResponseFraming);
                }
                let empty = match self.transfer {
                    Transfer::None if matches!(self.content_length, Some(0)) => Empty::Fixed,
                    Transfer::None => Empty::UntilEof,
                    Transfer::Chunked => Empty::Chunked,
                    Transfer::Other => Empty::UntilEof,
                };
                return Ok(ResponseBody::Empty(empty));
            }
            Content::Allowed => {}
        }
        Ok(match (self.transfer, self.content_length) {
            (Transfer::Chunked, _) => ResponseBody::Chunked,
            (Transfer::Other, _) | (Transfer::None, None) => ResponseBody::UntilEof,
            (Transfer::None, Some(length)) => ResponseBody::Fixed(length),
        })
    }
}

/// Single parser-neutral response commit point for body framing and protocol
/// transitions. Callers must carry the returned plan through their transport
/// submission barrier before entering raw duplex mode.
impl Outcome {
    pub const fn admit(
        request: Method,
        intent: switch::Intent,
        status: u16,
        framing: Message,
        conn: field::Connection,
        upgrade: Option<switch::Selection>,
    ) -> Result<Self, Response> {
        if status == 101 {
            return match intent {
                switch::Intent::Upgrade => {
                    if !conn.is_upgrade() {
                        Err(Response::Transition(
                            switch::Error::MissingConnectionUpgrade,
                        ))
                    } else if upgrade.is_none() {
                        Err(Response::Transition(switch::Error::MissingSelection))
                    } else if !framing.is_unframed() {
                        Err(Response::Framing(Error::ForbiddenResponseFraming))
                    } else {
                        Ok(Self::Switch(switch::Kind::Upgrade))
                    }
                }
                switch::Intent::None | switch::Intent::Connect => {
                    Err(Response::Transition(switch::Error::UnexpectedSwitch))
                }
            };
        }

        if status < 200 {
            if !framing.is_unframed() {
                return Err(Response::Framing(Error::ForbiddenResponseFraming));
            }
            return Ok(Self::Informational);
        }

        if matches!(intent, switch::Intent::Connect) && status < 300 {
            return Ok(Self::Switch(switch::Kind::Connect));
        }

        match framing.response(request, status) {
            Ok(body) => Ok(Self::Message(body)),
            Err(error) => Err(Response::Framing(error)),
        }
    }
}

const _: () = assert!(core::mem::size_of::<Fields>() <= 3 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Admission>() <= 7 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Control>() == 16);
const _: () = assert!(core::mem::size_of::<Option<Control>>() == 16);
