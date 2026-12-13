use std::num::NonZero;

use line::error;

use crate::http::{
    field::head::Name,
    h1::{
        field::{self, Connection, KeepAlive},
        framing,
        head::{
            Boundary, Limit, ParseError, Semantic, line,
            response::{
                Admitted,
                fields::{Fields, Flags},
            },
            state,
            tail::Tail,
        },
        switch,
    },
    payload::response::{Content, Method, headers::list, status::Code},
};
use crate::request::span;

#[derive(Clone, Copy)]
pub struct Parts {
    content: Content,
    coding: super::Coding,
    pub framing: framing::Message,
    pub connection: Connection,
    pub keep_alive: KeepAlive,
    pub upgrade: Option<span::Span>,
    status: line::Status,
    tail: Tail,
}

#[derive(Clone, Copy)]
pub(in crate::http::h1::head) struct Start {
    content: Content,
    status: line::Status,
    fields: u32,
}

impl Start {
    pub(super) fn from(line: line::Response<'_>, request: Method) -> Result<Self, Boundary> {
        let fields = Boundary::fields(line.end())?;
        let status = line.status;
        Ok(Self {
            content: Content::new(request, status.code.as_u16()),
            status,
            fields,
        })
    }
}

impl Parts {
    pub fn collect<'a>(
        mut source: &'a [u8],
        request: Method,
        fields: &mut list::List<'_>,
    ) -> Result<Option<(Self, &'a [u8])>, ParseError<list::Error>> {
        let mut parser = state::State::<Self>::new(request, Limit::RESPONSE);
        while let Some(field) = parser.read(&mut source)? {
            fields.try_entry(field).map_err(ParseError::Sink)?;
        }
        Ok(parser.parts().map(|parts| (parts, source)))
    }

    pub const fn version(self) -> line::Version {
        self.status.version
    }

    pub const fn status(self) -> Code {
        self.status.code
    }

    pub const fn fields(self) -> span::Span {
        self.tail.fields()
    }

    pub const fn wire_len(self) -> NonZero<u32> {
        self.tail.wire_len()
    }

    /// Finishes response framing and connection reuse without retaining the
    /// wire owner or materializing fields.
    pub fn admit(self) -> Result<Admitted, framing::Error> {
        let body = self.framing.for_content(self.content)?;
        Ok(Admitted {
            coding: self.coding,
            body,
            control: framing::Control::new(
                self.status.version,
                self.status.code.as_u16(),
                body,
                self.connection,
                self.keep_alive,
            ),
            wire: self.wire_len(),
            status: self.status,
        })
    }
}

impl state::Kind for Parts {
    type Input = Method;
    type Start = Start;
    type Fields = Fields;

    fn start<const CLOSED: bool, E>(
        method: Method,
        bytes: &[u8],
    ) -> Result<line::Progress<Start>, ParseError<E>> {
        let progress = match line::Response::progress::<CLOSED>(bytes) {
            Ok(progress) => progress,
            Err(error::Response::Syntax) => return Err(ParseError::invalid()),
            Err(error::Response::Status(cause)) => {
                return Err(ParseError::Semantic(Semantic::Status(cause)));
            }
        };
        Ok(match progress {
            line::Progress::Complete(line) => {
                line::Progress::Complete(Start::from(line, method).map_err(ParseError::Boundary)?)
            }
            line::Progress::Partial(cursor) => line::Progress::Partial(cursor),
        })
    }

    fn fields(start: &Start) -> u32 {
        start.fields
    }

    fn observe(
        start: &Start,
        mut fields: Fields,
        field: &field::Entry<'_>,
    ) -> Result<Fields, Semantic> {
        match field.kind() {
            Name::Regular if field.name().eq_ignore_ascii_case(b"content-encoding") => {
                fields.coding = fields.coding.observe(field.value());
            }
            Name::ContentLength if start.content != Content::Tunnel => {
                fields.framing = fields
                    .framing
                    .try_length(field.value())
                    .map_err(Semantic::Field)?;
            }
            Name::TransferEncoding if start.content != Content::Tunnel => {
                fields.framing = fields
                    .framing
                    .try_coding(field.value())
                    .map_err(Semantic::Field)?;
            }
            Name::Connection => {
                fields.connection = fields
                    .connection
                    .try_push(field.value())
                    .map_err(Semantic::Connection)?;
            }
            Name::KeepAlive => {
                if let Some(timeout) = KeepAlive::parse(fields.timeout(), field.value()) {
                    fields.timeout_secs = timeout;
                    fields.flags.insert(Flags::TIMEOUT);
                }
            }
            Name::Upgrade => {
                switch::Offers::validate(field.value()).map_err(Semantic::Upgrade)?;
                if !fields.flags.contains(Flags::UPGRADE_AMBIGUOUS) {
                    if fields.upgrade.is_some() {
                        fields.upgrade = None;
                        fields.flags.insert(Flags::UPGRADE_AMBIGUOUS);
                    } else {
                        fields.upgrade = Some(field.value_span());
                    }
                }
            }
            Name::Invalid
            | Name::ContentLength
            | Name::TransferEncoding
            | Name::Method
            | Name::Scheme
            | Name::Path
            | Name::Status
            | Name::Authority
            | Name::Protocol
            | Name::Host
            | Name::Expect
            | Name::AcceptEncoding
            | Name::Te
            | Name::ProxyConnection
            | Name::Regular => {}
        }
        Ok(fields)
    }

    fn finish<E>(fields: Fields, start: Start, tail: Tail) -> Result<Parts, ParseError<E>> {
        let coding = if fields.coding == super::Coding::Gzip && fields.framing.has_other() {
            super::Coding::Unsupported
        } else {
            fields.coding
        };
        let framing = fields
            .framing
            .finish()
            .try_version(start.status.version)
            .map_err(|cause| ParseError::Semantic(Semantic::Framing(cause)))?;
        Ok(Parts {
            content: start.content,
            coding,
            framing,
            connection: fields.connection,
            keep_alive: KeepAlive::new(fields.timeout()),
            upgrade: fields.upgrade,
            status: start.status,
            tail,
        })
    }
}
