use dope_quic::wire::stream::Id;
use sark_core::{decode::Decode, manifold::stream::Boundary};
use sark_h3::{
    conn::{
        self, Connection,
        event::Event,
        io::{Receive, Step},
        options::{self, plan},
    },
    frame::{self, Payload, TYPE_HEADERS},
    qpack::encoder::{self, Encoder},
};
use sark_http::field::metadata::{
    block,
    section::{rules::RejectPush, state::decode::Head, storage::Block},
};
use sark_http::{
    field::{self, Entry, Pseudo, Value},
    literal,
    payload::{fixed, response::status::Code},
};

pub trait Routing<'d>: Decode<'d> + Sized {
    fn try_conn(
        &self,
    ) -> Result<Connection<'d, Self::Plan, RejectPush, block::Plan>, options::Error> {
        plan::Config::new(Default::default())?.build::<_, _, block::Plan>()
    }

    fn try_retained(&self) -> Result<usize, Build> {
        let mut qpack = Encoder::new();
        let wire = qpack.try_frame(
            Id::ZERO,
            [
                const { Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))) },
                const { Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))) },
                const { Entry::pseudo(Pseudo::Authority, literal!(Value::try_bytes(b"x"))) },
                const { Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/json"))) },
                const {
                    Entry::new(
                        literal!(field::Lower::try_bytes(b"x-name")),
                        literal!(Value::try_bytes(b"alice")),
                    )
                },
            ],
        )?;
        let (fields, _, _) = self.try_ingress(wire)?.into_parts();
        Ok(Block::into_bytes(fields).as_ref().len())
    }

    fn try_ingress(&self, wire: Vec<u8>) -> Result<Head<Self::Plan>, Build> {
        let mut server = self.try_conn().map_err(Build::Config)?;
        Receive::new(&mut server)
            .append(Id::ZERO, wire, Boundary::End)
            .map_err(Build::Connection)?;
        loop {
            match server.events().poll_token().map_err(Build::Connection)? {
                Step::Item(Event::Headers { head, .. }) => return Ok(head),
                Step::Item(_) | Step::More => {}
                Step::Idle => return Err(Build::MissingHead),
            }
        }
    }
}

impl<'d, R: Decode<'d>> Routing<'d> for R {}

#[derive(Debug)]
pub enum Build {
    Config(options::Error),
    Connection(conn::Error),
    Encode(encoder::Error),
    Frame(frame::EncodeError),
    MissingHead,
}

#[sark::response(raw)]
#[header("content-type", "text/plain")]
pub struct Reply<'d> {
    pub(crate) status: Code,
    pub(crate) body: fixed::Body<'d>,
}

#[sark::request]
pub struct JsonReq {
    #[authority]
    pub authority: storage::Shared,
    #[header("x-name", default = "none")]
    pub name: storage::Shared,
    #[header("content-length")]
    pub length: Option<usize>,
}

#[sark::request]
pub struct PlainReq {
    #[header("x-name", default = "none")]
    pub name: storage::Shared,
}

#[sark::handler]
pub(crate) fn json_h(req: JsonReq) -> Reply<'d> {
    Reply {
        status: Code::OK,
        body: if req.name == b"alice" && req.authority == b"x" && req.length == Some(0) {
            fixed::Body::new(b"hello-h3")
        } else {
            fixed::Body::new(b"missing-header")
        },
    }
}

#[sark::handler]
pub(crate) fn json_no_authority_h(req: PlainReq) -> Reply<'d> {
    Reply {
        status: Code::OK,
        body: if req.name == b"alice" {
            fixed::Body::new(b"plain")
        } else {
            fixed::Body::new(b"missing-header")
        },
    }
}

sark::define_router! {
    pub(crate) H3PlainRouter => {
        GET "/json" => request(header) json_no_authority_h,
    }
}

sark::define_router! {
    pub(crate) H3Router => {
        GET "/json" => request(header) json_h,
    }
}

pub trait Framing {
    fn try_frame(&mut self, stream: Id, fields: impl field::Source) -> Result<Vec<u8>, Build>;
}

impl Framing for Encoder {
    fn try_frame(&mut self, stream: Id, fields: impl field::Source) -> Result<Vec<u8>, Build> {
        let mut block = Vec::new();
        self.encode(stream.get(), fields, &mut block)
            .map_err(Build::Encode)?;
        let mut wire = Vec::new();
        Payload::encode(TYPE_HEADERS, &block, &mut wire).map_err(Build::Frame)?;
        Ok(wire)
    }
}
