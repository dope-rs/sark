use core::{fmt::Debug, iter, ptr};

use o3::buffer::{resident, storage::Shared};
use sark_core::{life::session::Storage, manifold::stream::Boundary};
use sark_h2::{
    Endpoint,
    conn::{
        Build, Error,
        config::{self, Config, Validated},
        event::{self, Event},
        machine::{Connection, ready},
    },
    frame::Block,
    stream::{Id, Key},
};
use sark_http::field::metadata::block::{Initial, Plan, Response};
use sark_http::{
    field::{
        self,
        metadata::section::rules::{Policy, Push, RejectPush, RetainRaw},
    },
    literal,
    payload::response::status::Code,
    preface::CLIENT,
};

use crate::common::{INITIAL_SETTINGS, headers::entry, hpack};

type Next<T> = Result<Option<T>, Error>;
type OpenStream<'d> = (
    Connection<'d, Plan, RetainRaw, Shared<resident::State<'d>>>,
    Key,
);

pub struct Session<
    'a,
    'd,
    R: Initial,
    A: Push = RejectPush,
    P: Policy = RetainRaw,
    C: Storage = Shared,
> where
    C: Into<Shared<resident::State<'d>>>,
{
    conn: &'a mut Connection<'d, R, P, C, A>,
}

#[derive(Debug)]
pub enum FeedError<E> {
    Encode(E),
    Ingress(Error),
}

impl<'a, 'd, R: Initial, P: Policy, C: Storage, A: Push> Session<'a, 'd, R, A, P, C>
where
    C: Into<Shared<resident::State<'d>>>,
{
    pub fn new(conn: &'a mut Connection<'d, R, P, C, A>) -> Self {
        Self { conn }
    }

    pub fn try_feed<E>(self, frame: Result<Vec<u8>, E>) -> Result<(), FeedError<E>> {
        let frame = frame.map_err(FeedError::Encode)?;
        let _ = self
            .conn
            .ingress()
            .ingest(&frame)
            .map_err(FeedError::Ingress)?;
        Ok(())
    }

    #[track_caller]
    pub fn assert_feed<E: Debug>(self, frame: Result<Vec<u8>, E>) {
        std::assert_matches!(self.try_feed(frame), Ok(()));
    }

    pub fn try_next(self) -> Next<ready::raw::Incoming<'a, 'd, R, P, C, A, event::Retirement>> {
        while !self.conn.has_event() {
            if self.conn.ingress().resume()?.is_pending() {
                return Ok(None);
            }
        }
        Ok(self.conn.next_event())
    }

    pub fn try_event(self) -> Next<Event<'d, R, P>> {
        let Some(mut incoming) = self.try_next()? else {
            return Ok(None);
        };
        // SAFETY: move the initialized event once; finish only clears its old cell.
        let value = unsafe { ptr::read(incoming.get_mut()) };
        match (Endpoint::of::<R>(), &value) {
            (Endpoint::Server, Event::StreamReset { stream_id: sid, .. }) => {
                unsafe { incoming.finish::<true>(Some(*sid)) };
            }
            (
                Endpoint::Server,
                Event::Head {
                    stream_id: sid,
                    boundary: Boundary::End,
                    ..
                }
                | Event::Trailers {
                    stream_id: sid,
                    boundary: Boundary::End,
                    ..
                }
                | Event::Data {
                    stream_id: sid,
                    boundary: Boundary::End,
                    ..
                },
            ) => {
                unsafe { incoming.finish::<false>(Some(*sid)) };
            }
            _ => {
                unsafe { incoming.finish::<false>(None) };
            }
        }
        Ok(Some(value))
    }

    #[track_caller]
    pub fn assert_event(self) {
        std::assert_matches!(self.try_event().map(|event| event.is_some()), Ok(true));
    }

    pub fn try_drain(self) -> Result<(), Error> {
        while let Some(event) = Session::new(&mut *self.conn).try_next()? {
            event.discard();
        }
        Ok(())
    }

    pub fn try_prime(self) -> Result<(), Error> {
        let conn = self.conn;
        conn.consume(usize::MAX);
        if matches!(Endpoint::of::<R>(), Endpoint::Server) {
            let _ = conn.ingress().ingest(CLIENT)?;
        }
        let _ = conn.ingress().ingest(INITIAL_SETTINGS)?;
        Session::new(&mut *conn).try_drain()?;
        conn.consume(usize::MAX);
        Ok(())
    }
}

impl<'d, R: Initial, A: Push> Session<'_, 'd, R, A> {
    pub fn try_connect() -> Result<Connection<'d, R, RetainRaw, Shared, A>, ReplyError> {
        let mut conn =
            Connection::<R, RetainRaw, Shared, A>::try_new().map_err(ReplyError::Config)?;
        Session::new(&mut conn)
            .try_prime()
            .map_err(ReplyError::Protocol)?;
        Ok(conn)
    }
}

pub mod conn;

pub mod length;

pub mod rules;

pub mod session;

pub mod trailers;

impl<'d> Session<'_, 'd, Plan> {
    pub fn try_get(config: Config) -> Result<Connection<'d, Plan>, ReplyError> {
        let mut conn = Connection::with_config(config).map_err(ReplyError::Config)?;
        Session::new(&mut conn)
            .try_prime()
            .map_err(ReplyError::Protocol)?;
        let block = hpack::Fields::new(&hpack::GET)
            .try_encode()
            .map_err(ReplyError::Hpack)?;
        Session::new(&mut conn)
            .try_feed(session::Frame::new(1, &block).try_headers(Boundary::More, Block::End))
            .map_err(ReplyError::Frame)?;
        Ok(conn)
    }
}

#[derive(Debug)]
pub enum OpenError {
    Field(field::Error),
    Protocol(Error),
}

impl Session<'_, '_, Response> {
    pub fn try_open(self) -> Result<Id, OpenError> {
        use sark_core::manifold::stream::Boundary;

        use crate::common::{headers::entry, hpack::GET};
        let [method, scheme, host, path] =
            GET.map(|field| entry(field.name, field.value).map_err(OpenError::Field));
        let id = self
            .conn
            .egress()
            .request([method?, scheme?, host?, path?], Boundary::End)
            .map_err(OpenError::Protocol)?;
        self.conn.consume(usize::MAX);
        Ok(id)
    }
}

pub mod preface;

impl<'d> Session<'_, 'd, Plan, RejectPush, RetainRaw, Shared<resident::State<'d>>> {
    pub fn try_request(budget: resident::Budget<'d>) -> Result<OpenStream<'d>, ReplyError> {
        Self::try_fields(
            budget,
            [
                literal!(entry(b":method", b"GET")),
                literal!(entry(b":scheme", b"http")),
                literal!(entry(b":path", b"/")),
                literal!(entry(b":authority", b"localhost")),
            ],
            Boundary::End,
        )
    }

    pub fn try_fields(
        budget: resident::Budget<'d>,
        fields: impl field::Source,
        boundary: Boundary,
    ) -> Result<OpenStream<'d>, ReplyError> {
        let mut client = Connection::<Response>::try_new().map_err(ReplyError::Config)?;
        client
            .egress()
            .request(fields, boundary)
            .map_err(ReplyError::Protocol)?;
        Self::try_input(budget, iter::once(client.protocol().output().0))
    }

    pub fn try_input<'wire>(
        budget: resident::Budget<'d>,
        input: impl IntoIterator<Item = &'wire [u8]>,
    ) -> Result<OpenStream<'d>, ReplyError> {
        let plan = Validated::new(Config::default()).map_err(ReplyError::Config)?;
        let mut server = plan.open().map_err(ReplyError::Build)?;
        server
            .ingress()
            .try_bind(budget)
            .map_err(ReplyError::Protocol)?;
        for bytes in input {
            let _ = server
                .ingress()
                .ingest(bytes)
                .map_err(ReplyError::Protocol)?;
        }
        let stream = loop {
            let event = Session::new(&mut server)
                .try_event()
                .map_err(ReplyError::Protocol)?
                .ok_or(ReplyError::MissingHeaders)?;
            if let Event::Head { stream_id: sid, .. } = event {
                break sid;
            }
        };
        server.consume(usize::MAX);
        Ok((server, stream))
    }
}

impl<'d, P: Policy, C: Storage> Session<'_, 'd, Plan, RejectPush, P, C>
where
    C: Into<Shared<resident::State<'d>>>,
{
    pub fn try_finish(self) -> Result<(), ReplyError> {
        let conn = self.conn;
        let Some(Event::Head { stream_id: id, .. }) = Session::new(&mut *conn)
            .try_event()
            .map_err(ReplyError::Protocol)?
        else {
            return Err(ReplyError::MissingHeaders);
        };
        conn.egress()
            .respond_key(
                id,
                field::Response::new(Code::NO_CONTENT, ()),
                Boundary::End,
            )
            .map_err(ReplyError::Protocol)?;
        conn.consume(usize::MAX);
        Ok(())
    }
}

impl<P: Policy, A: Push> Session<'_, '_, Response, A, P> {
    pub fn try_start(self) -> Result<(), Error> {
        self.conn
            .egress()
            .request([literal!(entry(b":method", b"GET"))], Boundary::End)?;
        self.conn.consume(usize::MAX);
        Ok(())
    }
}

#[derive(Debug)]
pub enum ReplyError {
    Config(config::Error),
    Build(Build),
    Protocol(Error),
    Hpack(hpack::Build),
    Frame(FeedError<rules::Build>),
    MissingHeaders,
}
