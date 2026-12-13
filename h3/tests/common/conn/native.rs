use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::{
    conn::{
        id, scope,
        stream::{BoundEvent, resident::Key},
        wire::ingress::events,
    },
    errors::Code,
    runtime::{
        endpoint::{self, Bundle, Endpoint, Idle, owner},
        mux::{
            self,
            handler::{self, writable},
        },
        receive::{Policy, Retained},
    },
    rustls,
    stream::release,
    wire::stream::Id,
};
use o3::buffer::hold::evidence;
use sark_core::http::field::metadata::{block, section::rules};
use sark_h3::manifold::{self, Notification, Session};
use std::{cell::Cell, pin::Pin};

pub const CODE: Code = Code::from_u16(42);
type Buffer<'d> = <Retained as Policy>::Buffer<'d>;
type Peer<'d, const ID: u8, H> =
    Endpoint<'d, ID, Bundle<H, Idle, owner::Owned, endpoint::Native<'d, ID, H, Buffer<'d>>>>;

pub struct Receiver<'d, H: block::Initial> {
    pub session: Option<Session<'d, rules::RetainRaw, H>>,
    pub ready: bool,
    pub first: Option<(Id, Option<Key>)>,
    pub terminal: Option<(Id, Code, Option<Key>)>,
    pub terminals: usize,
    pub failure: Cell<Option<manifold::Error>>,
    pub certificate_failed: bool,
    pub generation_changed: bool,
}

impl<'d, H: block::Initial> Receiver<'d, H> {
    pub fn new(session: Session<'d, rules::RetainRaw, H>) -> Self {
        Self {
            session: Some(session),
            ready: false,
            first: None,
            terminal: None,
            terminals: 0,
            failure: Cell::new(None),
            certificate_failed: false,
            generation_changed: false,
        }
    }
}

impl<'d, H: block::Initial, const ID: u8> handler::Handler<'d, ID, Buffer<'d>, id::Driver<'d>>
    for Receiver<'d, H>
{
    type Connection = Session<'d, rules::RetainRaw, H>;
    type Writable = writable::Off;

    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, ID, Buffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<Self::Connection, handler::Rejected> {
        self.get_mut().session.take().ok_or(handler::Rejected)
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, ID, Buffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if matches!(change, Change::Established(_)) {
            self.get_mut().ready = true;
        }
        Disposition::Accept
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        h3: &'scope mut Self::Connection,
        mut quic: scope::Access<'scope, 'd, ID, Buffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
        event: BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        use dope_quic::conn::stream::Event;
        let this = self.get_mut();
        match event.event() {
            Event::Readable { id } => {
                let first = this.first.get_or_insert((id, event.key()));
                this.generation_changed |= *first != (id, event.key());
                return mux::Disposition::Defer;
            }
            Event::Stopped {
                id,
                error_code: code,
            } => {
                assert!(quic.view().output().lifecycle.state.is_ready());
                match quic.view().try_stopped(id) {
                    Ok(found) => assert_eq!(found, Some(CODE)),
                    Err(error) => {
                        this.failure.get_mut().get_or_insert(error.into());
                        return mux::Disposition::Accept;
                    }
                }
                this.terminal = Some((id, code, event.key()));
                this.terminals += 1;
            }
            Event::Reset {
                id,
                error_code: code,
            } => {
                this.terminal = Some((id, code, event.key()));
                this.terminals += 1;
            }
            Event::Writable => {}
        }
        if let Err(error) = h3
            .ingress()
            .ingest(&mut quic, Notification::resident(event))
        {
            this.failure.get_mut().get_or_insert(error);
        }
        mux::Disposition::Accept
    }
}

impl<'d, H: block::Initial, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Receiver<'d, H>>
{
    type Mode = evidence::Off;
}

impl<I, P, H: block::Initial> events::Certificate<I, P> for Pin<&mut Receiver<'_, H>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.as_mut().get_mut().certificate_failed = true;
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Native<'d> {
    #[pin]
    #[app(control)]
    pub client: Peer<'d, 1, Receiver<'d, block::Response>>,
    #[pin]
    #[app(control)]
    pub server: Peer<'d, 2, Receiver<'d, block::Plan>>,
}
