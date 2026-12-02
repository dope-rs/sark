use dope::{
    core::{control, driver::schedule::clock},
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        id, scope,
        stream::{
            BoundEvent,
            resident::{self, Key},
        },
    },
    errors::Code,
    proto::param,
    runtime::{
        endpoint::Endpoint,
        mux::{self, handler},
    },
    stream::RecvBuffer,
    wire::stream::{Direction, Id},
};
use o3::buffer::hold::evidence;
use sark_h3::{
    conn::{
        event::{Event, Origin},
        io::Step,
    },
    manifold::{self, Notification, Session},
};
use sark_http::field::metadata::block;
use std::{net::SocketAddr, pin::Pin};

const CODE: Code = Code::from_u16(42);

pub struct Receiver<'d, H: block::Initial> {
    pub session: Option<Session<'d, sark_http::field::metadata::section::rules::RetainRaw, H>>,
    pub ready: bool,
    pub first: Option<(Id, Option<Key>)>,
    pub terminal: Option<(Id, Code, Option<Key>)>,
    pub terminals: usize,
    pub failure: Option<manifold::Error>,
    pub certificate_failed: bool,
    pub generation_changed: bool,
}

impl<'d, H: block::Initial> Receiver<'d, H> {
    pub fn new(
        session: Session<'d, sark_http::field::metadata::section::rules::RetainRaw, H>,
    ) -> Self {
        Self {
            session: Some(session),
            ready: false,
            first: None,
            terminal: None,
            terminals: 0,
            failure: None,
            certificate_failed: false,
            generation_changed: false,
        }
    }
}

impl<'d, H: block::Initial, const ID: u8> handler::Handler<'d, ID, RecvBuffer<'d>, id::Driver<'d>>
    for Receiver<'d, H>
{
    type Connection = Session<'d, sark_http::field::metadata::section::rules::RetainRaw, H>;
    type Writable = handler::writable::Off;
    type Udp = handler::udp::Off;

    const ESTABLISHED: bool = true;
    const STREAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, ID, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<Self::Connection> {
        self.get_mut().session.take()
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: scope::Access<'scope, 'd, ID, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().ready = true;
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        h3: &'scope mut Self::Connection,
        mut quic: scope::Access<'scope, 'd, ID, RecvBuffer<'d>>,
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
            Event::Stopped { id, error_code } => {
                assert!(quic.view().is_ready());
                let send = quic.resolve_send(id).expect("stopped sender");
                assert_eq!(quic.stopped(send), Some(CODE));
                this.terminal = Some((id, error_code, event.key()));
                this.terminals += 1;
            }
            Event::Reset { id, error_code } => {
                this.terminal = Some((id, error_code, event.key()));
                this.terminals += 1;
            }
            Event::Writable => {}
        }
        if let Err(error) = h3
            .ingress()
            .ingest(&mut quic, Notification::resident(event))
        {
            this.failure = Some(error);
        }
        mux::Disposition::Accept
    }
}

impl<'d, H: block::Initial, const ID: u8>
    dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Receiver<'d, H>>
{
    type Mode = evidence::Off;
}

impl<'peer, 'd, H: block::Initial, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Receiver<'d, H>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &dope_quic::rustls::Error,
    ) {
        self.as_mut().get_mut().certificate_failed = true;
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
pub struct Native<'d> {
    #[pin]
    #[app(control)]
    pub client: Endpoint<'d, 1, Receiver<'d, block::Response>, RecvBuffer<'d>>,
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 2, Receiver<'d, block::Plan>, RecvBuffer<'d>>,
    #[dispatcher(state)]
    pub connect: Option<(
        SocketAddr,
        dope_quic::conn::life::tls::clients::Authority,
        param::Set,
    )>,
    #[dispatcher(state)]
    pub phase: u8,
    #[dispatcher(state)]
    pub original: Option<resident::Local>,
    #[dispatcher(state)]
    pub stop: Option<shutdown::Trigger>,
}

impl<'d> Native<'d> {
    fn coordinate(mut this: native_coord::Fields<'_, 'd>) -> control::Flow {
        if *this.phase == 4 {
            return control::Flow::Idle;
        }
        let now = this.step.now();
        if let Some((peer, auth, params)) = this.connect.take() {
            this.client
                .connect(now, peer, &auth, params, vec![0x71; 8])
                .expect("native connect");
        }
        assert!(!this.client.handler().certificate_failed);
        assert!(
            this.client.handler().failure.is_none(),
            "{:?}",
            this.client.handler().failure
        );
        assert!(!this.server.handler().generation_changed);
        assert!(!this.server.handler().certificate_failed);
        assert!(
            this.server.handler().failure.is_none(),
            "{:?}",
            this.server.handler().failure
        );
        if !this.client.handler().ready || !this.server.handler().ready {
            return control::Flow::More;
        }
        let client_id = this.client.sole().expect("native client");
        let server_id = this.server.sole().expect("native server");
        match *this.phase {
            0 => {
                this.client
                    .select_application(now, client_id)
                    .expect("client scope")
                    .run(|_, mut quic| {
                        let handle = quic.open_handle(Direction::Uni).expect("peer uni");
                        *this.original = Some(handle.local());
                        assert!(matches!(
                            quic.try_release(handle),
                            Ok(resident::Release::Vacant)
                        ));
                        let send = quic.resolve_send(handle.id()).expect("peer send");
                        quic.send(send, &[0x21]).expect("first STREAM");
                    });
                *this.phase = 1;
            }
            1 => {
                let Some((id, key)) = this.server.handler().first else {
                    return control::Flow::More;
                };
                let key = key.expect("native Readable generation");
                this.server
                    .select_application(now, server_id)
                    .expect("server pre-admission stop")
                    .run(|_, mut quic| {
                        let handle = quic
                            .resident_handle_key(key)
                            .expect("first STREAM resident");
                        assert!(matches!(
                            quic.try_release(handle),
                            Ok(resident::Release::Vacant)
                        ));
                        let recv = quic.resolve_recv(id).expect("peer receiver");
                        quic.stop(recv, CODE).expect("peer STOP_SENDING");
                    });
                *this.phase = 2;
            }
            2 => {
                let Some((id, code, key)) = this.client.handler().terminal else {
                    return control::Flow::More;
                };
                let original = this.original.expect("original local uni");
                assert_eq!(id, original.id());
                assert_eq!(key, Some(original.key()));
                assert_eq!(code, CODE);
                *this.phase = 3;
            }
            3 => {
                let original = this.original.expect("original local uni");
                let pending = this
                    .client
                    .select_application(now, client_id)
                    .expect("client ACK scope")
                    .run(|_, quic| {
                        assert!(quic.view().is_ready());
                        let send = quic.resolve_send(original.id()).expect("stopped sender");
                        quic.stopped(send)
                    });
                if let Some(code) = pending {
                    assert_eq!(code, CODE);
                    return control::Flow::More;
                }
                let Some((id, code, key)) = this.server.handler().terminal else {
                    return control::Flow::More;
                };
                assert_eq!(Some((id, key)), this.server.handler().first);
                assert_eq!(code, CODE);
                let key = key.expect("native Reset generation");
                this.server
                    .select_application(now, server_id)
                    .expect("server consume scope")
                    .run(|h3, mut quic| {
                        assert!(quic.view().is_ready());
                        assert!(quic.resident_handle_key(key).is_some());
                        let event = h3
                            .ingress()
                            .consume(&mut quic, |event| {
                                matches!(
                                    event,
                                    Event::Reset {
                                        stream_id,
                                        error_code,
                                        origin: Origin::Transport,
                                        ..
                                    } if *stream_id == id && *error_code == CODE
                                )
                            })
                            .expect("later-scope reset");
                        assert!(matches!(event, Step::Item(true)));
                        assert!(matches!(
                            h3.ingress()
                                .consume(&mut quic, Event::completion)
                                .expect("empty after reset"),
                            Step::Idle
                        ));
                        assert!(quic.resident_handle_key(key).is_none());
                    });
                this.client
                    .select_application(now, client_id)
                    .expect("client consume scope")
                    .run(|h3, mut quic| {
                        assert!(quic.resident_handle_key(original.key()).is_some());
                        let event = h3
                            .ingress()
                            .consume(&mut quic, |event| {
                                matches!(
                                    event,
                                    Event::Stopped {
                                        stream_id,
                                        error_code,
                                        origin: Origin::Transport
                                    } if *stream_id == original.id() && *error_code == CODE
                                )
                            })
                            .expect("later-scope stopped");
                        assert!(matches!(event, Step::Item(true)));
                        assert!(matches!(
                            h3.ingress()
                                .consume(&mut quic, Event::completion)
                                .expect("empty after stopped"),
                            Step::Idle
                        ));
                        assert!(quic.resident_handle_key(original.key()).is_none());
                    });
                assert_eq!(this.server.handler().terminals, 1);
                assert_eq!(this.client.handler().terminals, 1);
                this.stop
                    .take()
                    .expect("shutdown owner")
                    .fire()
                    .expect("shutdown");
                *this.phase = 4;
            }
            _ => return control::Flow::Idle,
        }
        control::Flow::More
    }
}
