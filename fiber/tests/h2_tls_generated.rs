use dope::core::executor::{Build as _, session::OBSERVE};
pub mod common;

use std::{
    cell::Cell,
    convert::Infallible,
    io::{Read, Write},
    mem,
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream},
    num::NonZero,
    ops::ControlFlow,
    pin,
    time::Duration,
};

use common::client::tls::{Keys, SEED};

use common::{
    h2::{
        events::Log,
        peer::Peer,
        server::{CONFIG, CONNECT},
        tls::{self, HEADERS, RESPONSE, Shared, State},
    },
    server::{self, accept::Listeners},
};
use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::{schedule, storage};
use dope::core::io::socket::Listener;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::listener::{config::Prepared, handler::Lifetime};
use dope::manifold::network::{listener, wire, wire::domain::Owner};
use dope::manifold::timing;
use dope::runtime::random::HashState;
use dope_test::{alloc::Tracker, harness::server::Pair};
use dope_tls::{
    rustls::{self, ClientConnection, StreamOwned},
    tls::{Tls, endpoint},
};
use o3::base::cell::region::Seed;
use o3::buffer::hold::limits::Bound;
use sark_core::{
    deadline::{self, config::Config},
    life::{
        mode,
        session::{self, report::On},
    },
    manifold::stream::Boundary,
};
use sark_grpc::{
    Code, Status,
    message::{self, Compression, Frame},
    metadata::Metadata,
    protocol::request,
    server::{
        Bank,
        config::{Limits, Output},
    },
};
use sark_h2::{
    conn::{
        config::{self, capacity::Payload},
        event::Event,
        machine::Connection,
    },
    frame::{
        self, layout,
        numbers::{ErrorCode, Type},
        payload,
    },
    server::runtime,
    stream::Id,
};
use sark_http::field::date;
use sark_http::field::metadata::block::Response;
use sark_http::field::{Entry, Lower, Value};
use sark_http::literal;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn shared_driver_tls() {
    for (phase, reject, half) in [
        (Some(deadline::Phase::Handler), false, false),
        (None, true, false),
        (Some(deadline::Phase::Total), false, true),
        (None, false, true),
    ] {
        let pair = Pair::bind().expect("H1 listener");
        let h2 = Listener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("H2 listener");
        let h2_addr = h2.local_addr();
        pair.run(
            move |context, h1| {
                let h1 = server::Plan::new(h1.local_addr(), Duration::from_secs(5))
                    .build()
                    .gated_scoped()
                    .with_bound(h1);

                let h2 = runtime::Plan::<KeyTag<2>>::new(
                    Prepared {
                        bind: h2.local_addr(),
                        ..tls::LISTENER
                    },
                    tls::RECEIVE,
                    CONFIG,
                )
                .map(|plan| plan.with_bound(h2))
                .expect("H2 plan")
                .with_config(config::Config {
                    stream_capacity: 1,
                    ..Default::default()
                });
                let owner =
                    Owner::<Tls<rustls::ServerConnection>, KeyTag<2>>::try_new(h2.connections())
                        .expect("TLS owner");
                let storage =
                    storage::Value::new((owner, date::Clock::new().expect("H1 Date clock")));
                let layout = h1.layout(&(&h1, &h2)).expect("combined resource claims");
                let mut reports = server::Plan::reports(layout);
                let calls = Cell::new(0);
                let opens = Cell::new(0);
                let pending = Cell::new(None);
                let ends = Cell::new(Ok(0));
                let facts = Cell::new(Vec::new());
                let mut causes = Vec::new();
                let wire = endpoint::Config::from(
                    Keys::new(&SEED)
                        .try_server([b"h2"], reject.then_some(1))
                        .expect("TLS server config"),
                );
                let mut place = Default::default();
                context
                    .try_build(layout, &mut place)
                    .map_err(|error| format!("{:?}", error.kind()))
                    .expect("driver creation")
                    .run(
                        storage,
                        (),
                        |(), storage, session, (first, domains): &mut (_, _), root| {
                            let (routes, listen) = root.split().1.split();
                            let (_, second) = routes.split().0.split();
                            let wire = storage
                                .pinned()
                                .get_ref()
                                .0
                                .bind(wire)
                                .expect("TLS binding");
                            Seed::scope(&mut (), |seed, ()| {
                                let h1_brand = seed.token();
                                Seed::scope(&mut (), |seed, ()| {
                                    let h2_brand = seed.token();
                                    let driver = session.driver();
                                    {
                                        let mut h1_watch = listener::Watch::new();
                                        let (h1, deadline) = h1
                                            .prepare_in(
                                                wire::Identity,
                                                &storage.pinned().get_ref().1,
                                                driver,
                                                listen.rank::<0>(),
                                            )
                                            .expect("H1 listener preparation");
                                        let h2 = if phase == Some(deadline::Phase::Total) {
                                            let age = session::Config::try_new(
                                                Duration::from_secs(1),
                                                Duration::from_secs(4),
                                            )
                                            .expect("graceful lifetime before Total");
                                            h2.with_life(Lifetime::graceful(age.age(), age.drain()))
                                        } else {
                                            h2
                                        };
                                        let tasks = h2.tasks(1);
                                        {
                                            let watch = listener::Watch::new();
                                            let hash = HashState::new(
                                                driver,
                                                listener::Domain::for_listener(2),
                                            );
                                            let (pending, prepared) = tasks
                                                .observe(Log(&facts, &mut causes))
                                                .report(On(tls::WireFaults {
                                                    opens: &opens,
                                                    exchanges: &pending,
                                                    terminals: &ends,
                                                }))
                                                .prepare_in(wire, hash, driver, second.rank::<2>())
                                                .expect("TLS listener preparation");

                                            let state = pin::pin!(State(
                                                Cell::new(0),
                                                half && phase.is_none()
                                            ));
                                            let state = state.as_ref().get_ref();
                                            let h1_app = Shared::try_new::<
                                                wire::Identity,
                                                KeyTag<0>,
                                                _,
                                                _,
                                                _,
                                            >(
                                                h1_brand,
                                                state,
                                                sark_fiber::Config::new(server::MAX_CONNECTIONS)
                                                    .with_budget(Budget::new(Bound::new(4096), 0)),
                                                mode::Disabled(()),
                                                h1.binding(driver.driver_ref()),
                                                deadline,
                                                &storage.pinned().get_ref().1,
                                            )
                                            .expect("H1 application");
                                            let (h1_ref, wait) = h1_watch.split();
                                            let root = h1
                                                .build(h1_app, h1_ref, driver, first)
                                                .expect("late H1 listener");
                                            let due = phase.map(|phase| {
                                                Config::try_new(phase, Duration::from_secs(2))
                                                    .expect("H2 handler deadline")
                                                    .try_with(
                                                        deadline::Phase::Head,
                                                        Duration::from_secs(2),
                                                    )
                                                    .expect("partial HTTP head deadline")
                                            });
                                            let h2_app = Shared::try_h2(
                                                h2_brand,
                                                state,
                                                sark_fiber::Config::new(1),
                                                pending,
                                                prepared.binding(driver.driver_ref()),
                                            )
                                            .expect("H2 application");
                                            let outcome = match due {
                                                Some(timer) => {
                                                    let listener = prepared
                                                        .build(
                                                            h2_app.with_timer(timer),
                                                            &watch,
                                                            driver,
                                                            domains,
                                                        )
                                                        .expect("timed TLS listener");
                                                    OBSERVE.run(
                                                        session,
                                                        Listeners::new(root, listener),
                                                        (),
                                                        |app| app.drive_until((), wait),
                                                    )
                                                }
                                                None => {
                                                    let listener = prepared
                                                        .build(h2_app, &watch, driver, domains)
                                                        .expect("TLS listener");
                                                    OBSERVE.run(
                                                        session,
                                                        Listeners::new(root, listener),
                                                        (),
                                                        |app| app.drive_until((), wait),
                                                    )
                                                }
                                            };
                                            let (drive, shutdown) =
                                                h1_ref.finish(outcome).expect("TLS session");
                                            assert!(shutdown.is_none(), "{shutdown:?}");
                                            let _done = drive.expect("H1 native completion");
                                            calls.set(state.0.get());
                                        };
                                    };
                                })
                            });
                        },
                        &mut reports,
                    )
                    .map_err(|error| error.failure())
                    .expect("native lifecycle");
                assert_eq!(
                    calls.get(),
                    if reject || phase == Some(deadline::Phase::Total) {
                        1
                    } else {
                        2
                    },
                    "exact shared route calls"
                );
                assert_eq!(opens.get(), usize::from(reject));
                assert_eq!(ends.get(), Ok(usize::from(!reject && phase.is_none())));
                let facts = facts.into_inner();
                if phase == Some(deadline::Phase::Handler) {
                    assert_eq!(causes, ["CriticalDeadline"]);
                    assert_eq!(pending.get(), Some(1), "unfinished HTTP trailer");
                    let at = facts
                        .iter()
                        .position(|event| event.0 == "diagnostic")
                        .expect("handler deadline observed");
                    let before = &facts[..at];
                    let mut heads = before.iter().filter(|event| event.0 == "head-admitted");
                    let last = heads.next_back().expect("final request admitted");
                    assert_eq!(heads.count(), 1, "expected two admitted heads: {before:?}");
                    assert!(
                        !before
                            .iter()
                            .any(|event| event.1 == last.1 && event.0 == "input-finished")
                    );
                } else {
                    assert!(causes.is_empty(), "{causes:?}");
                }
                if half {
                    let old = facts
                        .iter()
                        .find(|event| event.0 == "exchange-opened")
                        .expect("duplex admission")
                        .1;
                    let input = facts
                        .iter()
                        .position(|event| event.1 == old && event.0 == "input-finished")
                        .expect("duplex input finish before retirement");
                    let cause = if phase.is_some() {
                        "exchange-deadline-expired"
                    } else {
                        "exchange-rejected"
                    };
                    let retired = facts
                        .iter()
                        .position(|event| event.1 == old && event.0 == cause)
                        .expect("exact duplex retirement cause");
                    let next = facts
                        .iter()
                        .position(|event| {
                            if phase.is_some() {
                                event.0 == "session-closing"
                            } else {
                                event.1 != old && event.0 == "exchange-opened"
                            }
                        })
                        .expect("progress after exact retirement");
                    assert!(input < retired && retired < next, "{facts:?}");
                    if phase.is_none() {
                        assert!(
                            !facts
                                .iter()
                                .any(|event| event.0 == "exchange-deadline-expired")
                        );
                    }
                }
                reports.assert_empty();
                Ok::<_, Infallible>(())
            },
            |h1_addr| {
                let mut h1 = TcpStream::connect(h1_addr).expect("H1 connect");
                h1.set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("H1 deadline");
                h1.write_all(
                    b"GET /shared HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                .expect("H1 request");
                let mut response = Vec::new();
                h1.read_to_end(&mut response).expect("H1 response");
                assert!(response.starts_with(b"HTTP/1.1 200 "));
                assert!(
                    response
                        .windows(8)
                        .any(|part| part.eq_ignore_ascii_case(b"\r\ndate: "))
                );
                assert!(response.ends_with(RESPONSE));

                let mut socket = TcpStream::connect(h2_addr).expect("TLS connect");
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("TLS read deadline");
                socket
                    .set_write_timeout(Some(Duration::from_secs(3)))
                    .expect("TLS write deadline");
                if reject {
                    let mut bytes = [0; 1];
                    assert_eq!(socket.read(&mut bytes).expect("rejected TLS open"), 0);
                    return;
                }
                let conn = ClientConnection::new(
                    Keys::new(&SEED)
                        .try_client([b"h2"])
                        .expect("TLS client config"),
                    Ipv4Addr::LOCALHOST.into(),
                )
                .expect("TLS client");
                let mut wire = StreamOwned::new(conn, socket);
                let mut client = Connection::<Response>::try_new().expect("H2 client");
                let mut batch = Vec::new();
                if phase == Some(deadline::Phase::Total) {
                    Peer::new(&mut batch, &mut client)
                        .try_flush()
                        .expect("connection preface");
                    payload::Ping {
                        ack: frame::Ack::Required,
                        opaque: *b"half-end",
                    }
                    .encode(&mut batch)
                    .expect("initial head fence");
                }
                let mut stream = client
                    .egress()
                    .request(
                        if half {
                            CONNECT.as_slice()
                        } else {
                            HEADERS.as_slice()
                        },
                        if half && phase.is_none() {
                            Boundary::More
                        } else {
                            Boundary::End
                        },
                    )
                    .expect("H2 request");
                let initial = stream;
                if phase == Some(deadline::Phase::Total) {
                    let encoded = client.protocol().output().0;
                    let head = layout::Header::parse(encoded).expect("initial CONNECT frame");
                    assert_eq!(head.kind, Type::Headers);
                    assert_eq!(encoded.len(), frame::HEADER_LEN + head.length.into_usize());
                    layout::Headers::new(
                        stream,
                        Boundary::End,
                        frame::Block::More,
                        None,
                        &encoded[frame::HEADER_LEN..],
                    )
                    .expect("fragmented initial CONNECT")
                    .encode(&mut batch)
                    .expect("initial head bytes");
                    let len = encoded.len();
                    client.consume(len);
                    assert!(batch.len() < 16 << 10);
                    assert_eq!(
                        wire.write(&batch).expect("one CONNECT plaintext record"),
                        batch.len()
                    );
                    wire.flush().expect("publish fragmented CONNECT");
                } else {
                    Peer::new(&mut wire, &mut client)
                        .try_flush()
                        .expect("TLS request");
                }
                assert_eq!(wire.conn.alpn_protocol(), Some(b"h2".as_slice()));
                let mut input = [0; 4096];
                let mut body = Vec::new();
                let mut status = None;
                let mut ended = false;
                let mut closing = None;
                'response: while !ended || phase.is_some() {
                    let read = wire.read(&mut input).expect("TLS response");
                    if read == 0 {
                        assert_eq!(phase, Some(deadline::Phase::Total));
                        assert!(ended, "duplex output FIN");
                        assert_eq!(closing, Some(initial));
                        break;
                    }
                    let _ = client.ingress().ingest(&input[..read]).expect("H2 ingress");
                    while let Some(event) = Peer::try_event(&mut client).expect("decode input") {
                        match event {
                            Event::Head {
                                stream_id: id,
                                head,
                                boundary,
                                ..
                            } => {
                                assert_eq!(id, stream);
                                status = head
                                    .fields()
                                    .iter()
                                    .find(|field| field.name == b":status")
                                    .map(|field| field.value.to_vec());
                                ended |= matches!(boundary, Boundary::End);
                            }
                            Event::Data {
                                stream_id: id,
                                data,
                                boundary,
                            } => {
                                assert_eq!(id, stream);
                                for bytes in data.chunks() {
                                    body.extend_from_slice(bytes);
                                }
                                ended |= matches!(boundary, Boundary::End);
                            }
                            Event::GoAway {
                                last_stream_id: last,
                                error,
                                ..
                            } => {
                                if phase == Some(deadline::Phase::Total) {
                                    assert_eq!(last, initial);
                                    assert_eq!(error, ErrorCode::NoError);
                                    closing = Some(last);
                                } else {
                                    assert_eq!(Some(last), closing);
                                    assert_eq!(error, ErrorCode::InternalError);
                                    break 'response;
                                }
                            }
                            Event::Ping {
                                ack: frame::Ack::Complete,
                                opaque,
                            } if half => {
                                assert_eq!(opaque, *b"half-end");
                                let mut batch = Vec::new();
                                if phase == Some(deadline::Phase::Total) {
                                    payload::Continuation::new(initial, frame::Block::End, &[])
                                        .expect("initial head continuation")
                                        .encode(&mut batch)
                                        .expect("continuation bytes");
                                } else {
                                    stream = client
                                        .egress()
                                        .request(HEADERS, Boundary::End)
                                        .expect("successor after failure fence");
                                }
                                Peer::new(&mut batch, &mut client)
                                    .try_flush()
                                    .expect("fenced H2 output");
                                assert!(batch.len() < 16 << 10);
                                assert_eq!(
                                    wire.write(&batch).expect("one fenced plaintext record"),
                                    batch.len()
                                );
                                wire.flush().expect("publish fenced output");
                                status = None;
                                ended = false;
                            }
                            event => assert!(
                                matches!(
                                    event,
                                    Event::PrefaceComplete
                                        | Event::SettingsApplied
                                        | Event::SettingsAck
                                ),
                                "unexpected H2 event"
                            ),
                        }
                    }
                    if half && phase.is_none() && ended && stream == initial {
                        assert_eq!(status.as_deref(), Some(b"200".as_slice()));
                        assert!(body.is_empty(), "output FIN before input EOF");
                        assert!(matches!(
                            client
                                .egress()
                                .try_send(initial, &[], Boundary::End)
                                .expect("legal tunnel EOF"),
                            ControlFlow::Continue(0)
                        ));
                        client.ping(*b"half-end").expect("failure settlement fence");
                        Peer::new(&mut wire, &mut client)
                            .try_flush()
                            .expect("EOF and fence");
                        ended = false;
                    }
                    if !half {
                        Peer::new(&mut wire, &mut client)
                            .try_flush()
                            .expect("H2 acknowledgments");
                    }
                    if phase == Some(deadline::Phase::Handler) && ended && closing.is_none() {
                        let mut batch = Vec::new();
                        for _ in 0..schedule::LIMIT {
                            payload::Ping {
                                ack: frame::Ack::Complete,
                                opaque: [0; 8],
                            }
                            .encode(&mut batch)
                            .expect("trailer quota prefix");
                        }
                        let stream = client
                            .egress()
                            .request(HEADERS, Boundary::More)
                            .expect("request before its partial trailer");
                        Peer::new(&mut batch, &mut client)
                            .try_flush()
                            .expect("append initial head");
                        layout::Headers::new(stream, Boundary::End, frame::Block::More, None, &[0])
                            .expect("partial trailer")
                            .encode(&mut batch)
                            .expect("trailer bytes");
                        assert!(batch.len() < 16 << 10);
                        assert_eq!(
                            wire.write(&batch).expect("one trailer plaintext record"),
                            batch.len()
                        );
                        wire.flush()
                            .expect("publish initial head and partial trailer");
                        closing = Some(stream);
                    }
                }
                assert_eq!(status.as_deref(), Some(b"200".as_slice()));
                assert_eq!(
                    body,
                    if phase == Some(deadline::Phase::Total) {
                        &[][..]
                    } else {
                        RESPONSE
                    }
                );
                if phase.is_none() {
                    wire.sock.shutdown(Shutdown::Write).expect("truncate TLS");
                }
                wire.sock
                    .read_to_end(&mut Vec::new())
                    .expect("TLS retirement");
            },
        )
        .expect("H1 and TLS H2 on one driver");
    }
}

#[test]
fn tls_mixed_lifecycle() {
    const WINDOW: u32 = 4;
    let limits = Limits::default()
        .try_calls(2)
        .expect("two calls")
        .with_output(Output::try_new(1, message::HEADER_LEN).expect("one message output budget"));
    enum Case {
        Reject,
        Streams,
        Connection,
        Headers,
    }
    for case in [Case::Reject, Case::Streams, Case::Connection, Case::Headers] {
        let reject = matches!(case, Case::Reject);
        let pressure = matches!(case, Case::Headers);
        let link = matches!(case, Case::Connection);
        let pair = Pair::bind().expect("mixed H2 listener");
        pair.run(
            move |context, listener| {
                let mut plan = runtime::Plan::<KeyTag<2>>::new(
                    Prepared { bind: listener.local_addr(), ..tls::LISTENER },
                    tls::RECEIVE,
                    CONFIG,
                ).map(|plan| plan.with_bound(listener))
                    .expect("mixed H2 plan")
                    .with_streams(NonZero::new(2).expect("two streams"));
                if pressure {
                    plan = plan.with_config(config::Config {
                        stream_capacity: 2,
                        payload_capacity: Payload::new(64, 1)
                            .expect("one retained request head"),
                        ..Default::default()
                    });
                }
                let owner = Owner::<Tls<rustls::ServerConnection>, KeyTag<2>>::try_new(
                    plan.connections(),
                ).expect("mixed TLS owner");
                let bank = Bank::<tls::Rpc>::try_new(plan.connections().count(), limits)
                    .expect("gRPC readiness bank");
                let storage = storage::Value::new((owner, bank));
                let layout = Needs::from_tree(&plan)
                    .and_then(|needs| needs.resolve::<timing::Throughput>()).expect("mixed resource claims");
                let mut reports = server::Plan::reports(layout);
                let terminal = Cell::new(Ok(None));
                let closed = Cell::new(false);
                let mut place = Default::default();
                context.try_build(layout, &mut place).map_err(|error| format!("{:?}",error.kind())).expect("driver creation")
                    .run(storage, (), |(), storage, session, domains, root| {
                    let (owner, bank) = storage.pinned().get_ref();
                    let wire = owner.bind(endpoint::Config::from(
                        Keys::new(&SEED).try_server([b"h2"], None).expect("mixed TLS config"),
                    )).expect("mixed TLS binding");
                    {
                        let mut watch = listener::Watch::new();
                        let hash = HashState::new(session.driver(),
                            listener::Domain::for_listener(2));
                        Seed::scope(&mut (), |seed, ()| {
                            let brand = seed.token();
                            let driver = session.driver();
                        let (pending, prepared) = plan.tasks(1).report(
                        On(tls::MixedFaults { terminal: &terminal, closed: &closed, pressure }),
                    ).prepare_in(wire, hash, driver, root.split().1.split().0.split().0.split().1.rank::<2>()).expect("mixed TLS preparation");

                            let state = pin::pin!(State(Cell::new(0), false));
                            let state = state.as_ref().get_ref();
                                               let due = tls::Deadlines(Config::try_new(
                                    deadline::Phase::Handler, Duration::from_secs(2),
                                ).expect("HTTP handler deadline").try_with(
                                    deadline::Phase::Head, Duration::from_secs(2),
                                ).expect("partial HTTP head deadline"), reject);
                                               let factory = Shared::try_h2_grpc(
                                                   brand,
                                                   state,
                                                   sark_fiber::Config::new(1),
                                                   pending,
                                                   prepared.binding(driver.driver_ref()),
                                                   bank,
                                               ).expect("H2 application").with_timer(due);
                                let outcome = {
                                    let (watch, wait) = watch.split();
                                    let listener = prepared.build(factory, watch, driver,domains).expect("mixed TLS listener");
                                    OBSERVE.run(session, listener, Duration::from_secs(2), |app| {
                                        app.drive_until((), wait).map(|exit| exit.map_continue(|_| ()))
                                    })
                                };
                                let (drive, shutdown) = watch.finish(outcome).expect("mixed session");
                                assert!(shutdown.is_none(), "{shutdown:?}");
                                drive.expect("mixed drive");
                            assert_eq!(state.0.get(), if reject || pressure { 0 } else if link { 1 } else { 5 }, "HTTP siblings and follow-up");
                            });

                    };
                },
                    &mut reports,
                ).map_err(|error|error.failure()).expect("native lifecycle");
                reports.assert_empty();
                assert_eq!(terminal.replace(Ok(None)), Ok(Some(reject)));
                assert_eq!(closed.get(), !reject);
                Ok::<_, Infallible>(())
            },
            |address| {
                let mut socket = TcpStream::connect(address).expect("mixed TLS connect");
                socket.set_read_timeout(Some(Duration::from_secs(3))).expect("mixed read deadline");
                socket.set_write_timeout(Some(Duration::from_secs(3))).expect("mixed write deadline");
                if reject {
                    assert_eq!(socket.read(&mut [0]).expect("construction rejection"), 0);
                    return;
                }
                let conn = ClientConnection::new(
                    Keys::new(&SEED).try_client([b"h2"]).expect("mixed client config"), Ipv4Addr::LOCALHOST.into(),
                ).expect("mixed TLS client");
                let mut wire = StreamOwned::new(conn, socket);
                let mut client = Connection::<Response>::with_config(config::Config {
                    local_settings: config::Settings {
                        initial_window_size: if link { 1 << 17 } else { WINDOW },
                        ..Default::default()
                    },
                    recv_window_target: if link { 1 } else { config::Config::default().recv_window_target },
                    ..Default::default()
                }).expect("mixed H2 client");
                let frame = Frame::try_header(Compression::Plain, 0).expect("empty protobuf frame");
                let stream = if pressure {
                    let mut fields = HEADERS.to_vec();
                    fields.push(Entry::new(
                        literal!(Lower::try_bytes(b"x-duplex-header")),
                        literal!(Value::try_bytes(b"retained")),
                    ));
                    let http = client.egress().request_key(fields, Boundary::End)
                        .expect("header released by a parked task");
                    let mut batch = Vec::new();
                    Peer::new(&mut batch, &mut client).try_flush().expect("first request");
                    let metadata = Metadata::new();
                    let fields = request::Fields::new(b"/benchmark.BenchmarkService/Missing", Some(b"localhost"), &metadata)
                        .expect("immediate gRPC response").with_scheme(request::Scheme::Https);
                    let rpc = client.egress().request(fields, Boundary::End)
                        .expect("request behind retained header");
                    let mut encoded = Vec::new();
                    Peer::new(&mut encoded, &mut client).try_flush().expect("second request");
                    let header = layout::Header::parse(&encoded).expect("request frame");
                    assert_eq!(encoded.len(), frame::HEADER_LEN + header.length.into_usize());
                    layout::Headers::new(rpc, Boundary::End, frame::Block::End, Some(layout::Priority {
                        sharing: layout::Sharing::Shared,
                        dependency: Id::CONNECTION,
                        weight: 0,
                    }), &encoded[frame::HEADER_LEN..]).expect("retained decoder path")
                        .encode(&mut batch).expect("priority request");
                    assert!(batch.len() < 16 << 10);
                    assert_eq!(wire.write(&batch).expect("one plaintext record"), batch.len());
                    wire.flush().expect("publish retained requests");
                    let mut input = [0; 4096];
                    'resumed: loop {
                        let read = wire.read(&mut input).expect("response after releasing header");
                        assert_ne!(read, 0, "resumed request");
                        let _ = client.ingress().ingest(&input[..read]).expect("resumed ingress");
                        while let Some(event) = Peer::try_event(&mut client).expect("decode input") {
                            match event {
                                Event::Head { stream_id: id, head, boundary } => {
                                    assert_eq!(id.id(), rpc);
                                    tls::Rpc::refusal(&head, boundary, b"12");
                                    break 'resumed;
                                }
                                event => assert!(!matches!(event, Event::GoAway { .. }),
                                    "header admission must resume without GOAWAY"),
                            }
                        }
                    }
                    client.egress().try_cancel(http, ErrorCode::Cancel)
                        .expect("retire parked HTTP task");
                    let mut metadata = Metadata::new();
                    metadata.push(b"x-request", b"request-only").expect("retained metadata");
                    let fields = request::Fields::new(tls::UNARY, Some(b"localhost"), &metadata)
                        .expect("gRPC request fields").with_scheme(request::Scheme::Https);
                    let first = client.egress().request(fields, Boundary::More)
                        .expect("buffered gRPC head");
                    assert!(matches!(client.egress().try_send(first, &frame, Boundary::More)
                        .expect("gRPC message"), ControlFlow::Continue(bytes) if bytes == frame.len()));
                    client.egress().trail(first, [Entry::new(
                        literal!(Lower::try_bytes(b"x-request-tail")),
                        literal!(Value::try_bytes(b"tail-only")),
                    )]).expect("trailer needs a second header owner");
                    Peer::new(&mut wire, &mut client).try_flush().expect("header pressure batch");
                    first
                } else {
                let fragment = NonZero::new(8).expect("header fragment");
                let mut grant = link.then(|| tls::Rpc::try_exhaust(&mut Peer::new(&mut wire, &mut client))
                    .expect("exhaust connection credit"));
                for (path, count, messages, expected) in [
                    (Some(tls::UNARY), b"0".as_slice(), 1, Code::Ok),
                    (Some(tls::STREAM), b"3".as_slice(), 3, Code::Ok),
                    (Some(tls::STREAM), b"0".as_slice(), 0, Code::Ok),
                    (Some(b"/benchmark.BenchmarkService/Missing".as_slice()), b"0".as_slice(), 0, Code::Unimplemented),
                    (None, b"0".as_slice(), 0, Code::Ok),
                ] {
                    if link && messages != 3 {
                        continue;
                    }
                    let mut late = expected == Code::Unimplemented;
                    let dotted = path == Some(tls::UNARY);
                    let http = client.egress().request(
                        if dotted { tls::DOTTED.as_slice() } else { HEADERS.as_slice() },
                        if late || dotted { Boundary::More } else { Boundary::End },
                    ).expect("HTTP sibling");
                    if dotted {
                        let mut peer = Peer::new(&mut wire, &mut client);
                        peer.try_fragment(fragment).expect("split HTTP fields");
                        tls::Rpc::try_oversize(&mut peer, limits.bytes()).expect("status before body");
                    }
                    let rpc = path.map(|path| {
                        let stream = if path == tls::UNARY {
                            let stream = client.egress().request(tls::UNARY_HEAD, Boundary::More)
                                .expect("late gRPC content-type");
                            let mut peer = Peer::new(&mut wire, &mut client);
                            peer.try_fragment(fragment).expect("split gRPC fields on reused slot");
                            peer.try_send(http, &[], Boundary::End).expect("release HTTP sibling");
                            stream
                        } else {
                            let mut metadata = Metadata::new();
                            metadata.push(b"x-count", count).expect("stream count");
                            metadata.push(b"x-request", b"request-only").expect("request metadata");
                            let fields = request::Fields::new(path, Some(b"localhost"), &metadata)
                                .expect("gRPC request fields").with_scheme(request::Scheme::Https);
                            client.egress().request(fields, Boundary::More).expect("gRPC sibling")
                        };
                        if !late {
                            assert!(matches!(
                                client.egress().try_send(stream, &frame, Boundary::More).expect("gRPC message"),
                                ControlFlow::Continue(bytes) if bytes == frame.len()
                            ));
                            client.egress().trail(stream, [Entry::new(
                                literal!(Lower::try_bytes(b"x-request-tail")),
                                literal!(Value::try_bytes(b"tail-only")),
                            )]).expect("gRPC request trailers");
                        }
                        stream
                    });
                    Peer::new(&mut wire, &mut client).try_flush().expect("mixed requests");
                    assert_eq!(wire.conn.alpn_protocol(), Some(b"h2".as_slice()));
                    let mut bodies = [Vec::new(), Vec::new()];
                    let mut hold = messages == 3 && !link;
                    let mut heads = [false; 2];
                    let mut ended = [false; 2];
                    let mut status = None;
                    let mut input = [0; 4096];
                    while !ended[0] || (rpc.is_some() && !ended[1]) {
                        let read = wire.read(&mut input).expect("mixed TLS response");
                        assert_ne!(read, 0, "complete mixed responses");
                        let _ = client.ingress().ingest(&input[..read]).expect("mixed H2 ingress");
                        let index = |id| {
                            if id == http { 0 } else {
                                assert_eq!(Some(id), rpc);
                                1
                            }
                        };
                        while let Some(event) = Peer::try_event(&mut client).expect("decode input") {
                            match event {
                                Event::Head { stream_id: id, head, boundary } => {
                                    let index = index(id.id());
                                    assert!(!mem::replace(&mut heads[index], true));
                                    if index == 1 && late {
                                        tls::Rpc::refusal(&head, boundary, b"12");
                                        status = Some(Code::Unimplemented);
                                        ended[index] = true;
                                        continue;
                                    }
                                    assert_eq!(head.fields().iter().find(|field| field.name == b":status")
                                        .map(|field| field.value), Some(b"200".as_slice()));
                                    assert_eq!(head.fields().iter().any(|field|
                                        field.name == b"content-type" && field.value == b"application/grpc+proto"
                                    ), index == 1);
                                    assert!(!head.fields().iter().any(|field| field.name == b"grpc-status"));
                                    ended[index] |= boundary == Boundary::End;
                                }
                                Event::Trailers { stream_id: id, head, boundary } => {
                                    let index = index(id.id());
                                    assert_eq!(index, 1, "gRPC trailers stay on their stream");
                                    assert!(heads[index] && !ended[index]);
                                    assert_eq!(boundary, Boundary::End);
                                    let code = Status::from_fields(head.fields()).expect("gRPC status").code();
                                    assert!(status.replace(code).is_none(), "one terminal status");
                                    ended[index] |= boundary == Boundary::End;
                                }
                                Event::Data { stream_id: id, data, boundary } => {
                                    let index = index(id.id());
                                    if index == 1 {
                                        assert_eq!(boundary, Boundary::More, "status ends gRPC");
                                    }
                                    assert!(heads[index] && !ended[index]);
                                    for bytes in data.chunks() {
                                        bodies[index].extend_from_slice(bytes);
                                    }
                                    ended[index] |= boundary == Boundary::End;
                                }
                                Event::Ping { ack: frame::Ack::Complete, opaque } => {
                                    assert_eq!(&opaque, b"old-tail");
                                    assert!(matches!(
                                        client.egress().try_send(http, &[], Boundary::End)
                                            .expect("finish held HTTP input"),
                                        ControlFlow::Continue(0)
                                    ));
                                }
                                event => assert!(matches!(event,
                                    Event::PrefaceComplete | Event::SettingsApplied | Event::SettingsAck
                                ), "unexpected mixed H2 event"),
                            }
                        }
                        if heads == [true; 2] && let Some(held) = grant.take() {
                            assert!(bodies.iter().all(Vec::is_empty));
                            assert_eq!(ended, [false; 2]);
                            tls::Rpc::try_resume(&mut Peer::new(&mut wire, &mut client), &held)
                                .expect("connection credit after both heads");
                        }
                        if hold {
                            let sizes = bodies.each_ref().map(Vec::len);
                            if sizes != [WINDOW as usize; 2] {
                                assert!(sizes.into_iter().all(|n| n <= WINDOW as usize));
                                continue;
                            }
                            assert_eq!(ended, [false; 2]);
                            hold = false;
                        }
                        Peer::new(&mut wire, &mut client).try_flush().expect("mixed H2 acknowledgments");
                        if late && ended[1] {
                            late = false;
                            assert!(!heads[0], "HTTP input holds the other physical slot");
                            assert!(matches!(
                                client.egress().try_send(rpc.expect("finished gRPC"), &[], Boundary::End)
                                    .expect("late gRPC input end"),
                                ControlFlow::Continue(0)
                            ));
                            client.ping(*b"old-tail").expect("late input fence");
                            Peer::new(&mut wire, &mut client).try_flush().expect("old input tail and fence");
                        }
                    }
                    assert!(!hold && grant.is_none());
                    assert_eq!(bodies[0], RESPONSE);
                    assert_eq!(bodies[1], frame.repeat(messages), "exact lazy response count");
                    assert_eq!(status, rpc.map(|_| expected));
                }
                if !link {
                    tls::Rpc::try_rejected(&mut Peer::new(&mut wire, &mut client))
                        .expect("HTTP and trailers-only gRPC refusals");
                }
                let mut batch = Vec::new();
                let stream = client.egress().request(HEADERS, Boundary::End)
                    .expect("request with incomplete initial head");
                layout::Headers::new(stream, Boundary::End, frame::Block::More, None, &[0])
                    .expect("partial head").encode(&mut batch).expect("head bytes");
                assert_eq!(wire.write(&batch).expect("partial head plaintext record"), batch.len());
                wire.flush().expect("publish partial head");
                stream
                };
                let mut input = [0; 4096];
                'terminal: loop {
                    let read = wire.read(&mut input).expect("terminal H2 response");
                    assert_ne!(read, 0, "terminal GOAWAY");
                    let _ = client.ingress().ingest(&input[..read]).expect("deadline ingress");
                    while let Some(event) = Peer::try_event(&mut client).expect("decode input") {
                        match event {
                            Event::GoAway { last_stream_id: last, error, .. } => {
                                if !pressure { assert_eq!(last, stream); }
                                assert_eq!(error, if pressure {
                                    ErrorCode::EnhanceYourCalm
                                } else {
                                    ErrorCode::InternalError
                                });
                                break 'terminal;
                            }
                            event => assert!(pressure && matches!(event,
                                Event::PrefaceComplete | Event::SettingsApplied | Event::SettingsAck
                            ), "unexpected partial head response"),
                        }
                    }
                }
                wire.sock.read_to_end(&mut Vec::new()).expect("mixed TLS retirement");
            },
        ).expect("HTTP and gRPC share one TLS H2 connection");
    }
}
