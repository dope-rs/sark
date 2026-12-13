use std::{
    array,
    time::{Duration, Instant},
};

use dope_quic::{
    conn::{
        life::options::{Config, Options},
        stream::resident,
    },
    errors::Code,
    wire::{
        stream::{Direction, Id},
        varint::VarInt,
    },
};
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::field::metadata::block::{self, ContentError},
    literal,
};
use sark_h3::{
    conn,
    conn::{
        event::{Event, Origin, Rejection},
        io::Step,
        options,
    },
    frame::{self, ErrorCode, Payload},
    link::Flush,
    manifold::{self, Session},
    qpack::stream::Instruction,
};

use crate::common::{
    conn::{bridge::Pair, build::Fields as _},
    field::entry,
    message::promise::Authority,
};

#[test]
fn qpack_cancel_stops_send() {
    for received in [false, true] {
        let mut options = Config::from(Pair::try_config().expect("server options"));
        options.streams.max_send_bytes = 1027;
        let options = Options::try_from(options).expect("bounded output");
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_with(options, Pair::try_config().expect("client options"))
            .expect("QUIC pair");
        let mut h3 = Session::<_, block::Plan>::new().expect("server H3");
        let control = server
            .access(|mut scope| h3.egress().start_scope(&mut scope))
            .expect("control stream");
        let id =
            client.access(|mut scope| scope.sender().open_bidi().expect("request stream").id());
        let mut now = Instant::now();
        if received {
            let request = Authority.try_headers().expect("request HEADERS");
            client.access(|mut scope| {
                let send = scope.registry().resolve_send(id).expect("request sender");
                scope.sender().send(send, &request).expect("request bytes");
                scope.sender().finish(send).expect("request FIN");
            });
            now = client.view().send_at(now);
            Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
            Pair::try_receive(&mut h3, &mut server).expect("request ingress");
            server.access(|mut scope| {
                while !matches!(
                    h3.ingress()
                        .consume(&mut scope, |_| ())
                        .expect("completed request"),
                    Step::Idle
                ) {}
            });
            h3.send()
                .headers(id, [literal!(entry(b":status", b"200"))], Boundary::More)
                .expect("response headers");
            for len in [64, 1024] {
                h3.send()
                    .owned(id, vec![7; len], Boundary::More)
                    .expect("response owner");
            }
            assert!(matches!(
                server
                    .access(|mut scope| h3.egress().settle_scope(&mut scope))
                    .expect("each complete DATA write fits the native limit"),
                Flush::Blocked
            ));
            assert_eq!(h3.h3().retained(id).expect("staged owner").resident, 1024);
            assert!(server.view().try_buffered(id).expect("response sender") > 0);
        }

        let mut feedback = Vec::from(frame::STREAM_TYPE_QPACK_DECODER.pack().as_ref());
        for stream in [control, id] {
            Instruction::StreamCancellation {
                stream_id: stream.get(),
            }
            .try_encode(&mut feedback)
            .expect("encode stream cancellation");
        }
        client.access(|mut scope| {
            let decoder = scope.sender().open_uni().expect("decoder stream");
            scope
                .sender()
                .send(decoder, &feedback)
                .expect("QPACK cancellation");
        });
        now = client.view().send_at(now + Duration::from_millis(1));
        Pair::try_send(&mut space, &mut client, &mut server, now)
            .expect("cancellation precedes STOP_SENDING");
        Pair::try_receive(&mut h3, &mut server).expect("cancellation ingress");
        server.access(|mut scope| {
            let mut stopped = 0;
            loop {
                match h3
                    .ingress()
                    .consume(&mut scope, |event| {
                        matches!(event, Event::Stopped { stream_id: stream, error_code: error, .. }
                        if *stream == id
                            && *error == Code::from_u16(ErrorCode::RequestCancelled.wire_code()))
                    })
                    .expect("response cancellation")
                {
                    Step::Item(matched) => {
                        assert!(matched);
                        stopped += 1;
                    }
                    Step::More => {}
                    Step::Idle => break,
                }
            }
            assert_eq!(stopped, 1);
            let view = scope.view();
            assert!(!view.try_open(id).expect("cancelled request"));
            assert_eq!(view.try_buffered(id).expect("cancelled request"), 0);
            assert!(view.try_open(control).expect("control sender"));
        });
        Pair::try_receive(&mut h3, &mut server)
            .expect("native Stopped preserves the original resident generation");
        server.access(|mut scope| {
            while !matches!(
                h3.ingress()
                    .consume(&mut scope, |_| ())
                    .expect("native terminal callback after immediate cancellation"),
                Step::Idle
            ) {}
        });
        assert!(h3.h3().retained(id).expect("released output").is_empty());
        assert_eq!(h3.h3().wire_len(), 0);
    }
}

#[test]
fn goaway_preserves_ids() {
    let Pair {
        client: mut quic,
        mut server,
        mut space,
    } = Pair::try_new().expect("QUIC pair");
    let mut h3 = Session::<_, block::Response>::new().expect("H3 client");
    server.access(|mut scope| {
        let control = scope.sender().open_uni().expect("peer control");
        scope
            .sender()
            .send(control, &[0, 4, 0, 7, 1, 0])
            .expect("peer shutdown");
    });
    let now = server.view().send_at(Instant::now());
    Pair::try_send(&mut space, &mut server, &mut quic, now).expect("peer shutdown transfer");
    Pair::try_receive(&mut h3, &mut quic).expect("control ingress");
    quic.access(|mut scope| {
        assert!(matches!(
            h3.egress().open_scope(&mut scope),
            Err(manifold::Error::H3(conn::Error::GoAway(0)))
        ));
        let next = scope
            .sender()
            .open_handle(Direction::Bidi)
            .expect("untouched stream id");
        assert_eq!(next.id(), Id::ZERO);
    });
}

#[test]
fn raw_terminal_binding() {
    for order in [[false, true], [true, false]] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut h3 = Session::<_, block::Response>::new().expect("H3 client");
        let id = client.access(|mut scope| {
            let target = h3.egress().open_scope(&mut scope).expect("request");
            let id = target.stream_id();
            let handle = scope.registry().handle(id).expect("resident");
            handle.try_bind(&mut scope, 7).expect("binding");
            let send = scope.registry().resolve_send(id).expect("send stream");
            scope
                .sender()
                .send(send, b"request")
                .expect("request bytes");
            id
        });
        let mut now = client.view().send_at(Instant::now());
        Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
        let code = Code::from_u16(42);
        let mut retired = false;
        for reset in order {
            retired |= reset;
            server.access(|mut scope| {
                if reset {
                    let send = scope.registry().resolve_send(id).expect("response stream");
                    scope
                        .sender()
                        .reset(send, code, &mut ())
                        .expect("peer reset");
                } else {
                    let recv = scope.registry().resolve_recv(id).expect("request stream");
                    scope.sender().stop(recv, code).expect("peer stop");
                }
            });
            now = server.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut server, &mut client, now).expect("terminal transfer");
            Pair::try_receive(&mut h3, &mut client).expect("raw notification");
            client.access(|mut scope| {
                let consumed = h3
                    .ingress()
                    .consume(&mut scope, |event| match (reset, event) {
                        (
                            true,
                            Event::Reset {
                                stream_id: stream,
                                error_code: error,
                                origin: Origin::Transport,
                                ..
                            },
                        )
                        | (
                            false,
                            Event::Stopped {
                                stream_id: stream,
                                error_code: error,
                                origin: Origin::Transport,
                            },
                        ) => *stream == id && *error == code,
                        _ => false,
                    })
                    .expect("consume terminal");
                assert!(matches!(consumed, Step::Item(true)));
                let handle = scope.registry().handle(id);
                if retired {
                    if let Some(handle) = handle {
                        assert!(matches!(
                            handle.try_release(&mut scope),
                            Ok(resident::Release::Vacant)
                        ));
                    }
                } else {
                    let slot = handle
                        .expect("remaining resident")
                        .try_slot(&scope)
                        .expect("remaining binding");
                    assert_eq!(slot, Some(7));
                }
            });
        }
    }
}

#[test]
fn stop_keeps_final_headers() {
    for order in [[true, false], [false, true]] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut h3 = Session::<_, block::Response>::new().expect("H3 client");
        let id = client.access(|mut scope| {
            let target = h3.egress().open_scope(&mut scope).expect("request");
            h3.send()
                .bind(target)
                .expect("request owner")
                .headers(Authority, Boundary::More)
                .expect("request headers");
            h3.egress()
                .settle_scope(&mut scope)
                .expect("request output");
            target.stream_id()
        });
        let mut now = client.view().send_at(Instant::now());
        Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
        let code = Code::from_u16(42);
        let headers = [literal!(entry(b":status", b"200"))]
            .try_headers()
            .expect("response headers");
        for stop in order {
            server.access(|mut scope| {
                if stop {
                    let recv = scope.registry().resolve_recv(id).expect("request stream");
                    scope.sender().stop(recv, code).expect("peer stop");
                } else {
                    let send = scope.registry().resolve_send(id).expect("response stream");
                    scope.sender().send(send, &headers).expect("response bytes");
                    scope.sender().finish(send).expect("response FIN");
                }
            });
            now = server.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut server, &mut client, now).expect("peer transfer");
            Pair::try_receive(&mut h3, &mut client).expect("queue peer event");
        }
        client.access(|mut scope| {
            let handle = scope.registry().handle(id).expect("resident");
            assert!(scope.registry().try_recv_eof(handle).expect("native EOF"));
            let stopped = h3
                .ingress()
                .consume(&mut scope, |event| {
                    matches!(event, Event::Stopped { stream_id: stream, error_code: error, .. }
                        if *stream == id && *error == code)
                })
                .expect("consume stop");
            assert!(matches!(stopped, Step::Item(true)));
            assert!(matches!(
                handle.try_attach(&mut scope),
                Ok(resident::Attach::Present)
            ));
            let finished = h3
                .ingress()
                .consume(&mut scope, |event| {
                    matches!(event, Event::Headers { message, .. }
                        if message.stream_id() == id && message.boundary() == Boundary::End)
                })
                .expect("consume final headers");
            assert!(matches!(finished, Step::Item(true)));
            if let Some(handle) = scope.registry().handle(id) {
                assert!(matches!(
                    handle.try_release(&mut scope),
                    Ok(resident::Release::Vacant)
                ));
            }
        });
    }
}

#[test]
fn reset_drains_last_credit() {
    let mut response = [literal!(entry(b":status", b"200"))]
        .try_headers()
        .expect("response headers");
    let mut healthy = response.clone();
    let prefix = response.len();
    let code = Code::from_u16(42);
    for (full, ignored, data, debt) in [(false, 31, &[7; 64][..], 3), (true, 33, &[7; 68][..], 5)] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut config = options::Config::default();
        if full {
            config.ingress.event_capacity = 1;
        }
        healthy.truncate(prefix);
        response.truncate(prefix);
        Payload::encode(frame::TYPE_DATA, data, &mut healthy).expect("DATA frame");
        for _ in 0..ignored {
            Payload::encode(VarInt::from_u8(0x21), &[], &mut response).expect("ignorable frame");
        }
        Payload::encode(frame::TYPE_DATA, &[7], &mut response)
            .expect("last DATA retains queued credit");
        config.ingress.retained_bytes = healthy.len();
        let mut h3 = Session::<_, block::Response>::with_config(config).expect("H3 client");
        let mut now = Instant::now();
        for (reset, response) in [(true, &response), (false, &healthy)] {
            let id = client.access(|mut scope| {
                let target = h3.egress().open_scope(&mut scope).expect("request");
                h3.send()
                    .bind(target)
                    .expect("request owner")
                    .headers(Authority, Boundary::End)
                    .expect("request headers");
                h3.egress()
                    .settle_scope(&mut scope)
                    .expect("request output");
                target.stream_id()
            });
            now = client.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut client, &mut server, now).expect("request transfer");
            now = server.view().send_at(now + Duration::from_millis(30));
            Pair::try_send(&mut space, &mut server, &mut client, now)
                .expect("request FIN acknowledgement");
            let view = client.view();
            assert_eq!(view.try_buffered(id).expect("request sender"), 0);
            assert!(!view.try_open(id).expect("request sender"));
            server.access(|mut scope| {
                let send = scope.registry().resolve_send(id).expect("response stream");
                scope.sender().send(send, response).expect("response bytes");
                scope.sender().finish(send).expect("response FIN");
            });
            now = server.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut server, &mut client, now).expect("response transfer");
            Pair::try_receive(&mut h3, &mut client).expect("queue response");
            client.access(|mut scope| {
                if !reset || full {
                    assert!(matches!(
                        h3.ingress()
                            .consume(
                                &mut scope,
                                |event| matches!(event, Event::Headers { message, .. }
                            if message.stream_id() == id && message.boundary() == Boundary::More)
                            )
                            .expect("response headers"),
                        Step::Item(true)
                    ));
                }
                if reset {
                    let handle = scope.registry().handle(id).expect("resident");
                    assert!(scope.registry().try_recv_eof(handle).expect("native FIN"));
                    if full {
                        assert!(matches!(
                            h3.ingress()
                                .consume(&mut scope, Event::stream_id)
                                .expect("deferred DATA"),
                            Step::More
                        ));
                    }
                }
            });
            if reset {
                server.access(|mut scope| {
                    let send = scope.registry().resolve_send(id).expect("response stream");
                    scope
                        .sender()
                        .reset(send, code, &mut ())
                        .expect("peer reset");
                });
                now = server.view().send_at(now + Duration::from_millis(1));
                Pair::try_send(&mut space, &mut server, &mut client, now).expect("reset transfer");
                Pair::try_receive(&mut h3, &mut client)
                    .expect("replace queued terminal with peer reset");
            }
            client.access(|mut scope| {
                assert!(matches!(
                    h3.ingress()
                        .consume(&mut scope, |event| match (reset, event) {
                            (
                                true,
                                Event::Reset {
                                    stream_id: stream,
                                    error_code: error,
                                    released,
                                    ..
                                },
                            ) => *stream == id && *error == code && *released == debt,
                            (false, Event::Data { message, .. }) =>
                                message.stream_id() == id && message.boundary() == Boundary::End,
                            _ => false,
                        })
                        .expect("terminal delivery reconciles receive credit"),
                    Step::Item(true)
                ));
                if let Some(handle) = scope.registry().handle(id) {
                    assert!(matches!(
                        handle.try_release(&mut scope),
                        Ok(resident::Release::Vacant)
                    ));
                }
                assert!(matches!(
                    h3.ingress()
                        .consume(&mut scope, Event::stream_id)
                        .expect("drained ingress"),
                    Step::Idle
                ));
            });
        }
    }
}

#[test]
fn reject_drains_inflight() {
    let headers = [
        literal!(entry(b":method", b"POST")),
        literal!(entry(b":scheme", b"https")),
        literal!(entry(b":authority", b"example.test")),
        literal!(entry(b":path", b"/")),
        literal!(entry(b"content-length", b"0")),
    ]
    .try_headers()
    .expect("request headers");
    let mut invalid = headers.clone();
    Payload::encode(frame::TYPE_DATA, b"x", &mut invalid).expect("excess DATA");
    let mut inflight = Vec::new();
    Payload::encode(frame::TYPE_DATA, b"inflight", &mut inflight).expect("inflight DATA");
    let code = Code::from_u16(ErrorCode::Message.wire_code());
    for reset in [false, true] {
        let Pair {
            mut server,
            mut client,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut h3 = Session::<_, block::Plan>::new().expect("H3 server");
        let [bad, healthy] = client.access(|mut scope| {
            array::from_fn(|_| {
                scope
                    .sender()
                    .open_handle(Direction::Bidi)
                    .expect("request stream")
                    .id()
            })
        });
        let mut now = Instant::now();
        let mut observed = [0; 4];
        for stage in 0..3 {
            client.access(|mut scope| {
                let rejected = scope.registry().resolve_send(bad).expect("open sender");
                match stage {
                    0 => scope
                        .sender()
                        .send(rejected, &invalid)
                        .expect("unfinished malformed request"),
                    1 => {
                        scope
                            .sender()
                            .send(rejected, &inflight)
                            .expect("continuation before peer sees STOP");
                        let next = scope
                            .registry()
                            .resolve_send(healthy)
                            .expect("healthy sender");
                        scope
                            .sender()
                            .send(next, &headers)
                            .expect("healthy request");
                        scope.sender().finish(next).expect("healthy FIN");
                    }
                    _ if reset => scope
                        .sender()
                        .reset(rejected, code, &mut ())
                        .expect("late RESET"),
                    _ => scope.sender().finish(rejected).expect("late FIN"),
                }
            });
            now = client.view().send_at(now + Duration::from_millis(1));
            Pair::try_send(&mut space, &mut client, &mut server, now)
                .expect("client sends with server STOP and RESET still queued");
            Pair::try_receive(&mut h3, &mut server).expect("native request ingress");
            server.access(|mut scope| {
                loop {
                    let step = h3
                        .ingress()
                        .consume(&mut scope, |event| {
                            let index = match (stage, event) {
                                (0, Event::Headers { message, .. })
                                    if message.stream_id() == bad =>
                                {
                                    0
                                }
                                (
                                    0,
                                    Event::Rejected {
                                        stream_id: stream,
                                        error:
                                            Rejection::Content(ContentError::Exceeded {
                                                remaining: 0,
                                                actual: 1,
                                            }),
                                    },
                                ) if *stream == bad => 1,
                                (1, Event::Headers { message, .. })
                                    if message.stream_id() == healthy
                                        && message.boundary() == Boundary::End =>
                                {
                                    2
                                }
                                (2, Event::Finished { stream_id: stream })
                                    if !reset && *stream == bad =>
                                {
                                    3
                                }
                                (
                                    2,
                                    Event::Reset {
                                        stream_id: stream,
                                        error_code: error,
                                        ..
                                    },
                                ) if reset && *stream == bad && *error == code => 3,
                                _ => observed.len(),
                            };
                            assert!(
                                index < observed.len(),
                                "unexpected H3 event in stage {stage}"
                            );
                            observed[index] += 1;
                        })
                        .expect("scoped message delivery");
                    if matches!(step, Step::Idle) {
                        break;
                    }
                }
                let resident = scope.registry().handle(bad);
                match resident {
                    Some(handle) if stage < 2 => {
                        assert!(
                            !scope
                                .registry()
                                .try_recv_eof(handle)
                                .expect("open receiver")
                        );
                        assert!(matches!(
                            handle.try_attach(&mut scope),
                            Ok(resident::Attach::Present)
                        ));
                    }
                    Some(handle) => assert!(matches!(
                        handle.try_release(&mut scope),
                        Ok(resident::Release::Vacant)
                    )),
                    None => assert_eq!(stage, 2),
                }
                assert!(!scope.view().output().lifecycle.state.is_closing());
            });
        }
        assert_eq!(observed, [0, 1, 1, 1]);
    }
}

#[test]
fn unknown_uni_drops_owner() {
    for (parsed, reset) in [(false, true), (true, true), (true, false)] {
        let Pair {
            mut client,
            mut server,
            mut space,
        } = Pair::try_new().expect("QUIC pair");
        let mut h3 = Session::<_, block::Response>::new().expect("H3 client");
        let id = server.access(|mut scope| {
            let send = scope.sender().open_uni().expect("unknown stream");
            scope.sender().send(send, &[0x21]).expect("unknown type");
            send.id()
        });
        let mut now = server.view().send_at(Instant::now());
        Pair::try_send(&mut space, &mut server, &mut client, now).expect("unknown stream transfer");
        if parsed {
            Pair::try_receive(&mut h3, &mut client).expect("unknown stream ingress");
            client.access(|mut scope| {
                assert!(matches!(
                    h3.ingress().consume(&mut scope, |_| ()),
                    Ok(Step::Idle)
                ));
            });
        }
        let code = Code::from_u16(42);
        server.access(|mut scope| {
            let send = scope.registry().resolve_send(id).expect("unknown stream");
            if reset {
                scope
                    .sender()
                    .reset(send, code, &mut ())
                    .expect("peer reset");
            } else {
                scope.sender().finish(send).expect("peer FIN");
            }
        });
        now = server.view().send_at(now + Duration::from_millis(1));
        Pair::try_send(&mut space, &mut server, &mut client, now).expect("terminal transfer");
        Pair::try_receive(&mut h3, &mut client).expect("terminal ingress");
        client.access(|mut scope| {
            let event = h3
                .ingress()
                .consume(&mut scope, |event| {
                    matches!(event, Event::Reset { stream_id: stream, error_code: error, origin, .. }
                    if *stream == id && *error == code
                        && *origin == if parsed { Origin::Transport } else { Origin::Wire })
                })
                .expect("terminal consumption");
            assert!(matches!(
                (reset, event),
                (true, Step::Item(true)) | (false, Step::Idle)
            ));
            assert!(scope.registry().handle(id).is_none());
        });
    }
}
