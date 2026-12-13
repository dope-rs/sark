use crate::common;

use std::time::Duration;

use common::h2::{
    apps::{PHYSICAL_BODY, STATIC_DUPLEX_BODY, STATIC_DUPLEX_INPUT},
    facts::{Identity, State},
    peer::Peer,
    server::{CONFIG, CONNECT, EXTENDED, Request, Server},
};

use dope_test::harness::server::Pair;
use sark_core::http::field::metadata::block::{Connect, Response};
use sark_core::manifold::stream::Boundary;
use sark_h2::conn::{
    config::{self, Settings},
    machine::Connection,
};

#[test]
fn duplex_ownership() {
    let owner = b"h2-duplex-owner".as_slice();
    for (connect, input, expected, stages) in [
        (Connect::Disabled, owner, owner, 1),
        (Connect::Enabled, owner, owner, 1),
        (
            Connect::Disabled,
            STATIC_DUPLEX_INPUT,
            &STATIC_DUPLEX_BODY,
            0,
        ),
    ] {
        let harness = Pair::bind().expect("H2 harness");
        let mut facts = Vec::new();

        harness
            .check(
                |context, listener| {
                    let server = Server::new(CONFIG, 8, State::default());
                    let result = server.try_log(context, listener, &mut facts);
                    assert_eq!(
                        server.state.header.get(),
                        Some(*b"retained-after-pseudo-fields")
                    );
                    result
                },
                |address| {
                    let mut socket =
                        Peer::try_open(address, Duration::from_secs(3)).expect("H2 peer");
                    let mut client = Connection::<Response>::with_config(config::Config {
                        local_settings: Settings {
                            enable_connect_protocol: connect,
                            ..Settings::DEFAULT
                        },
                        recv_window_target: 65_535,
                        ..Default::default()
                    })
                    .expect("CONNECT client config");
                    let mut peer = Peer::new(&mut socket, &mut client);
                    peer.try_settings().expect("H2 peer settings");
                    assert!(peer.client.state().peer().enable_connect_protocol == Connect::Enabled);
                    let mut out = peer.client.egress();
                    let stream = match connect {
                        Connect::Enabled => out.request(EXTENDED, Boundary::More),
                        Connect::Disabled => out.request(CONNECT, Boundary::More),
                    }
                    .expect("CONNECT");
                    peer.try_send(stream, input, Boundary::End)
                        .expect("H2 DATA");
                    peer.try_flush().expect("H2 peer flush");
                    let (headers, body) = peer.try_response(stream).expect("H2 peer response");
                    assert_eq!(
                        headers
                            .iter()
                            .find(|field| field.name == b":status")
                            .map(|field| field.value.as_slice()),
                        Some(&b"200"[..]),
                    );
                    assert_eq!(body, expected);
                },
                |result| result.expect("H2 server"),
            )
            .expect("CONNECT duplex H2 runtime");

        let stream = facts
            .iter()
            .find_map(|&(kind, stream)| (kind == "exchange-opened").then_some(stream))
            .expect("duplex H2 exchange");
        let mut acquired = 0;
        let mut terminal = 0;
        for (kind, id) in facts {
            if id == stream {
                match kind {
                    "response-staging-acquired" => acquired += 1,
                    "terminal" => terminal += 1,
                    "response-handoff" | "response-transport-released" => assert_ne!(stages, 0),
                    _ => {}
                }
            }
        }
        assert_eq!((acquired, terminal), (stages, 1));
    }
}

#[test]
fn guarded_duplex_resume() {
    use common::h2::facts::GuardProbe;
    use sark_core::life::mode;
    use sark_core::{
        http::field::{Entry, Lower, Pseudo, Value},
        literal,
    };

    let mut config = CONFIG;
    config.max_outbound_bytes = 1;
    Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| {
                let server = Server::new(config, 1, State::with_guard(GuardProbe::default()));
                server
                    .try_run(context, listener, mode::Disabled(()))
                    .map(|()| {
                        assert_eq!(server.state.guard_counts(), Some((2, 0)));
                        assert_eq!(server.state.duplex_drops.get(), 2);
                        assert_eq!(
                            server.state.header.get(),
                            Some(*b"retained-after-pseudo-fields")
                        );
                    })
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("extended CONNECT");
                for deferred in [false, true] {
                    let prior = Request::new(b"/direct/count")
                        .try_start(peer.client, Boundary::End)
                        .expect("empty response");
                    if !deferred {
                        peer.try_flush().expect("drain first");
                        peer.try_statuses(&[prior], b"200").expect("idle egress");
                    }
                    let mut fields = EXTENDED;
                    fields[4] =
                        Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/guarded/duplex")));
                    let stream = peer
                        .client
                        .egress()
                        .request(fields, Boundary::More)
                        .expect("guarded CONNECT");
                    let body = if deferred { b"held" } else { b"open" };
                    peer.try_send(stream, body, Boundary::End)
                        .expect("duplex DATA");
                    peer.try_flush().expect("single burst");
                    let ids = [prior, stream];
                    let wanted = if deferred { &ids[..] } else { &ids[1..] };
                    let (_, bodies) = peer.try_statuses(wanted, b"200").expect("guard approved");
                    assert_eq!(bodies.last().expect("duplex echo"), body);
                }
                let mut fields = EXTENDED;
                fields[5] = Entry::new(
                    literal!(Lower::try_bytes(b"content-length")),
                    literal!(Value::try_bytes(b"1")),
                );
                let id = peer
                    .client
                    .egress()
                    .request(fields, Boundary::More)
                    .expect("CONNECT");
                peer.try_flush().expect("declared length");
                peer.try_statuses(&[id], b"400").expect("reject before FIN");
            },
            |result| result.expect("H2 server"),
        )
        .expect("guarded duplex runtime");
}

#[test]
fn reset_reuses_duplex_slot() {
    use sark_h2::{conn::event::Event, frame::numbers::ErrorCode};

    let mut facts = Vec::new();
    Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| {
                let server = Server::new(CONFIG, 1, State::default()).with_config(config::Config {
                    stream_capacity: 1,
                    ..Default::default()
                });
                let result = server.try_log(context, listener, &mut facts);
                assert_eq!(server.state.duplex_drops.get(), 5);
                result
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("settings");
                for (reset, echo) in [
                    (true, None),
                    (true, Some(Boundary::More)),
                    (false, Some(Boundary::End)),
                    (false, Some(Boundary::More)),
                ] {
                    let stream = peer
                        .client
                        .egress()
                        .request(CONNECT, Boundary::More)
                        .expect("start CONNECT");
                    if let Some(boundary) = echo {
                        peer.try_send(stream, b"echo", boundary).expect("send");
                    }
                    peer.try_flush().expect("flush");
                    if echo.is_some() {
                        let (_, body) = peer.try_response(stream).expect("finished output");
                        assert_eq!(body, b"echo");
                    } else {
                        let mut input = [0; 4096];
                        loop {
                            match peer.try_next(&mut input).expect("CONNECT head") {
                                Event::SettingsAck => continue,
                                Event::Head { stream_id: id, .. } if id.id() == stream => break,
                                _ => panic!("expected CONNECT head"),
                            }
                        }
                    }
                    if reset {
                        let (key, _) = peer
                            .client
                            .state()
                            .streams()
                            .get(stream)
                            .expect("open input");
                        peer.client
                            .egress()
                            .try_cancel(key, ErrorCode::Cancel)
                            .expect("reset");
                    } else if echo == Some(Boundary::More) {
                        peer.try_send(stream, &[], Boundary::End).expect("late FIN");
                    }
                }
                let empty = peer
                    .client
                    .egress()
                    .request(CONNECT, Boundary::End)
                    .expect("CONNECT with peer END");
                peer.try_flush().expect("empty CONNECT");
                let mut input = [0; 4096];
                assert!(matches!(
                    peer.try_next(&mut input).expect("CONNECT response"),
                    Event::Head { stream_id, head, boundary: Boundary::More }
                        if stream_id == empty && head.fields().iter().any(|field| {
                            field.name == b":status" && field.value == b"200"
                        })
                ));
                assert!(matches!(
                    peer.try_next(&mut input).expect("empty FIN"),
                    Event::Data { stream_id, data, boundary: Boundary::End }
                        if stream_id == empty && data.is_empty()
                ));
                let next = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("reuse");
                peer.try_flush().expect("flush");
                assert_eq!(peer.try_response(next).expect("successor").1, b"quick");
            },
            |result| result.expect("server"),
        )
        .expect("duplex reset runtime");
    for stream in [3, 5, 7] {
        let mut owners = facts.iter().filter_map(|&(kind, id)| {
            (Identity::from(id).wire() == stream
                && (kind.starts_with("response-staging-")
                    || matches!(kind, "response-handoff" | "response-transport-released")))
            .then_some(kind)
        });
        assert_eq!(owners.next(), Some("response-staging-acquired"));
        assert!(
            matches!(
                (owners.next(), owners.next()),
                (Some("response-staging-buffered"), None)
                    | (
                        Some("response-handoff"),
                        Some("response-transport-released")
                    )
            ),
            "duplex owner settlement for stream {stream}: {facts:?}",
        );
        assert_eq!(owners.next(), None);
    }
    assert!(
        facts
            .iter()
            .filter_map(|&(kind, id)| (kind == "terminal").then_some(Identity::from(id).wire()))
            .eq([1, 3, 5, 7, 9, 11]),
        "one terminal before each reuse: {facts:?}",
    );
}

#[test]
fn duplex_backpressure() {
    use sark_h2::{conn::event::Event, frame::numbers::Increment};

    let harness = Pair::bind().expect("H2 duplex backpressure harness");
    let mut config = CONFIG;
    config.max_outbound_bytes = 1;
    let mut facts = Vec::new();

    let duplex = harness
        .check(
            |context, listener| {
                Server::new(config, 8, State::default()).try_log(context, listener, &mut facts)
            },
            |address| {
                let mut peers = [address; 2].map(|addr| {
                    Peer::try_connect(addr, Duration::from_secs(3)).expect("H2 peer connection")
                });
                let mut blocked = None;
                for ((socket, client), (prefix, tail)) in peers
                    .iter_mut()
                    .zip([(b"other", b"peer"), (b"first", b"last")])
                {
                    let mut peer = Peer::new(socket, client);
                    peer.try_settings().expect("H2 peer settings");
                    if blocked.is_none() {
                        peer.try_pause().expect("pause stream credit");
                    }
                    let first = Request::new(b"/quick")
                        .try_start(peer.client, Boundary::End)
                        .expect("start saturating H2 response");
                    let stream = peer
                        .client
                        .egress()
                        .request(CONNECT, Boundary::More)
                        .expect("start backpressured CONNECT stream");
                    peer.try_send(stream, prefix, Boundary::More)
                        .expect("prefix");
                    peer.try_send(stream, tail, Boundary::End).expect("suffix");
                    peer.try_flush().expect("H2 peer flush");

                    if let Some(held) = blocked {
                        assert_eq!(stream, held);
                        let (_, bodies) = peer
                            .try_statuses(&[first, stream], b"200")
                            .expect("H2 peer statuses");
                        assert_eq!(bodies[0], b"quick");
                        assert_eq!(bodies[1], b"firstlast");
                    } else {
                        peer.try_credit(first, Increment::new(5).expect("quick credit"))
                            .expect("quick window");
                        peer.try_credit(stream, Increment::new(1).expect("prefix credit"))
                            .expect("prefix window");
                        let mut input = [0; 4096];
                        loop {
                            if let Event::Data {
                                stream_id: id,
                                data,
                                boundary,
                            } = peer.try_next(&mut input).expect("first peer prefix")
                                && id.id() == stream
                            {
                                assert_eq!(boundary, Boundary::More);
                                assert!(data.chunks().flatten().copied().eq(*b"o"));
                                break;
                            }
                        }
                        blocked = Some(stream);
                    }
                }
                let stream = blocked.expect("suspended CONNECT");
                let (socket, client) = &mut peers[0];
                let mut peer = Peer::new(socket, client);
                peer.try_credit(stream, Increment::new(8).expect("suffix credit"))
                    .expect("resume first peer");
                assert_eq!(
                    peer.try_response(stream).expect("first peer FIN").1,
                    b"therpeer"
                );
                u64::from(stream.into_u32())
            },
            |result| result.expect("H2 server"),
        )
        .expect("backpressured CONNECT H2 runtime");

    let events = facts
        .iter()
        .filter_map(|&(kind, stream)| {
            (Identity::from(stream).wire() == duplex
                && matches!(kind, "input-finished" | "response-committed" | "terminal"))
            .then_some(kind)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        events,
        [
            "input-finished",
            "response-committed",
            "input-finished",
            "response-committed",
            "terminal",
            "terminal",
        ]
    );
}

#[test]
fn static_burst_no_owner() {
    const BURST: usize = 8;

    let harness = Pair::bind().expect("H2 harness");
    let config = CONFIG;
    let mut facts = Vec::new();

    let streams = harness
        .check(
            |context, listener| {
                Server::new(config, BURST, State::default()).try_log(context, listener, &mut facts)
            },
            move |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                let wanted = [(); BURST].map(|()| {
                    Request::new(b"/physical")
                        .try_start(peer.client, Boundary::End)
                        .expect("burst request")
                });
                peer.try_flush().expect("H2 peer flush");
                let (_, bodies) = peer
                    .try_statuses(&wanted, b"200")
                    .expect("H2 peer statuses");
                assert!(
                    bodies
                        .iter()
                        .all(|body| body.as_slice() == PHYSICAL_BODY.as_slice())
                );
                wanted.map(|stream| u64::from(stream.into_u32()))
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 capacity-fill runtime");

    for (kind, event) in facts {
        if matches!(
            kind,
            "response-staging-acquired"
                | "response-staging-released"
                | "response-handoff"
                | "response-transport-released"
        ) {
            assert!(!streams.contains(&Identity::from(event).wire()), "{kind}");
        }
    }
}

#[test]
fn large_owner_direct() {
    let harness = Pair::bind().expect("H2 harness");
    let config = CONFIG;
    let mut facts = Vec::new();
    let stream = harness
        .check(
            |context, listener| {
                Server::new(config, 1, State::try_body().expect("large response owner"))
                    .try_log(context, listener, &mut facts)
            },
            move |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(5)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                let stream = Request::new(b"/unbounded")
                    .try_start(peer.client, Boundary::End)
                    .expect("start unbounded H2 request");
                peer.try_flush().expect("H2 peer flush");
                let (_, bodies) = peer
                    .try_statuses(&[stream], b"200")
                    .expect("H2 peer statuses");
                assert_eq!(bodies[0].len(), 2 * 1024 * 1024);
                assert!(bodies[0].iter().all(|byte| *byte == 0x6b));
                u64::from(stream.into_u32())
            },
            |result| result.expect("H2 server"),
        )
        .expect("unbounded H2 direct-fallback runtime");

    let mut accepted = 0;
    let mut released = 0;
    for (kind, event) in facts {
        if Identity::from(event).wire() == stream {
            match kind {
                "response-handoff" => accepted += 1,
                "response-transport-released" => released += 1,
                _ => {}
            }
        }
    }
    assert!(
        accepted > 1,
        "the large owner must cross multiple H2 DATA frames"
    );
    assert_eq!(
        accepted, released,
        "every physical owner must settle exactly once"
    );
}
