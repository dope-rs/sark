pub mod common;

use std::{cell::Cell, num::NonZero, time::Duration};

use common::h2::{
    apps::{NESTED_JSON, RETAINED_NAME},
    events::Log,
    facts::{GuardProbe, State},
    peer::Peer,
    server::{CONFIG, Request, Server},
};

use dope_test::harness::server::Pair;
use sark_core::{
    life::mode::{self, Observed},
    manifold::stream::Boundary,
};
use sark_http::field::{Entry, Lower, Pseudo, Value};
use sark_http::literal;

#[test]
fn folds_scalar_until_fin() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let numeric = Request::new(b"/decimal?a=1&b=2")
                .try_start(peer.client, Boundary::More)
                .expect("numeric request");
            peer.try_send(numeric, b"12", Boundary::More)
                .expect("numeric prefix");
            peer.try_flush().expect("prefix ingress");

            let raw = Request::new(b"/segmented")
                .try_start(peer.client, Boundary::More)
                .expect("raw request");
            peer.try_send(raw, b"first-", Boundary::More)
                .expect("raw prefix");
            peer.try_flush().expect("raw prefix ingress");
            peer.try_send(raw, b"second", Boundary::End)
                .expect("raw FIN");
            peer.try_flush().expect("raw suffix ingress");
            let (_, body) = peer
                .try_response(raw)
                .expect("raw response before numeric FIN");
            assert_eq!(body, b"first-second");

            peer.try_send(numeric, b"34", Boundary::More)
                .expect("numeric suffix");
            peer.client
                .egress()
                .trail(
                    numeric,
                    [const {
                        Entry::new(
                            literal!(Lower::try_bytes(b"x-end")),
                            literal!(Value::try_bytes(b"yes")),
                        )
                    }],
                )
                .expect("numeric trailer FIN");
            peer.try_flush().expect("numeric completion ingress");
            let (_, body) = peer.try_response(numeric).expect("numeric response");
            assert_eq!(body, b"1237");

            let empty = Request::new(b"/decimal")
                .try_start(peer.client, Boundary::End)
                .expect("empty numeric request");
            let invalid = Request::new(b"/decimal?a=18446744073709551615&b=1")
                .try_start(peer.client, Boundary::More)
                .expect("invalid numeric request");
            peer.try_send(invalid, b"x", Boundary::End)
                .expect("invalid numeric FIN");
            peer.try_flush().expect("numeric error ingress");
            let (_, bodies) = peer
                .try_statuses(&[empty, invalid], b"400")
                .expect("typed numeric failures");
            assert_eq!(bodies[0].as_slice(), b"empty");
            assert_eq!(bodies[1].as_slice(), b"invalid");

            let fields = Request::new(b"/decimal")
                .try_length(b"2")
                .expect("declared length");
            let stream = peer
                .client
                .egress()
                .request(fields, Boundary::More)
                .expect("incomplete numeric request");
            peer.try_send(stream, b"x", Boundary::End)
                .expect("incomplete HTTP FIN");
            peer.try_flush().expect("incomplete HTTP ingress");
            assert_eq!(
                peer.try_reset(stream)
                    .expect("HTTP failure precedes numeric error"),
                sark_h2::frame::numbers::ErrorCode::ProtocolError
            );
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 mixed scalar/raw/task runtime")
    .expect("H2 peer connection");
}

#[test]
fn preserves_unsent_suffix() {
    use sark_h2::{conn::event::Event, frame::numbers::Increment};
    use std::io::Read as _;

    Server::check(
        CONFIG,
        2,
        |peer| {
            peer.try_settings().expect("settings");
            peer.try_pause().expect("zero stream window");
            let stream = Request::new(b"/decimal")
                .try_start(peer.client, Boundary::More)
                .expect("request");
            peer.try_flush().expect("request headers");
            let two = Increment::new(2).expect("positive stream credit");
            peer.try_credit(stream, two).expect("prefix credit");
            peer.try_send(stream, b"1234", Boundary::End)
                .expect("request FIN");
            peer.try_flush().expect("request DATA");

            let mut input = [0; 4096];
            'prefix: loop {
                let read = peer.socket.read(&mut input).expect("response prefix");
                assert_ne!(read, 0);
                let _ = peer
                    .client
                    .ingress()
                    .ingest(&input[..read])
                    .expect("response ingress");
                while let Some(event) = Peer::try_event(peer.client).expect("response frame") {
                    if let Event::Data {
                        stream_id: id,
                        data,
                        boundary,
                    } = event
                    {
                        assert_eq!(id.id(), stream);
                        assert_eq!(boundary, Boundary::More);
                        assert!(data.chunks().flatten().copied().eq(b"12".iter().copied()));
                        break 'prefix;
                    }
                }
            }
            peer.try_credit(stream, two).expect("suffix credit");
            assert_eq!(peer.try_response(stream).expect("response FIN").1, b"34");
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 partial exact response")
    .expect("H2 peer");
}

#[test]
fn rejects_atomically() {
    let harness = Pair::bind().expect("H2 harness");
    let mut config = CONFIG;
    config.max_outbound_bytes = 1;
    let mut facts = Vec::new();

    harness
        .check(
            |context, listener| {
                let log = Cell::new(Vec::new());
                let mut causes = Vec::new();
                Server::new(config, 2, State::default())
                    .try_run(context, listener, Observed::new(Log(&log, &mut causes)))
                    .map_err(|error| (error, causes))
                    .map(|()| facts = log.into_inner())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                let first = Request::new(b"/missing-first")
                    .try_start(peer.client, Boundary::End)
                    .expect("start first rejected head");
                let second = Request::new(b"/missing-second")
                    .try_start(peer.client, Boundary::End)
                    .expect("start second rejected head");
                peer.try_flush().expect("H2 peer flush");
                let (_, bodies) = peer
                    .try_statuses(&[first, second], b"404")
                    .expect("H2 peer statuses");
                assert!(bodies.iter().all(Vec::is_empty));
            },
            |result| result.expect("H2 server"),
        )
        .expect("H2 rejected-head backpressure runtime");

    let streams = facts
        .iter()
        .filter_map(|&(kind, stream)| (kind == "exchange-opened").then_some(stream))
        .collect::<Vec<_>>();
    assert_eq!(streams.len(), 2);
    for stream in streams {
        let actual = facts
            .iter()
            .filter_map(|&(kind, source)| (source == stream).then_some(kind))
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            [
                "exchange-opened",
                "input-finished",
                "response-committed",
                "request-owner-scope-closed",
                "exchange-rejected",
                "terminal",
                "exchange-retired",
            ],
        );
    }
}

#[test]
fn retains_segmented_json() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let stream = Request::new(b"/nested")
                .try_start(peer.client, Boundary::More)
                .expect("start H2 request");
            let body = NESTED_JSON;
            for (index, segment) in body.chunks(11).enumerate() {
                peer.try_send(
                    stream,
                    segment,
                    if (index + 1) * 11 >= body.len() {
                        Boundary::End
                    } else {
                        Boundary::More
                    },
                )
                .expect("H2 peer send");
                peer.try_flush().expect("H2 peer flush");
            }
            let (headers, response) = peer.try_response(stream).expect("H2 peer response");
            assert_eq!(
                headers
                    .iter()
                    .find(|field| field.name == b":status")
                    .map(|field| field.value.as_slice()),
                Some(&b"200"[..]),
            );
            assert_eq!(response, b"retained");
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 task runtime")
    .expect("H2 peer connection");
}

#[test]
fn direct_stream_fin() {
    use sark_h2::{
        conn::event::Event,
        frame::numbers::{ErrorCode, Increment},
    };

    Server::check(
        CONFIG,
        1,
        |peer| {
            peer.try_settings().expect("settings");
            peer.try_pause().expect("zero stream window");
            let stream = Request::new(b"/direct/stream")
                .try_start(peer.client, Boundary::End)
                .expect("start direct stream");
            peer.try_flush().expect("direct stream ingress");
            peer.try_credit(stream, Increment::new(14).expect("prefix credit"))
                .expect("window");
            let mut input = [0; 4096];
            let mut prefix = Vec::new();
            while prefix.len() < 14 {
                match peer.try_next(&mut input).expect("stream prefix") {
                    Event::Head {
                        stream_id: id,
                        head,
                        boundary,
                    } if id == stream => {
                        assert_eq!(boundary, Boundary::More);
                        assert!(
                            head.fields()
                                .iter()
                                .any(|f| f.name == b":status" && f.value == b"200")
                        );
                    }
                    Event::Data {
                        stream_id: id,
                        data,
                        boundary,
                    } if id == stream => {
                        assert_eq!(boundary, Boundary::More);
                        for part in data.chunks() {
                            prefix.extend_from_slice(part);
                        }
                    }
                    _ => {}
                }
            }
            assert_eq!(prefix, b"alpha-beta-gam");
            let second = Request::new(b"/direct/stream")
                .try_start(peer.client, Boundary::End)
                .expect("concurrent stream");
            peer.try_flush().expect("admission");
            assert_eq!(
                peer.try_reset(second).expect("held source"),
                ErrorCode::RefusedStream
            );
            peer.try_credit(stream, Increment::new(2).expect("suffix credit"))
                .expect("window");
            loop {
                if let Event::Data {
                    stream_id: id,
                    data,
                    boundary,
                } = peer.try_next(&mut input).expect("stream suffix")
                {
                    assert_eq!(id.id(), stream);
                    assert_eq!(boundary, Boundary::End);
                    assert!(data.chunks().flatten().copied().eq(b"ma".iter().copied()));
                    break;
                }
            }
            let next = Request::new(b"/direct/stream")
                .try_start(peer.client, Boundary::End)
                .expect("released source");
            peer.try_flush().expect("admission");
            peer.try_credit(next, Increment::new(16).expect("body credit"))
                .expect("window");
            assert_eq!(
                peer.try_response(next).expect("reused source slot").1,
                b"alpha-beta-gamma"
            );

            let mut fields = Request::new(b"/count?n=18446744073709551615")
                .try_headers()
                .expect("headers");
            fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"HEAD")));
            let stream = peer
                .client
                .egress()
                .request(fields, Boundary::End)
                .expect("request");
            peer.try_flush().expect("flush");
            let (fields, body) = peer.try_response(stream).expect("response FIN");
            assert!(
                fields
                    .iter()
                    .any(|f| f.name == b"content-length" && f.value == b"18446744073709551615")
            );
            assert!(body.is_empty());
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 direct stream and native retirement")
    .expect("H2 peer connection");
}

#[test]
fn dispatches_route_tree() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let last = Request::new(b"/tree7")
                .try_start(peer.client, Boundary::More)
                .expect("start last tree route");
            peer.try_send(last, b"discard", Boundary::More)
                .expect("partial body");
            let middle = Request::new(b"/tree1")
                .try_start(peer.client, Boundary::End)
                .expect("start middle tree route");
            peer.try_flush().expect("H2 peer flush");
            let (_, bodies) = peer.try_statuses(&[middle], b"200").expect("middle route");
            assert_eq!(bodies[0], b"quick");

            peer.try_send(last, b"ed", Boundary::End)
                .expect("finish discarded body");
            peer.try_flush().expect("H2 peer flush");
            let (_, bodies) = peer.try_statuses(&[last], b"200").expect("last route");
            assert_eq!(bodies[0], b"quick");

            for (method, expected) in [
                (literal!(Value::try_bytes(b"GET")), b"ok".as_slice()),
                (literal!(Value::try_bytes(b"HEAD")), b"".as_slice()),
            ] {
                let mut fields = Request::new(b"/pipeline")
                    .try_headers()
                    .expect("declared route headers");
                fields[0] = Entry::pseudo(Pseudo::Method, method);
                let declared = peer
                    .client
                    .egress()
                    .request(fields, Boundary::End)
                    .expect("start declared route");
                peer.try_flush().expect("H2 peer flush");
                let (fields, body) = peer.try_response(declared).expect("declared route");
                let headers: [(&[u8], &[u8]); 2] =
                    [(b":status", b"200"), (b"content-type", b"text/plain")];
                for (name, value) in headers {
                    assert!(
                        fields
                            .iter()
                            .any(|field| field.name == name && field.value == value)
                    );
                }
                assert_eq!(body, expected);
            }
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 route tree")
    .expect("H2 peer connection");
}

#[test]
fn retains_indexed_header() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let retained = peer
                .client
                .egress()
                .request(
                    Request::new(b"/users/beta/teams/alpha/retained-header?q=request-query")
                        .try_named(RETAINED_NAME)
                        .expect("valid named request fields"),
                    Boundary::End,
                )
                .expect("start retained-header request");
            peer.socket.set_nodelay(true).expect("H2 TCP_NODELAY");
            peer.try_fragment(NonZero::new(32).expect("fragment size"))
                .expect("H2 peer fragment");
            for index in 0..40 {
                let owner = format!("turnover-{index:03}-{}", "x".repeat(96));
                peer.client
                    .egress()
                    .request(
                        Request::new(b"/quick")
                            .try_named(owner.as_bytes())
                            .expect("valid request fields"),
                        Boundary::End,
                    )
                    .expect("start table-turnover request");
            }
            peer.try_flush().expect("H2 peer flush");

            let (headers, response) = peer.try_response(retained).expect("H2 peer response");
            assert_eq!(
                headers
                    .iter()
                    .find(|field| field.name == b":status")
                    .map(|field| field.value.as_slice()),
                Some(&b"200"[..]),
            );
            assert_eq!(response, RETAINED_NAME);
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 retained indexed header runtime")
    .expect("H2 peer connection");
}

#[test]
fn projects_segmented_owner() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let stream = Request::new(b"/segmented")
                .try_start(peer.client, Boundary::More)
                .expect("start H2 request");
            peer.try_send(stream, b"first-", Boundary::More)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");
            peer.try_send(stream, b"second", Boundary::End)
                .expect("H2 peer send");
            peer.try_flush().expect("H2 peer flush");

            let (headers, response) = peer.try_response(stream).expect("H2 peer response");
            assert_eq!(
                headers
                    .iter()
                    .find(|field| field.name == b":status")
                    .map(|field| field.value.as_slice()),
                Some(&b"200"[..]),
            );
            assert_eq!(response, b"first-second");
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 segmented sync runtime")
    .expect("H2 peer connection");
}

#[test]
fn trailers_dispatch_once() {
    Server::check(
        CONFIG,
        8,
        |peer| {
            let stream = Request::new(b"/nested")
                .try_start(peer.client, Boundary::More)
                .expect("start trailer-terminated request");
            let body = NESTED_JSON;
            peer.try_send(stream, body, Boundary::More)
                .expect("H2 peer send");
            peer.client
                .egress()
                .trail(
                    stream,
                    [const {
                        Entry::new(
                            literal!(Lower::try_bytes(b"x-checksum")),
                            literal!(Value::try_bytes(b"ok")),
                        )
                    }],
                )
                .expect("send request trailers");
            peer.try_flush().expect("H2 peer flush");

            let (_, response) = peer.try_response(stream).expect("H2 peer response");
            assert_eq!(response, b"retained");
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 trailer task runtime")
    .expect("H2 peer connection");
}

#[test]
fn guard_precedes_body() {
    let harness = Pair::bind().expect("H2 harness");
    let mut config = CONFIG;
    config.max_request_body_bytes = 1;
    config.max_connection_body_bytes = 1;

    harness
        .check(
            move |context, listener| {
                {
                    let server = Server::new(config, 1, State::with_guard(GuardProbe::default()));
                    let result = server.try_run(context, listener, mode::Disabled(()));
                    result.map(|()| server.state.guard_counts())
                }
                .map(|actual| assert_eq!(actual, Some((3, 1))))
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                let stream = Request::new(b"/guarded/body")
                    .try_start(peer.client, Boundary::More)
                    .expect("start guarded H2 request");
                peer.try_send(stream, b"not admitted", Boundary::More)
                    .expect("H2 peer send");
                peer.try_flush().expect("H2 peer flush");

                let (headers, body) = peer.try_response(stream).expect("H2 peer response");
                assert!(
                    headers.iter().any(|field| {
                        field.name == b":status" && field.value.as_slice() == b"401"
                    })
                );
                assert_eq!(body, b"guarded");

                for (path, status) in [
                    (b"/guarded/task/bad".as_slice(), b"400"),
                    (b"/guarded/task/1".as_slice(), b"200"),
                ] {
                    let stream = Request::new(path)
                        .try_start(peer.client, Boundary::End)
                        .expect("guarded task");
                    peer.try_flush().expect("guarded head");
                    peer.try_statuses(&[stream], status)
                        .expect("guarded status");
                }
            },
            |result| result.expect("H2 server"),
        )
        .expect("guarded H2 runtime");
}

#[test]
fn date_follows_route() {
    Server::check(
        CONFIG,
        4,
        |peer| {
            for (path, status, dated) in [
                (b"/pipeline".as_slice(), b"200".as_slice(), true),
                (b"/lean", b"200", false),
                (b"/no-date", b"200", false),
                (b"/absent", b"404", true),
            ] {
                let mut fields = Request::new(path).try_headers().expect("request headers");
                fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
                let stream = peer
                    .client
                    .egress()
                    .request(fields, Boundary::End)
                    .expect("start request");
                peer.try_flush().expect("H2 peer flush");
                let (fields, _) = peer.try_response(stream).expect("response");
                assert!(
                    fields
                        .iter()
                        .any(|field| field.name == b":status" && field.value == status)
                );
                let dates = fields
                    .iter()
                    .filter(|field| field.name == b"date")
                    .map(|field| field.value.as_slice())
                    .collect::<Vec<_>>();
                if dated {
                    assert_eq!(dates.len(), 1, "{path:?}");
                    assert_eq!(dates[0].len(), 29);
                    assert!(dates[0].ends_with(b" GMT"));
                } else {
                    assert!(dates.is_empty(), "{path:?}");
                }
            }
        },
        |result| result.expect("H2 server"),
    )
    .expect("H2 date policy")
    .expect("H2 peer connection");
}
