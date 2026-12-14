use std::{cell::Cell, num::NonZero, time::Duration};

use crate::common::h2::{
    apps::{NESTED_JSON, RETAINED_NAME},
    events::{Log, Probe, Rejection},
    facts::{GuardProbe, Identity, State},
    peer::Peer,
    server::{CONFIG, Failure, Request, Server},
};

use dope_test::harness::server::Pair;
use sark_core::{
    http::field::{Entry, Lower, Pseudo, Value},
    literal,
};
use sark_core::{
    life::mode::{self, Observed},
    manifold::stream::Boundary,
};
use sark_h2::{conn::event::Event, frame::numbers::Increment};

#[test]
fn folds_scalar_until_fin() {
    Server::check(CONFIG, 8, |peer| {
        let mut fields = Request::new(b"/decimal?a=1&b=2")
            .try_headers()
            .expect("numeric fields");
        fields.swap(0, 2);
        let numeric = peer
            .client
            .egress()
            .request(fields, Boundary::More)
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
        let (headers, body) = peer
            .try_response(raw)
            .expect("raw response before numeric FIN");
        assert_eq!(
            headers
                .iter()
                .find(|field| field.name == b":status")
                .map(|f| f.value.as_slice()),
            Some(b"200".as_slice())
        );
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
    })
    .expect("H2 mixed scalar/raw/task runtime")
    .expect("H2 peer connection");
}

#[test]
fn preserves_unsent_suffix() {
    Server::check(CONFIG, 2, |peer| {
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
        loop {
            if let Event::Data {
                stream_id: id,
                data,
                boundary,
            } = peer.try_next(&mut input).expect("response prefix")
            {
                assert_eq!(id.id(), stream);
                assert_eq!(boundary, Boundary::More);
                assert!(data.chunks().flatten().copied().eq(*b"12"));
                break;
            }
        }
        peer.try_credit(stream, two).expect("suffix credit");
        assert_eq!(peer.try_response(stream).expect("response FIN").1, b"34");
    })
    .expect("H2 partial exact response")
    .expect("H2 peer");
}

#[test]
fn rejects_atomically() {
    let harness = Pair::bind().expect("H2 harness");
    let mut config = CONFIG;
    config.max_outbound_bytes = 1;

    harness
        .check(
            |context, listener| -> Result<(), Failure> {
                let mut streams = [None; 2];
                Server::new(config, 2, State::default()).try_run(
                    context,
                    listener,
                    Observed::new(Probe::Reject(&mut streams)),
                )?;
                for stream in streams {
                    assert!(
                        matches!(stream, Some((_, Rejection::Retired))),
                        "{stream:?}"
                    );
                }
                Ok(())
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
}

#[test]
fn retains_segmented_json() {
    let mut facts = Vec::new();
    let wire = Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| {
                Server::new(CONFIG, 8, State::default()).try_log(context, listener, &mut facts)
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_settings().expect("settings");
                peer.try_pause().expect("zero stream window");
                let stream = Request::new(b"/nested")
                    .try_start(peer.client, Boundary::More)
                    .expect("start H2 request");
                peer.try_flush().expect("request headers");
                peer.try_credit(stream, Increment::new(2).expect("prefix credit"))
                    .expect("window");
                let mut parts = NESTED_JSON.chunks(11);
                let last = parts.next_back().expect("final fragment");
                for part in parts {
                    peer.try_send(stream, part, Boundary::More)
                        .expect("fragment");
                    peer.try_flush().expect("H2 peer flush");
                }
                peer.try_send(stream, last, Boundary::End)
                    .expect("request FIN");
                peer.try_flush().expect("H2 peer flush");

                let mut input = [0; 4096];
                let mut ok = false;
                loop {
                    match peer.try_next(&mut input).expect("response prefix") {
                        Event::Head {
                            stream_id: id,
                            head,
                            boundary,
                        } => {
                            assert_eq!(id.id(), stream);
                            assert_eq!(boundary, Boundary::More);
                            ok = head
                                .fields()
                                .iter()
                                .any(|f| f.name == b":status" && f.value == b"200");
                        }
                        Event::Data {
                            stream_id: id,
                            data,
                            boundary,
                        } => {
                            assert!(ok);
                            assert_eq!(id.id(), stream);
                            assert_eq!(boundary, Boundary::More);
                            assert!(data.chunks().flatten().copied().eq(*b"re"));
                            break;
                        }
                        _ => {}
                    }
                }
                peer.try_credit(stream, Increment::new(6).expect("suffix credit"))
                    .expect("window");
                assert_eq!(
                    peer.try_response(stream).expect("response FIN").1,
                    b"tained"
                );
                u64::from(stream.into_u32())
            },
            |result| result.expect("H2 server"),
        )
        .expect("H2 task runtime");

    let key = facts
        .iter()
        .find_map(|&(kind, id)| (kind == "exchange-opened").then_some(id))
        .expect("nested stream");
    assert_eq!(Identity::from(key).wire(), wire);
    assert!(facts.contains(&("task-poll-pending", key)));
    let steps = [
        "exchange-opened",
        "input-finished",
        "task-admitted",
        "task-poll-ready",
        "response-committed",
        "terminal",
        "exchange-retired",
    ];
    let events = facts
        .iter()
        .filter(|(kind, _)| kind.starts_with("exchange-") || steps.contains(kind));
    assert!(
        events.copied().eq(steps.map(|kind| (kind, key))),
        "{facts:?}"
    );
}

#[test]
fn direct_stream_fin() {
    use sark_h2::frame::numbers::ErrorCode;

    let harness = Pair::bind().expect("H2 harness");
    let mut facts = Vec::new();
    harness
        .check(
            |context, listener| {
                let log = Cell::new(Vec::new());
                let mut causes = Vec::new();
                let server = Server::new(CONFIG, 1, State::default());
                server
                    .try_run(context, listener, Observed::new(Log(&log, &mut causes)))
                    .map(|()| {
                        assert_eq!(server.state.stream.calls.get(), 3);
                        assert_eq!(causes, ["Install(Binding(Full))"]);
                        facts = log.into_inner();
                    })
                    .map_err(|error| (error, causes))
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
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
                    ErrorCode::InternalError
                );
                for (path, head, length) in [
                    ("/direct/count", false, "0"),
                    (
                        "/direct/count?n=18446744073709551615",
                        true,
                        "18446744073709551615",
                    ),
                ] {
                    let mut fields = Request::new(path.as_bytes())
                        .try_headers()
                        .expect("headers");
                    if head {
                        fields[0] =
                            Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"HEAD")));
                    }
                    let id = peer
                        .client
                        .egress()
                        .request(fields, Boundary::End)
                        .expect("request with no response task");
                    peer.try_flush().expect("held source ingress");
                    let (fields, body) = peer.try_response(id).expect("no-task FIN");
                    assert!(
                        fields
                            .iter()
                            .any(|f| f.name == b":status" && f.value == b"200")
                    );
                    assert!(
                        fields.iter().any(|f| {
                            f.name == b"content-length" && f.value == length.as_bytes()
                        })
                    );
                    assert!(body.is_empty());
                }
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

                let counted = Request::new(b"/direct/count?n=4")
                    .try_start(peer.client, Boundary::End)
                    .expect("counted source");
                peer.try_flush().expect("counted ingress");
                peer.try_credit(counted, Increment::new(4).expect("exact body credit"))
                    .expect("counted window");
                let (fields, body) = peer.try_response(counted).expect("payload-free FIN");
                assert!(
                    fields
                        .iter()
                        .any(|field| { field.name == b"content-length" && field.value == b"4" })
                );
                assert_eq!(body, b"abcd");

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
        .expect("H2 direct stream and native retirement");
    let mut opened = facts
        .iter()
        .filter_map(|&(kind, id)| (kind == "exchange-opened").then_some(id));
    let denied = opened.nth(1).expect("second direct source");
    let empty = opened.next().expect("empty stream");
    let head = opened.next().expect("suppressed stream");
    let observed = facts.into_iter().filter(|&(kind, id)| {
        if id == denied {
            return matches!(
                kind,
                "task-admitted" | "exchange-cancelled" | "exchange-rejected" | "response-committed"
            );
        }
        [empty, head].contains(&id)
            && matches!(
                kind,
                "task-admitted"
                    | "exchange-cancelled"
                    | "exchange-rejected"
                    | "response-committed"
                    | "request-owner-scope-closed"
                    | "terminal"
                    | "exchange-retired"
            )
    });
    let terminal = [empty, head].into_iter().flat_map(|id| {
        [
            ("response-committed", id),
            ("request-owner-scope-closed", id),
            ("terminal", id),
            ("exchange-retired", id),
        ]
    });
    assert!(observed.eq([("exchange-cancelled", denied)].into_iter().chain(terminal)));
}

#[test]
fn dispatches_route_tree() {
    Server::check(CONFIG, 8, |peer| {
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
    })
    .expect("H2 route tree")
    .expect("H2 peer connection");
}

#[test]
fn retains_indexed_header() {
    Server::check(CONFIG, 8, |peer| {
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
        let padding = "x".repeat(96);
        for index in 0..40 {
            let owner = format!("turnover-{index:03}-{padding}");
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
    })
    .expect("H2 retained indexed header runtime")
    .expect("H2 peer connection");
}

#[test]
fn trailers_dispatch_once() {
    Server::check(CONFIG, 8, |peer| {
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
    })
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
    Server::check(CONFIG, 4, |peer| {
        let get = literal!(Value::try_bytes(b"GET"));
        let head = literal!(Value::try_bytes(b"HEAD"));
        for (path, method, status, dated) in [
            (b"/pipeline".as_slice(), get, b"200".as_slice(), true),
            (b"/pipeline", head, b"200", true),
            (b"/lean", get, b"200", false),
            (b"/no-date", get, b"200", false),
            (b"/absent", get, b"404", true),
        ] {
            let mut fields = Request::new(path).try_headers().expect("request headers");
            fields[0] = Entry::pseudo(Pseudo::Method, method);
            let stream = peer
                .client
                .egress()
                .request(fields, Boundary::End)
                .expect("start request");
            peer.try_flush().expect("H2 peer flush");
            let (fields, body) = peer.try_response(stream).expect("response");
            assert!(
                fields
                    .iter()
                    .any(|field| field.name == b":status" && field.value == status)
            );
            if path == b"/pipeline" {
                assert!(
                    fields
                        .iter()
                        .any(|field| field.name == b"content-type" && field.value == b"text/plain")
                );
                if method == head {
                    assert!(body.is_empty());
                    continue;
                }
                assert_eq!(body, b"ok");
            }
            let mut dates = fields.iter().filter(|field| field.name == b"date");
            if dated {
                let date = &dates.next().expect("Date").value;
                assert_eq!(date.len(), 29);
                assert!(date.ends_with(b" GMT"));
            }
            assert!(dates.next().is_none(), "{path:?}");
        }
    })
    .expect("H2 date policy")
    .expect("H2 peer connection");
}
