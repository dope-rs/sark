pub mod common;

use std::{cell::Cell, time::Duration};

use common::h2::{
    events::{Closing, Credit, CreditLog, Log, Probe, Release},
    facts::{GuardProbe, State},
    peer::Peer,
    server::{CONFIG, Failure, Request, Server},
};

use dope_test::harness::server::Pair;
use sark_core::{
    life::{
        audit,
        mode::{self, Observed},
    },
    manifold::stream::Boundary,
};
use sark_h2::{
    conn::{config, event::Event},
    frame::numbers::{ErrorCode, Increment},
};
use sark_http::field::{Entry, Pseudo, Value};
use sark_http::literal;

#[test]
fn records_exchange_life() {
    let harness = Pair::bind().expect("H2 harness");
    let config = CONFIG;
    let mut facts = Vec::new();

    harness
        .check(
            |context, listener| {
                Server::new(config, 8, State::default()).try_log(context, listener, &mut facts)
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                let stream = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("start observed H2 request");
                peer.try_flush().expect("H2 peer flush");
                let (_, body) = peer.try_response(stream).expect("H2 peer response");
                assert_eq!(body, b"quick");
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 runtime");

    let stream = facts
        .iter()
        .find_map(|&(kind, stream)| (kind == "exchange-opened").then_some(stream))
        .expect("one observed H2 exchange");
    let expected = [
        "exchange-opened",
        "head-admitted",
        "input-finished",
        "build-ready",
        "task-admitted",
        "task-poll-ready",
        "response-committed",
        "request-owner-scope-closed",
        "terminal",
        "exchange-retired",
    ];
    let actual = facts.iter().filter_map(|&(kind, source)| {
        (source == stream && expected.contains(&kind)).then_some(kind)
    });
    assert!(actual.eq(expected), "ordered H2 lifecycle: {facts:?}");
    assert!(
        !facts.iter().any(|&(kind, source)| {
            source == stream
                && matches!(
                    kind,
                    "response-staging-acquired"
                        | "response-staging-buffered"
                        | "response-staging-released"
                        | "response-handoff"
                        | "response-transport-released"
                )
        }),
        "{facts:?}"
    );
    assert!(facts.iter().any(|event| event.0 == "session-opened"));
    assert!(facts.iter().any(|event| event.0 == "session-established"));
    let closing = facts
        .iter()
        .position(|event| event.0 == "session-closing")
        .expect("H2 close must publish its closing boundary");
    let audit = facts
        .iter()
        .position(|event| event.0 == "audit")
        .expect("H2 close must publish its canonical final audit");
    let closed = facts
        .iter()
        .position(|event| event.0 == "session-closed")
        .expect("H2 close must publish its terminal session fact");
    assert!(
        closing < audit && audit < closed,
        "H2 close ordering must be closing -> cleanup/audit -> closed: {facts:?}",
    );
}

#[test]
fn close_pending_in_order() {
    Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| -> Result<(), Failure> {
                let mut close = Closing::default();
                let observed = Cell::new(Credit::default());
                Server::new(CONFIG, 8, State::default()).try_run(
                    context,
                    listener,
                    Observed::new(CreditLog {
                        log: Probe::Close(&mut close),
                        state: &observed,
                    }),
                )?;
                assert_eq!(close.opened.len(), 5);
                assert!(
                    close.committed_before_fence,
                    "streams awaiting DATA must allow a ready response in the same ingress turn",
                );
                let released = close.released.expect("session closing");
                let expected = close.opened[..3].iter().flat_map(|&stream| {
                    [
                        (Release::Credit, stream),
                        (Release::Owner, stream),
                        (Release::Terminal, stream),
                        (Release::Retired, stream),
                    ]
                });
                assert!(
                    released.iter().copied().eq(expected),
                    "{:?}",
                    released.as_slice()
                );
                let credit = observed.into_inner();
                assert!(!credit.invalid, "exact H2 body credit arithmetic");
                assert_eq!(credit.reserved.0, 18);
                assert_eq!(credit.closing, Some(credit.reserved));
                assert!(credit.reserved.1 > 0);
                assert_eq!(credit.reserved, credit.released);
                assert!(
                    credit.audit.expect("final H2 audit").is_zero(
                        audit::Capability::PRE_ADMISSION_BYTES
                            .union(audit::Capability::PRE_ADMISSION_CHUNKS)
                    )
                );
                Ok(())
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                for _ in 0..3 {
                    let stream = Request::new(b"/segmented")
                        .try_start(peer.client, Boundary::More)
                        .expect("pending body");
                    peer.try_send(stream, b"first-", Boundary::More)
                        .expect("H2 peer send");
                }
                let mut fields = Request::new(b"/pipeline")
                    .try_headers()
                    .expect("GET headers");
                fields[0] = Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET")));
                let direct = peer
                    .client
                    .egress()
                    .request(fields, Boundary::End)
                    .expect("synchronous request");
                let fence = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("fence stream");
                peer.try_flush().expect("H2 peer flush");
                let (_, bodies) = peer
                    .try_statuses(&[direct, fence], b"200")
                    .expect("H2 replies");
                assert_eq!(bodies[0], b"ok");
                assert_eq!(bodies[1], b"quick");
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 runtime");
}

#[test]
fn reset_pending_owner() {
    let mut facts = Vec::new();
    let mut credit = Credit::default();
    Pair::bind()
        .expect("H2 harness")
        .check(
            |context, listener| {
                let log = Cell::new(Vec::new());
                let mut causes = Vec::new();
                let observed = Cell::new(Credit::default());
                let mut state = State::try_body().expect("owned guard body");
                state.guard = Some(GuardProbe::default());
                let mut limits = CONFIG;
                limits.max_outbound_bytes = 1;
                let server = Server::new(limits, 1, state).with_config(config::Config {
                    ..Default::default()
                });
                server
                    .try_run(
                        context,
                        listener,
                        Observed::new(CreditLog {
                            log: Log(&log, &mut causes),
                            state: &observed,
                        }),
                    )
                    .map_err(|error| (error, causes))
                    .map(|()| {
                        assert!(server.state.body.take().is_none(), "guard consumed owner");
                        (facts, credit) = (log.into_inner(), observed.into_inner())
                    })
            },
            |address| {
                let (mut socket, mut client) =
                    Peer::try_connect(address, Duration::from_secs(3)).expect("H2 peer connection");
                let mut peer = Peer::new(&mut socket, &mut client);
                peer.try_flush().expect("send connection preface");
                peer.try_pause().expect("withhold guard DATA credit");
                let key = peer
                    .client
                    .egress()
                    .request_key(
                        Request::new(b"/guarded/body")
                            .try_headers()
                            .expect("guard request fields"),
                        Boundary::End,
                    )
                    .expect("guard stream");
                let mut input = [0; 4096];
                loop {
                    if let Event::Head {
                        stream_id: id,
                        head,
                        boundary,
                    } = peer.try_next(&mut input).expect("guard response")
                        && id == key
                    {
                        assert!(matches!(boundary, Boundary::More));
                        assert!(
                            head.fields()
                                .iter()
                                .any(|field| field.name == b":status" && field.value == b"401")
                        );
                        break;
                    }
                }
                peer.client.cancel(key, ErrorCode::Cancel);
                let fence = Request::new(b"/quick")
                    .try_start(peer.client, Boundary::End)
                    .expect("fence stream");
                peer.try_flush().expect("send reset and fence");
                peer.try_credit(fence, Increment::new(5).expect("five bytes"))
                    .expect("grant fence DATA credit");
                let (_, reply) = peer.try_response(fence).expect("fence response");
                assert_eq!(reply, b"quick");
            },
            |result| result.expect("H2 server"),
        )
        .expect("observed H2 runtime");

    let stream = facts
        .iter()
        .find_map(|&(kind, stream)| (kind == "exchange-opened").then_some(stream))
        .expect("guard exchange");
    let expected = [
        "response-committed",
        "response-staging-released",
        "exchange-cancelled",
        "terminal",
        "exchange-retired",
    ];
    let actual = facts
        .iter()
        .filter_map(|&(kind, id)| (id == stream && expected.contains(&kind)).then_some(kind));
    assert!(actual.eq(expected), "{facts:?}");
    assert!(
        credit.audit.expect("final H2 audit").is_zero(
            audit::Capability::RESPONSE_STAGING_OWNER_BYTES
                .union(audit::Capability::TRANSPORT_RESPONSE_OWNER_BYTES)
        )
    );
}

#[test]
fn guarded_lengths() {
    let mut limited = CONFIG;
    limited.max_request_body_bytes = 1;
    limited.max_connection_body_bytes = 1;
    for (config, len, boundary, error) in [
        (limited, b"2", Boundary::More, ErrorCode::EnhanceYourCalm),
        (CONFIG, b"1", Boundary::End, ErrorCode::ProtocolError),
    ] {
        Pair::bind()
            .expect("H2 harness")
            .check(
                move |context, listener| {
                    let server = Server::new(config, 1, State::with_guard(GuardProbe::default()));
                    server
                        .try_run(context, listener, mode::Disabled(()))
                        .map(|()| {
                            assert_eq!(server.state.guard_counts(), Some((0, 0)));
                        })
                },
                |address| {
                    let (mut socket, mut client) =
                        Peer::try_connect(address, Duration::from_secs(3))
                            .expect("H2 peer connection");
                    let mut peer = Peer::new(&mut socket, &mut client);
                    let fields = Request::new(b"/guarded/body")
                        .try_length(len)
                        .expect("guard fields");
                    let stream = peer
                        .client
                        .egress()
                        .request(fields, boundary)
                        .expect("guarded request");
                    peer.try_flush().expect("H2 peer flush");
                    assert_eq!(peer.try_reset(stream).expect("H2 peer reset"), error);
                },
                |result| result.expect("H2 server"),
            )
            .expect("guarded H2 runtime");
    }
}
