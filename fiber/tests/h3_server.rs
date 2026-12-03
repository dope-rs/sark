use dope::core::executor::{Build as _, session::Session};
pub mod common;

use std::cell::Cell;

use common::h3::{
    apps::{DUPLEX_INITIAL, FAIR_REQUESTS},
    proof::{
        CancelAction, Cancellation, ConnKey, Dispatch, JSON_INPUT, LARGE_JSON_INPUT,
        NESTED_JSON_INPUT, Proof, RAW_INPUT, Readiness, SEGMENTED_FIRST, SEGMENTED_INPUT,
        request::Spec,
    },
    sessions::Scenario,
};
use dope_quic::wire::stream::Id;
use dope_test::harness::observe::VecCellExt as _;
use sark_core::{
    life::{self, exchange, mode, session::Disabled},
    manifold::stream::Boundary,
};
use sark_h3::{
    conn::{
        self,
        options::{self, Egress},
    },
    frame,
    manifold::{
        self,
        server::{Config, deadline, rotation::Policy},
    },
    qpack::encoder::Encoder,
};

use sark_http::field::{Entry, Lower, Pseudo, Value, literal};

fn run(scenario: Scenario<'_>) -> Proof<'_> {
    run_with(scenario, Disabled)
}

fn run_with<'a>(scenario: Scenario<'a>, lifetime: impl for<'d> Policy<'d>) -> Proof<'a> {
    let name = scenario.name;
    scenario.try_run_with(
        Scenario::plain,
        options::Config::default(),
        None,
        lifetime,
        deadline::Disabled,
        |cause| eprintln!("lifecycle diagnostic: {cause:?}"),
        |probe| Ok(mode::Observed::new(probe)),
        |outcome| outcome.expect(name),
    )
}

#[test]
fn compressed_fields() {
    use sark_http::field::{self, Entry, Lower, Pseudo, Value};

    let method = const { Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET"))) };
    let scheme =
        const { Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))) };
    let path = const {
        Entry::pseudo(
            Pseudo::Path,
            field::literal!(Value::try_bytes(b"/metadata")),
        )
    };
    let host = const {
        Entry::new(
            field::literal!(Lower::try_bytes(b"host")),
            field::literal!(Value::try_bytes(b"x")),
        )
    };
    let ignored = const {
        Entry::new(
            field::literal!(Lower::try_bytes(b"x-ignored")),
            field::literal!(Value::try_bytes(b"discarded value")),
        )
    };
    let name = const {
        Entry::new(
            field::literal!(Lower::try_bytes(b"x-name")),
            field::literal!(Value::try_bytes(b"alice")),
        )
    };
    let length = const {
        Entry::new(
            field::literal!(Lower::try_bytes(b"content-length")),
            field::literal!(Value::try_bytes(b"0")),
        )
    };
    let fields = [method, scheme, path, host, ignored, name, length];
    let mut request = Spec::new(b"/metadata", b"");
    request.head.method = b"GET";
    request.head.fields = Some(&fields);
    request.expect.content_type = Some(b"text/plain");
    run(Scenario::new(
        "generated-head-through-native-dispatch",
        vec![request],
        vec![Some(b"hello-h3")],
    ));
}

#[test]
fn folds_scalar_until_fin() {
    use sark_http::field::{self, Entry, Lower, Value};

    let trailers = [const {
        Entry::new(
            field::literal!(Lower::try_bytes(b"x-end")),
            field::literal!(Value::try_bytes(b"yes")),
        )
    }];
    let mut trailer = Spec::new(b"/decimal", b"7");
    trailer.data.trailers = Some(&trailers);

    let mut split = Spec::new(b"/decimal?a=1&b=2", b"1234");
    split.data.split = Some(2);
    let mut invalid = Spec::new(b"/decimal?a=18446744073709551615&b=1", b"x1");
    invalid.data.split = Some(1);
    invalid.expect.status = b"400";
    let mut empty = Spec::new(b"/decimal", b"");
    empty.expect.status = b"400";
    let mut overflow = Spec::new(b"/decimal", b"18446744073709551616x");
    overflow.data.split = Some(20);
    overflow.expect.status = b"400";
    let mut partial = Spec::new(b"/decimal", b"x");
    partial.data.declared_body_len = Some(2);
    partial.expect.error = Some(frame::ErrorCode::Message);
    partial.expect.input_finished = false;
    let proof = run(Scenario {
        linked: 1,
        ..Scenario::new(
            "mixed-scalar-raw-and-task-completion",
            vec![
                split,
                invalid,
                empty,
                overflow,
                trailer,
                partial,
                Spec::new(b"/body", RAW_INPUT),
                Spec::new(b"/async/quick", b""),
            ],
            vec![
                Some(b"1237"),
                Some(b"invalid"),
                Some(b"empty"),
                Some(b"overflow"),
                Some(b"7"),
                None,
                Some(RAW_INPUT),
                Some(b"quick"),
            ],
        )
    });
    for slot in 0..5 {
        let (_, stream) = proof.replies.streams[slot].expect("scalar stream");
        let finished = proof
            .trace
            .events
            .iter()
            .position(|event| {
                matches!(event,
            life::Event::InputFinished(id) if id.stream() == stream)
            })
            .expect("actual input FIN");
        let commit = proof
            .trace
            .events
            .iter()
            .position(|event| {
                matches!(event,
            life::Event::ResponseCommitted { exchange, .. } if exchange.stream() == stream)
            })
            .expect("scalar response");
        assert!(finished < commit);
        assert!(!proof.trace.events.iter().any(|event| matches!(event,
            life::Event::PreAdmissionReserved { exchange, .. } if exchange.stream() == stream)));
    }
    let mut pending = Spec::new(b"/decimal", b"x");
    pending.data.boundary = Boundary::More;
    pending.expect.input_finished = false;
    let mut followup = Spec::new(b"/async/quick", b"");
    followup.dispatch = Dispatch::AfterCancellation;
    let proof = run(Scenario {
        cancellation: Some(Cancellation {
            action: CancelAction::RequestCancelled,
            readiness: Readiness::HeadAdmitted,
        }),
        ..Scenario::new(
            "scalar-cancellation-before-fin",
            vec![pending, followup],
            vec![None, Some(b"quick")],
        )
    });
    assert!(proof.cancel.issued && proof.cancel.retired && proof.cancel.followup);
}

#[test]
fn sync_rejection() {
    let path = *b"/missing";
    let body = *b"rejected-owner-is-not-retained";
    let mut missing = Spec::new(&path, &body);
    missing.expect.status = b"404";
    missing.expect.input_finished = false;
    missing.data.split = Some(9);
    let mut body = Spec::new(b"/body", RAW_INPUT);
    body.data.split = Some(7);
    run(Scenario {
        linked: 1,
        ..Scenario::new(
            "sync-and-rejection",
            vec![body, missing],
            vec![Some(RAW_INPUT), Some(b"")],
        )
    });

    for (path, body) in [
        (b"/missing".as_slice(), b"".as_slice()),
        (b"/guarded", b""),
        (b"/body", b""),
        (b"/body", b"x"),
    ] {
        let mut request = Spec::new(path, body);
        request.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        let cause = Cell::new(None);
        let proof = Scenario::new("response-preparation-rejected", vec![request], vec![None])
            .try_run_with(
                Scenario::plain,
                Default::default(),
                None,
                Disabled,
                deadline::Disabled,
                |error| assert!(cause.replace(Some(format!("{error:?}"))).is_none()),
                |probe| {
                    {
                        let mut proof = probe.0.write()?;
                        proof.network.protocol.ingress.field_section_bytes = 0;
                    }
                    Ok(mode::Observed::new(probe))
                },
                |outcome| outcome.expect("response preparation rejected"),
            );
        assert_eq!(
            cause.take().as_deref(),
            Some("Encode(FieldSection { remaining: 0, name: 7, value: 3 })")
        );
        assert!(proof.trace.events.iter().any(|event| matches!(
            event,
            life::Event::Terminal {
                outcome: life::Outcome::Rejected,
                ..
            }
        )));
    }
}

#[test]
fn guard_before_fin() {
    let mut guarded = Spec::new(b"/guarded", b"not-admitted");
    guarded.expect.status = b"401";
    guarded.expect.input_finished = false;
    guarded.data.boundary = Boundary::More;
    run(Scenario::new(
        "guard-before-body-fin",
        vec![guarded],
        vec![Some(b"denied")],
    ));
}

#[test]
fn rejects_declared_body() {
    for (path, body, length) in [
        (&b"/guarded"[..], &b""[..], 1),
        (b"/guarded", b"x", 0),
        (b"/missing", b"x", 0),
    ] {
        let mut request = Spec::new(path, body);
        request.data.declared_body_len = Some(length);
        request.expect.error = Some(frame::ErrorCode::Message);
        request.expect.input_finished = false;
        run(Scenario::new(
            "invalid-content-before-response",
            vec![request],
            vec![None],
        ));
    }
}

#[test]
fn extended_duplex() {
    const INPUT: &[u8] = b"h3-duplex-owner";
    let mut request = Spec::duplex(INPUT);
    request.data.split = Some(5);
    request.data.defer_tail = true;
    run(Scenario::new(
        "extended-connect-duplex",
        vec![request],
        vec![Some(INPUT)],
    ));
}

#[test]
fn duplex_segments() {
    const FIRST: &[u8] = b"first-h3-duplex-owner";
    const SECOND: &[u8] = b"second-h3-duplex-owner";
    let mut first = Spec::duplex(FIRST);
    first.data.split = Some(7);
    let mut second = Spec::duplex(SECOND);
    second.data.split = Some(8);
    run(Scenario {
        task_capacity: 2,
        ..Scenario::new(
            "concurrent-segmented-duplex",
            vec![first, second],
            vec![Some(FIRST), Some(SECOND)],
        )
    });
}

#[test]
fn duplex_pressure() {
    for (name, capacity, wire, rejected) in [
        ("duplex-queue-pressure", 2, usize::MAX, false),
        ("duplex-wire-pressure", 8, 75, false),
        ("duplex-regular-wire-pressure", 8, 76, false),
        ("duplex-oversized-output", 8, 70, true),
    ] {
        let mut request = Spec::duplex(b"");
        request.head.protocol = Some(b"sark-start");
        request.head.path = b"/duplex/start";
        request.expect.error = rejected.then_some(frame::ErrorCode::ExcessiveLoad);
        let errors = Cell::new(Vec::new());
        Scenario::new(
            name,
            vec![request],
            vec![(!rejected).then_some(DUPLEX_INITIAL)],
        )
        .try_run_with(
            Scenario::plain,
            options::Config {
                egress: Egress {
                    write_capacity: capacity,
                    wire_bytes: wire,
                    ..Egress::default()
                },
                ..options::Config::default()
            },
            None,
            Disabled,
            deadline::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| Ok(mode::Observed::new(probe)),
            |outcome| outcome.expect(name),
        );
        let expected = if rejected {
            vec![format!(
                "{:?}",
                conn::Error::BudgetWire {
                    retained: 5,
                    additional: 71,
                    limit: 70,
                }
            )]
        } else {
            Vec::new()
        };
        assert_eq!(errors.take(), expected);
    }
}

#[test]
fn classic_duplex() {
    const INPUT: &[u8] = b"h3-classic-duplex-owner";
    run(Scenario::new(
        "classic-connect-duplex",
        vec![Spec::classic(INPUT)],
        vec![Some(INPUT)],
    ));
}

#[test]
fn classic_rejects_length() {
    let mut request = Spec::classic(b"");
    request.data.declared_body_len = Some(1);
    request.data.boundary = Boundary::More;
    request.expect.status = b"400";
    request.expect.input_finished = false;
    run(Scenario::new(
        "classic-connect-declared-body",
        vec![request],
        vec![Some(b"")],
    ));
}

#[test]
fn static_response() {
    use sark_core::life::Event;

    let mut declared = Spec::new(b"/pipeline", b"");
    declared.head.method = b"GET";
    declared.expect.content_type = Some(b"text/plain");
    let proof = run(Scenario::new(
        "static-response-owner-projection",
        vec![Spec::new(b"/async/quick", b""), declared],
        vec![Some(b"quick"), Some(b"ok")],
    ));
    for stream in proof.replies.streams {
        let (_, stream) = stream.expect("completed H3 request");
        assert!(proof.trace.events.iter().any(|event| matches!(
            event,
            Event::ResponseCommitted { exchange, charge, .. }
                if exchange.stream() == stream && charge.is_empty()
        )));
    }
    assert!(
        proof
            .trace
            .events
            .iter()
            .all(|event| !matches!(event, Event::ResponseOwnership(_)))
    );
}

#[test]
fn direct_stream_fin() {
    let mut head = Spec::new(b"/direct/stream", b"");
    head.head.method = b"HEAD";
    run(Scenario::new(
        "direct-stream-fin",
        vec![Spec::new(b"/direct/stream", b""), head],
        vec![Some(b"direct"), Some(b"")],
    ));
}

#[test]
fn async_owners() {
    let mut raw = Spec::new(b"/async/raw", RAW_INPUT);
    raw.data.split = Some(RAW_INPUT.len() / 2);
    let mut segments = Spec::new(b"/segmented", SEGMENTED_INPUT);
    segments.data.split = Some(SEGMENTED_FIRST.len());
    let mut delayed = Spec::new(b"/async/segmented", SEGMENTED_INPUT);
    delayed.data.split = Some(SEGMENTED_FIRST.len());
    let mut json = Spec::new(b"/async/json", JSON_INPUT);
    json.head.content_type = Some(b"application/json");
    json.data.split = Some(JSON_INPUT.len() - 2);
    let mut nested = Spec::new(b"/async/json/nested", NESTED_JSON_INPUT);
    nested.head.content_type = Some(b"application/json");
    nested.data.split = Some(0);
    let mut large = Spec::new(b"/async/json/large", LARGE_JSON_INPUT);
    large.head.content_type = Some(b"application/json");
    let proof = run(Scenario {
        task_capacity: 9,
        linked: 2,
        ..Scenario::new(
            "async-owner-lifetimes",
            vec![
                segments,
                raw,
                Spec::new(b"/async/save", b"saved-across-requests"),
                Spec::new(b"/async/replay", b""),
                delayed,
                json,
                nested,
                large,
                Spec::new(b"/users/beta/teams/alpha", b""),
                Spec::new(b"/async/stream/ok", RAW_INPUT),
            ],
            vec![
                Some(SEGMENTED_INPUT),
                Some(RAW_INPUT),
                Some(b"saved"),
                Some(b"saved-across-requests"),
                Some(b"segmented"),
                Some(JSON_INPUT),
                Some(b"nested"),
                Some(b"large"),
                Some(b"named-h3"),
                Some(RAW_INPUT),
            ],
        )
    });
    assert!(proof.stream.resident.get() > 0);
    assert_eq!(proof.stream.polls.get(), 3);
    assert_eq!(proof.stream.drops.get(), 1);
    assert!(!proof.stream.moved.get());
}

#[test]
fn cancels_all() {
    for (action, followup, name) in [
        (CancelAction::RequestCancelled, false, "reset-cancellation"),
        (
            CancelAction::StopSending,
            false,
            "stop-sending-cancellation",
        ),
        (
            CancelAction::KeyClose,
            false,
            "connection-close-cancellation",
        ),
        (
            CancelAction::RequestCancelled,
            true,
            "active-task-cancel-then-quick",
        ),
        (
            CancelAction::StopSending,
            true,
            "active-task-cancel-then-quick",
        ),
        (CancelAction::Qpack, true, "active-task-cancel-then-quick"),
    ] {
        let cancel = Spec::new(b"/async/cancel", b"");
        let (requests, bodies) = if followup {
            let mut quick = Spec::new(b"/async/quick", b"");
            quick.dispatch = Dispatch::AfterCancellation;
            (vec![cancel, quick], vec![None, Some(b"quick".as_slice())])
        } else {
            (vec![cancel], vec![None])
        };
        let proof = run(Scenario {
            cancellation: Some(Cancellation {
                action,
                readiness: Readiness::TaskPollPending,
            }),
            ..Scenario::new(name, requests, bodies)
        });
        assert!(proof.cancel.issued, "{name}: cancellation was not issued");
        assert_eq!(
            proof.cancel.dropped.get(),
            1,
            "{name}: task future drop count"
        );
        if followup {
            assert!(proof.cancel.retired);
            assert!(proof.cancel.followup);
        }
    }
}

#[test]
fn stop_reserved() {
    use sark_core::life::{Event, Outcome};

    let mut quick = Spec::new(b"/async/quick", b"");
    quick.dispatch = Dispatch::AfterCancellation;
    let proof = run(Scenario {
        cancellation: Some(Cancellation {
            action: CancelAction::StopSending,
            readiness: Readiness::ExchangeOpened,
        }),
        ..Scenario::new(
            "reserved-stop-then-quick",
            vec![Spec::reserved(), quick],
            vec![None, Some(b"quick")],
        )
    });
    assert!(proof.cancel.issued && proof.cancel.retired && proof.cancel.followup);
    let (conn, stream) = proof.replies.streams[0].expect("reserved request stream");
    assert!(proof.replies.streams[1].map(|(connection, _)| connection) == Some(conn));
    let matches = |exchange: &exchange::Id<ConnKey, Id>| {
        exchange.connection() == conn && exchange.stream() == stream
    };
    assert!(proof.trace.events.iter().all(|event| !matches!(
        event,
        Event::HeadAdmitted(exchange) | Event::TaskAdmitted(exchange) if matches(exchange)
    )));
    assert!(proof.trace.events.iter().any(|event| matches!(
        event,
        Event::Terminal {
            exchange,
            outcome: Outcome::Cancelled,
        } if matches(exchange)
    )));
}

#[test]
fn reset_then_followup() {
    use sark_core::life::{Event, Outcome};

    let mut pending = Spec::new(b"/body", b"partial");
    pending.data.declared_body_len = Some(64);
    pending.data.boundary = Boundary::More;
    pending.expect.input_finished = false;
    let mut quick = Spec::new(b"/async/quick", b"");
    quick.dispatch = Dispatch::AfterCancellation;
    let proof = run(Scenario {
        cancellation: Some(Cancellation {
            action: CancelAction::RequestCancelled,
            readiness: Readiness::HeadAdmitted,
        }),
        ..Scenario::new(
            "pending-body-reset-then-quick",
            vec![pending, quick],
            vec![None, Some(b"quick")],
        )
    });
    let (conn, stream) = proof.replies.streams[0].expect("cancelled request stream");
    let matches = |exchange: &exchange::Id<ConnKey, Id>| {
        exchange.connection() == conn && exchange.stream() == stream
    };
    assert!(proof.cancel.issued, "pending request RESET was not issued");
    assert!(
        proof.cancel.retired,
        "pending request did not retire before the follow-up"
    );
    assert_eq!(
        proof.cancel.dropped.get(),
        0,
        "a pending request owned a task"
    );
    assert!(
        proof.cancel.followup,
        "same-connection follow-up was not causally dispatched"
    );
    assert!(
        proof
            .trace
            .events
            .iter()
            .any(|event| matches!(event, Event::HeadAdmitted(exchange) if matches(exchange)))
    );
    assert!(
        proof
            .trace
            .events
            .iter()
            .all(|event| !matches!(event, Event::TaskAdmitted(exchange) if matches(exchange)))
    );
    assert!(proof.trace.events.iter().any(|event| matches!(
        event,
        Event::Terminal {
            exchange,
            outcome: Outcome::Cancelled,
        } if matches(exchange)
    )));
}

#[test]
fn fail_then_followup() {
    let mut underrun = Spec::new(b"/body", b"abc");
    underrun.data.declared_body_len = Some(4);
    underrun.expect.error = Some(frame::ErrorCode::Message);
    underrun.expect.input_finished = false;

    let mut overrun = Spec::new(b"/body", b"abc");
    overrun.data.declared_body_len = Some(2);
    overrun.expect.error = Some(frame::ErrorCode::Message);
    overrun.expect.input_finished = false;

    let mut invalid = Spec::new(b"/async/json", b"{");
    invalid.head.content_type = Some(b"application/json");
    invalid.expect.error = Some(frame::ErrorCode::Message);

    for (name, failed) in [
        ("declared-body-underrun", underrun),
        ("declared-body-overrun", overrun),
        ("streaming-body-malformed", invalid),
    ] {
        let mut followup = Spec::new(b"/body", failed.data.bytes);
        followup.dispatch = Dispatch::AfterFailure;
        let proof = run(Scenario {
            linked: 1,
            ..Scenario::new(
                name,
                vec![failed, followup],
                vec![None, Some(failed.data.bytes)],
            )
        });
        assert!(
            proof.cancel.followup,
            "{name}: same-connection follow-up was not causally dispatched"
        );
    }
}

#[test]
fn json_before_data() {
    use sark_core::life::Event;

    let mut invalid = Spec::new(b"/async/json", b"!x");
    invalid.head.content_type = Some(b"application/json");
    invalid.data.split = Some(1);
    invalid.data.boundary = Boundary::More;
    invalid.expect.error = Some(frame::ErrorCode::Message);
    invalid.expect.input_finished = false;
    let mut followup = Spec::new(b"/body", b"ok");
    followup.dispatch = Dispatch::AfterFailure;
    let errors = Cell::new(Vec::new());
    let proof = Scenario {
        linked: 1,
        ..Scenario::new(
            "json-cleanup-before-next-data",
            vec![invalid, followup],
            vec![None, Some(b"ok")],
        )
    }
    .try_run_with(
        Scenario::plain,
        options::Config::default(),
        None,
        Disabled,
        deadline::Disabled,
        |cause| errors.push(format!("{cause:?}")),
        |probe| Ok(mode::Observed::new(probe)),
        |outcome| outcome.expect("JSON cleanup before next DATA"),
    );
    let errors = errors.take();
    assert_eq!(errors.as_slice(), ["Parse(Invalid)"]);
    let (conn, stream) = proof.replies.streams[0].expect("malformed JSON stream");
    let reserved: usize = proof
        .trace
        .events
        .iter()
        .filter_map(|event| match event {
            Event::PreAdmissionReserved {
                exchange, bytes, ..
            } if exchange.connection() == conn && exchange.stream() == stream => Some(*bytes),
            _ => None,
        })
        .sum();
    assert_eq!(
        reserved, 1,
        "next DATA must stay behind the cleanup barrier"
    );
    assert!(proof.cancel.followup);
}

#[test]
fn stream_observation() {
    use common::h3::probe::Stream;
    use o3::buffer::hold;

    let charge = Cell::new(None);
    let proof = Scenario::new(
        "custom-stream-observer",
        vec![Spec::new(b"/async/stream/resident", b"retained-input")],
        vec![Some(b"retained-")],
    )
    .try_run_with(
        Scenario::plain,
        Default::default(),
        None,
        Disabled,
        deadline::Disabled,
        |_| {},
        |probe| {
            Ok(Stream {
                probe,
                charge: &charge,
            })
        },
        |outcome| outcome.expect("custom stream observation"),
    );
    let resident = proof.stream.resident.get();
    assert!(resident > 0);
    assert_eq!(charge.get(), Some(hold::Charge::from_owner(9, resident)));
}

#[test]
fn response_failure() {
    use o3::buffer::{storage, write::consume};
    use sark_h3::manifold::server::failure::Quiet;
    use sark_http::payload::response::status::Code;

    let length = consume::Error::check(2, 1).err().expect("invalid length");
    for (path, cause, polls, drops) in [
        (
            &b"/async/stream/fail"[..],
            "Read(\"read-failed\")".to_owned(),
            4,
            1,
        ),
        (
            &b"/async/stream/info"[..],
            format!("{:?}", conn::Error::Informational(Code::EARLY_HINTS)),
            0,
            1,
        ),
        (
            &b"/async/short"[..],
            format!(
                "{:?}",
                conn::Error::Build(storage::BuildError::Length(length),)
            ),
            0,
            0,
        ),
    ] {
        let mut failed = Spec::new(path, b"before-error");
        failed.expect.error = Some(frame::ErrorCode::Internal);
        let mut followup = Spec::new(b"/async/quick", b"");
        followup.dispatch = Dispatch::AfterFailure;
        let errors = Cell::new(Vec::new());
        let proof = Scenario::new(
            "quiet-response-error",
            vec![failed, followup],
            vec![None, Some(b"quick")],
        )
        .try_run_with(
            Scenario::plain,
            Default::default(),
            None,
            Disabled,
            deadline::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| Ok(Quiet::new(probe)),
            |outcome| outcome.expect("quiet response failure"),
        );
        assert_eq!(errors.take(), [cause]);
        assert_eq!(proof.stream.heads.get(), 0);
        assert_eq!(proof.stream.polls.get(), polls);
        assert_eq!(proof.stream.drops.get(), drops);
        assert!(!proof.stream.moved.get());
        assert!(proof.cancel.followup);
    }
}

#[test]
fn routed_response() {
    use common::h3::sessions::Error;
    use dope::core::io::datagram;
    use dope_quic::runtime::{endpoint::server::Plan, routing};

    let mut group = None;
    let result = Scenario::new(
        "routed-response",
        vec![Spec::new(b"/async/quick", b"")],
        vec![Some(b"quick")],
    )
    .try_run_with(
        |(address, port), tls, options, endpoint| {
            drop(port);
            let binding = group
                .insert(routing::Group::bind(address, routing::Count::MIN).map_err(Error::Group)?)
                .split()
                .next()
                .expect("one routed binding");
            let plan = Plan::routed(binding, tls, options, endpoint).map_err(Error::Endpoint)?;
            Ok((plan, ()))
        },
        Default::default(),
        None,
        Disabled,
        deadline::Disabled,
        |_| {},
        |probe| Ok(mode::Observed::new(probe)),
        |outcome| match outcome {
            Err(Error::Group(error @ datagram::Error::Unsupported { .. })) => Err(error),
            outcome => {
                outcome.expect("routed native result");
                Ok(())
            }
        },
    );
    eprintln!("routed native outcome: {result:?}");
}

#[test]
fn quiet_failures() {
    use std::{num::NonZero, time::Duration};

    use common::h3::{proof::Failure, sessions::Error};
    use sark_core::life::session::Config;
    use sark_h3::manifold::server::failure::Quiet;

    let short = Duration::from_millis(1);
    let mut deferred = [0x21, 0].repeat(33);
    deferred.push(frame::TYPE_HEADERS.get() as u8);
    for (streams, age, drain, send, wire, expected) in [
        (0, short, short, None, None, "QuicStream(PeerLimit)"),
        (
            1,
            Duration::from_secs(60),
            short,
            None,
            None,
            "QuicStream(PeerLimit)",
        ),
        (3, Duration::MAX, short, None, None, "Age { source: Range {"),
        (
            3,
            short,
            Duration::MAX,
            None,
            None,
            "Deadline { source: Range {",
        ),
        (
            3,
            Duration::from_secs(60),
            short,
            NonZero::new(256),
            None,
            "Resident(Stream(ValueOutOfRange))",
        ),
        (
            3,
            Duration::from_secs(60),
            short,
            None,
            Some(deferred.as_slice()),
            "H3(Incomplete { stream_id: 0, buffered: 1, cause: VarInt(Underflow { actual: 0, required: 1 }) })",
        ),
    ] {
        let errors = Cell::new(Vec::new());
        let mut request = Spec::new(
            if send.is_some() {
                b"/async/stream/two_park"
            } else {
                b"/async/stream/park"
            },
            if wire.is_some() { b"" } else { b"x" },
        );
        request.head.wire = wire;
        request.dispatch = Dispatch::Established;
        Scenario::new(expected, vec![request], vec![None]).try_run_with(
            Scenario::plain,
            Default::default(),
            send,
            Config::try_new(age, drain).expect("finite lifetime"),
            deadline::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| {
                {
                    let mut proof = probe.0.write()?;
                    if streams == 1 {
                        proof.network.protocol.qpack.decoder.table_bytes = 1024;
                    }
                    let params = &mut proof.network.connect[0].params;
                    *params = params
                        .to_builder()
                        .uni_count(streams)
                        .try_build()
                        .map_err(Failure::Params)?;
                }
                Ok(Quiet::new(probe))
            },
            |outcome| {
                let error = outcome.err().expect("connection failure must terminate");
                assert!(
                    matches!(&error, Error::Fixture(errors)
                        if matches!(errors.as_slice(), [Failure::Scenario(cause)]
                            if cause.starts_with("E2E H3 connection: "))),
                    "{expected}: {error:?}",
                );
            },
        );
        let errors = errors.take();
        if streams <= 1 || send.is_some() || wire.is_some() {
            assert_eq!(errors, [expected]);
        } else {
            assert!(
                matches!(errors.as_slice(), [error]
                if error.starts_with(expected)
                    && error.ends_with(&format!("duration: Positive({:?}) }} }}", Duration::MAX))),
                "{expected}: {errors:?}"
            );
        }
    }
}

#[test]
fn returned_stream_cancels() {
    for action in [
        CancelAction::RequestCancelled,
        CancelAction::StopSending,
        CancelAction::KeyClose,
    ] {
        let mut requests = vec![Spec::new(b"/async/stream/park", RAW_INPUT)];
        let mut bodies = vec![None];
        if action != CancelAction::KeyClose {
            let mut quick = Spec::new(b"/async/quick", b"");
            quick.dispatch = Dispatch::AfterCancellation;
            requests.push(quick);
            bodies.push(Some(b"quick".as_slice()));
        }
        let proof = run(Scenario {
            cancellation: Some(Cancellation {
                action,
                readiness: Readiness::StreamPending,
            }),
            ..Scenario::new("post-await-stream-cancellation", requests, bodies)
        });
        assert!(proof.cancel.issued && proof.cancel.retired);
        assert_eq!(proof.cancel.followup, action != CancelAction::KeyClose);
        assert!(proof.stream.polls.get() >= 3);
        assert_eq!(proof.stream.drops.get(), 1);
        assert!(!proof.stream.moved.get());
    }
}

#[test]
fn stream_pressure() {
    use common::h3::proof::Failure;
    use std::num::NonZero;

    use sark_core::life::{Event, mode::Observed};
    use sark_h3::conn;
    use sark_h3::conn::options::plan;
    use sark_http::field::metadata::block::Connect;

    for (mut request, slots, wire, resident) in [
        (
            Spec::new(b"/async/stream/wire", &[b'w'; 64]),
            2,
            64,
            usize::MAX,
        ),
        (
            Spec::new(b"/async/stream/resident", &[b'r'; 8192]),
            8,
            16,
            8192,
        ),
        (Spec::classic(DUPLEX_INITIAL), 2, 64, usize::MAX),
    ] {
        let streams = request.head.method != b"CONNECT";
        request.dispatch = Dispatch::Established;
        request.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        let protocol = options::Config {
            protocol: options::Protocol {
                extended_connect: Connect::Enabled,
                ..Default::default()
            },
            egress: Egress {
                write_capacity: slots,
                wire_bytes: wire,
                resident_bytes: resident,
            },
            ..Default::default()
        };
        let mut settings = Vec::new();
        plan::Config::new(protocol.clone())
            .expect("H3 configuration")
            .settings()
            .encode(&mut settings)
            .expect("SETTINGS payload");
        let mut control = Vec::new();
        frame::STREAM_TYPE_CONTROL
            .encode(&mut control)
            .expect("control prefix");
        frame::Payload::encode(frame::TYPE_SETTINGS, &settings, &mut control)
            .expect("control frame");
        let send = NonZero::new(control.len()).expect("control stream bytes");
        let errors = Cell::new(Vec::new());
        let proof = Scenario::new("stream-intrinsic-pressure", vec![request], vec![None])
            .try_run_with(
                Scenario::plain,
                protocol,
                Some(send),
                Disabled,
                deadline::Disabled,
                |cause| errors.push(format!("{cause:?}")),
                |probe| {
                    let mut proof = probe.0.write()?;
                    let params = &mut proof.network.connect[0].params;
                    *params = params
                        .to_builder()
                        .stream_uni(0)
                        .try_build()
                        .map_err(Failure::Params)?;
                    assert_eq!(params.flow().stream_uni().get(), 0);
                    drop(proof);
                    Ok(Observed::new(probe))
                },
                |outcome| outcome.expect("intrinsic pressure must terminate"),
            );
        assert!(!proof.replies.status_ok[0], "head remained queued");
        assert_eq!(
            proof
                .trace
                .events
                .iter()
                .filter(|event| matches!(event, Event::ResponseCommitted { .. }))
                .count(),
            1
        );
        assert_eq!(proof.stream.polls.get(), if streams { 2 } else { 0 });
        assert_eq!(proof.stream.drops.get(), usize::from(streams));
        assert!(!proof.stream.moved.get());
        let expected = if slots == 2 {
            conn::Error::BudgetRegularWire {
                retained: 0,
                additional: if streams { 67 } else { 71 },
                limit: 60,
            }
        } else {
            assert_eq!(proof.stream.resident.get(), 8192);
            conn::Error::BudgetRegularResident {
                retained: 0,
                additional: proof.stream.resident.get(),
                limit: 7680,
            }
        };
        assert_eq!(errors.take(), [format!("{expected:?}")]);
    }
}

#[test]
fn drain_rejects_new_stream() {
    use o3::base::time::Positive;
    use sark_core::life::{Event, Outcome, session};

    let mut pending = Spec::new(b"/body", RAW_INPUT);
    pending.data.split = Some(7);
    pending.data.defer_tail = true;
    let mut newcomer = Spec::new(b"/async/quick", b"");
    newcomer.dispatch = Dispatch::AfterGoAway;
    newcomer.expect.error = Some(frame::ErrorCode::RequestRejected);
    newcomer.expect.input_finished = false;
    let proof = run_with(
        Scenario {
            linked: 1,
            ..Scenario::new(
                "new-stream-during-graceful-drain",
                vec![pending, newcomer],
                vec![Some(RAW_INPUT), None],
            )
        },
        session::Config::new(Positive::from_secs::<1>(), Positive::from_secs::<5>()),
    );
    let (conn, stream) = proof.replies.streams[1].expect("new request stream");
    assert_eq!(proof.network.goaway, Some(stream.get()));
    assert_eq!(proof.replies.completion_order, [1, 0]);
    assert!(proof.trace.events.iter().any(|event| matches!(event,
        Event::Terminal { exchange, outcome: Outcome::Rejected }
        if exchange.connection() == conn && exchange.stream() == stream
    )));
    assert!(proof.trace.events.iter().all(|event| !matches!(event,
        Event::HeadAdmitted(exchange) | Event::TaskAdmitted(exchange)
        if exchange.connection() == conn && exchange.stream() == stream
    )));
}

#[test]
fn scheduler_fairness() {
    let mut requests = Vec::with_capacity(FAIR_REQUESTS + 1);
    let mut expected = Vec::with_capacity(FAIR_REQUESTS + 1);
    for slot in 0..FAIR_REQUESTS {
        requests.push(Spec::new(
            if slot % 2 == 0 {
                b"/fair/a"
            } else {
                b"/fair/b"
            },
            b"",
        ));
        expected.push(Some(if slot % 2 == 0 { &b"a"[..] } else { &b"b"[..] }));
    }
    let quick = requests.len();
    requests.push(Spec::new(b"/async/quick", b""));
    expected.push(Some(b"quick"));
    run(Scenario {
        task_capacity: FAIR_REQUESTS + 1,
        must_finish_before_last: Some(quick),
        ..Scenario::new("scheduler-fairness", requests, expected)
    });
}

#[test]
fn handler_deadline() {
    use o3::base::time::Positive;
    use sark_core::{
        deadline::{Phase, config::Config},
        life::Event,
    };

    for (mut pending, phase) in [
        (Spec::new(b"/async/cancel", b""), Phase::Handler),
        (
            Spec::new(b"/async/stream/park", b"retained-stream"),
            Phase::Total,
        ),
        (Spec::reserved(), Phase::Head),
    ] {
        pending.expect.error = Some(frame::ErrorCode::RequestCancelled);
        let mut quick = Spec::new(b"/async/quick", b"");
        quick.dispatch = Dispatch::AfterFailure;
        let proof = Scenario::new(
            "handler-deadline-then-quick",
            vec![pending, quick],
            vec![None, Some(b"quick")],
        )
        .try_run_with(
            Scenario::plain,
            Default::default(),
            None,
            Disabled,
            Config::new(phase, Positive::from_secs::<1>()),
            |cause| eprintln!("lifecycle diagnostic: {cause:?}"),
            |probe| Ok(mode::Observed::new(probe)),
            |outcome| outcome.expect("handler deadline and same-connection follow-up"),
        );
        if phase == Phase::Handler {
            assert_eq!(proof.cancel.dropped.get(), 1);
        } else if phase == Phase::Total {
            assert!(proof.stream.polls.get() >= 3);
            assert_eq!(proof.stream.drops.get(), 1);
            assert!(!proof.stream.moved.get());
        }
        assert!(proof.cancel.followup);
        assert_eq!(
            proof
                .trace
                .events
                .iter()
                .filter(|event| matches!(
                    event,
                    Event::ExchangeDeadlineExpired {
                        phase: expired,
                        ..
                    } if *expired == phase
                ))
                .count(),
            1
        );
    }
}

#[test]
fn rejected_ingress() {
    let limit = Config::default().protocol.ingress.field_section_bytes;
    let field = Entry::new(
        literal!(Lower::try_bytes(b"accept")),
        literal!(Value::try_bytes(b"*/*")),
    );
    let mut block = Vec::new();
    Encoder::new()
        .encode(0, vec![field; limit / 41 + 1], &mut block)
        .expect("static oversized field section");
    let mut wire = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("HEADERS frame");
    let expected = format!(
        "H3(Qpack(FieldCapacity {{ available: {}, required: 32 }}))",
        limit % 41
    );

    let mut deferred = [0x21, 0].repeat(33);
    deferred.push(frame::TYPE_HEADERS.get() as u8);
    for (wire, boundary, expected) in [
        (wire.as_slice(), Boundary::More, expected.as_str()),
        (wire.as_slice(), Boundary::End, expected.as_str()),
        (
            deferred.as_slice(),
            Boundary::End,
            "H3(Incomplete { stream_id: 0, buffered: 1, cause: VarInt(Underflow { actual: 0, required: 1 }) })",
        ),
    ] {
        let cause = Cell::new(None);
        let mut request = Spec::new(b"/", b"");
        request.head.wire = Some(wire);
        request.data.boundary = boundary;
        request.expect.input_finished = false;
        request.expect.connection_closed = true;
        Scenario::new("invalid-ingress-closes", vec![request], vec![None]).try_run_with(
            Scenario::plain,
            Default::default(),
            None,
            Disabled,
            deadline::Disabled,
            |error| assert!(cause.replace(Some(format!("{error:?}"))).is_none()),
            |probe| Ok(mode::Observed::new(probe)),
            |outcome| outcome.expect("invalid ingress closes without waiting for input"),
        );
        assert_eq!(cause.take().as_deref(), Some(expected));
    }
}

#[test]
fn rejected_head_credit() {
    let length = (Config::default().max_request_body_bytes + 1).to_string();
    let fields = [
        Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
        Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))),
        Entry::pseudo(
            Pseudo::Authority,
            literal!(Value::try_bytes(b"example.com")),
        ),
        Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/body"))),
        Entry::new(
            literal!(Lower::try_bytes(b"content-length")),
            Value::try_bytes(length.as_bytes()).expect("decimal length"),
        ),
    ];
    let mut block = Vec::new();
    Encoder::new()
        .encode(0, fields, &mut block)
        .expect("request head");
    for unknown in [0, 100] {
        let mut wire = Vec::new();
        frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).expect("HEADERS frame");
        wire.extend_from_slice(&[0x21, 0].repeat(unknown));
        let mut rejected = Spec::new(b"/body", b"x");
        rejected.head.wire = Some(&wire);
        rejected.data.boundary = Boundary::More;
        rejected.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        rejected.expect.input_finished = false;
        let mut followup = Spec::new(b"/body", b"x");
        followup.dispatch = Dispatch::AfterFailure;
        let mut protocol = options::Config::default();
        protocol.qpack.decoder.blocked_streams = 1;
        let errors = Cell::new(Vec::new());
        let proof = Scenario {
            linked: 1,
            ..Scenario::new(
                "reject-with-pending-parser-credit",
                vec![rejected, followup],
                vec![None, Some(b"x")],
            )
        }
        .try_run_with(
            Scenario::plain,
            protocol,
            None,
            Disabled,
            deadline::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| Ok(mode::Observed::new(probe)),
            |outcome| outcome.expect("parser credit after rejected head"),
        );
        let errors = errors.take();
        assert!(errors.is_empty(), "{unknown} frames: {errors:?}");
        assert!(proof.cancel.followup);
    }
}

#[test]
fn late_data_reclaim() {
    use std::{
        fmt,
        net::SocketAddr,
        rc::Rc,
        time::{Duration, Instant},
    };

    use common::h3::{
        Client,
        apps::SrvApp,
        apps::StoragePlan,
        native::Native,
        probe::Probe,
        proof::{DIALER, Failure, LISTENER, Proof, Shared},
        sessions::config_with_streams,
    };
    use dope::core::{
        Errno,
        driver::{
            route::{KeyTag, Tag},
            settings::{
                self,
                claim::{Claim, Needs},
                demands,
            },
        },
        io::{Reclaimed, datagram::payload::Len, event::batch::Flow},
    };
    use dope_quic::{
        config,
        conn::life::tls::clients::Authority,
        proto::cid,
        runtime::endpoint::{self, client, config::Config},
    };
    use dope_test::{
        harness::{GUARD, peer::udp::Socket},
        reclaim,
    };
    use o3::base::cell::region;
    use sark_core::life::{Event, audit::Capability, mode::Observed};
    use sark_h3::manifold::server::{self, startup};
    use sark_http::payload::compress::dynamic::hash;

    for (path, status, body, error, stop) in [
        (
            &b"/body"[..],
            &b"200"[..],
            None,
            Some(frame::ErrorCode::ExcessiveLoad),
            false,
        ),
        (b"/guarded", b"401", Some(&b"denied"[..]), None, false),
        (b"/missing", b"404", Some(&b""[..]), None, false),
        (b"/guarded", b"401", Some(&b"denied"[..]), None, true),
        (b"/missing", b"404", Some(&b""[..]), None, true),
    ] {
        let bind = SocketAddr::from(([127, 0, 0, 1], 0));
        let identity = config::raw::Identity::from_seed(&[0x71; 32]).expect("identity");
        let mut tls_cli = config::raw::Identity::client(identity.public_key()).expect("client TLS");
        let mut tls = identity.server().expect("server TLS");
        tls.alpn_protocols = vec![b"h3".to_vec()];
        tls_cli.alpn_protocols = vec![b"h3".to_vec()];
        let auth = Authority::try_new(tls_cli, bind.ip().into()).expect("authority");
        let endpoint = Config {
            max_conns: 1,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 16_384,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 2048,
            cid_rotation: cid::Rotation::disabled(),
            opening_lifetime: None,
        };
        let options = config_with_streams(2, None).expect("stream limits");
        let params = options.params().clone();
        let client = client::Plan::<DIALER>::new(bind, endpoint).expect("client plan");
        let mut config = server::Config {
            max_request_body_bytes: usize::from(error.is_none()),
            ..server::Config::default()
        };
        config.protocol.streams.capacity = 1;
        let server = startup::Plan::<LISTENER>::try_new(bind, tls, options, endpoint, config)
            .expect("server plan");
        let forward = Socket::bind(bind).expect("forward socket");
        forward.nonblock(true);
        let reverse = Socket::bind(bind).expect("reverse socket");
        reverse.nonblock(true);
        let relay = forward.local_addr().expect("forward address");
        let config = Needs::from_tree(&(client.as_ref(), &server))
            .expect("claims")
            .include(
                Claim::new(settings::Routes::EMPTY).schedule(demands::Schedule::fixed::<1, 1>()),
            )
            .expect("task claims")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(128_u32).expect("receive buffers"),
                Len::try_from(2048).expect("packet size"),
            )))
            .expect("driver config");
        let mut rejected = Spec::new(path, b"x");
        rejected.data.split = Some(0);
        rejected.data.defer_tail = true;
        rejected.data.boundary = if stop { Boundary::More } else { Boundary::End };
        rejected.expect.status = status;
        rejected.expect.error = error;
        rejected.expect.input_finished = false;
        let mut quick = Spec::new(b"/async/quick", b"");
        quick.dispatch = Dispatch::AfterFailure;
        let proof = Rc::new(Shared::new(Proof::new(
            vec![rejected, quick],
            Instant::now() + Duration::from_secs(5),
            None,
        )));
        let storage = StoragePlan {
            cancel_dropped: Rc::clone(&proof.read().expect("proof").cancel.dropped),
            errors: Rc::clone(&proof.failures),
            stream: Rc::clone(&proof.read().expect("proof").stream),
        };
        let routes = [
            <KeyTag<LISTENER> as Tag>::ROUTE,
            <KeyTag<DIALER> as Tag>::ROUTE,
        ];
        let mut reclaim = reclaim::Reports::new(config, routes);
        ().run(
            config,
            storage,
            (),
            &mut reclaim,
            |(), storage, core| {
                region::Token::scope(|token| {
                    let runtime = {
                        let driver = core.driver();
                        let seed = hash::Seed::new(driver.driver_ref().random_seed());
                        let observer =
                            Observed::new(Probe(Rc::clone(&proof), |cause: &dyn fmt::Debug| {
                                proof.fail(Failure::Scenario(format!("H3: {cause:?}")))
                            }));
                        let startup::Plan { endpoint, config } = server;
                        let binding = endpoint.binding(driver.driver_ref());
                        let socket = endpoint
                            .prepare::<server::Handler<'_, _, _>>(driver)
                            .expect("server socket");
                        let router = SrvApp::try_h3::<LISTENER>(
                            token,
                            storage.pinned().get_ref(),
                            sark_fiber::Config::new(1),
                            binding,
                        )
                        .expect("server application");
                        let handler = server::Handler::new(
                            router,
                            config,
                            observer,
                            Disabled,
                            deadline::Disabled,
                            seed.clone(),
                        );
                        let server = endpoint::Endpoint::new(
                            socket,
                            handler,
                            endpoint::Run::new(server::Tasks::new()),
                        );
                        let client = client
                            .bind(Client::new(seed, Rc::clone(&proof)), driver)
                            .expect("client bind");
                        Native {
                            client_address: client.local_addr(),
                            server_address: server.local_addr(),
                            client,
                            server,
                            forward,
                            reverse,
                            relay_address: relay,
                            connect: Some((auth, params)),
                            proof: Rc::clone(&proof),
                            phase: 0,
                            stop_before_fin: stop,
                            delivered: false,
                        }
                    };
                    Session::run_for(core, runtime, GUARD, |app| {
                        let result = proof.failures.try_wait(app);
                        assert!(
                            app.inspect().get_ref().delivered,
                            "late DATA queued before STOP and input termination consumed",
                        );
                        result
                    })
                    .expect("session retirement")
                    .expect("native application");
                });
            },
            |native| native.expect("native lifecycle"),
        );
        let events = reclaim.events().expect("native reclaim");
        assert_eq!(
            events
                .iter()
                .filter(|event| !matches!(event,
                    Reclaimed::RecvRoute { target, result: Ok(_), flow: Flow::More }
                        if routes.contains(&target.route())
                ))
                .count(),
            routes.len(),
            "unexpected native retirement: {events:?}",
        );
        for route in routes {
            assert_eq!(
                events.iter().filter(|event| matches!(event,
                    Reclaimed::RecvRoute { target, result: Err(Errno::CANCELED), flow: Flow::Last }
                        if target.route() == route
                )).count(),
                1,
                "one terminal native receive per endpoint",
            );
        }
        let proof = Rc::into_inner(proof)
            .expect("released fixture")
            .into_inner();
        assert!(proof.network.failures.values.take().is_empty());
        assert!(proof.replies.status_ok[1]);
        if error.is_some() || stop {
            assert!(proof.replies.error_ok[0]);
        }
        if let Some(body) = body {
            assert!(proof.replies.status_ok[0]);
            assert_eq!(proof.replies.bodies[0], body);
        }
        assert_eq!(proof.replies.bodies[1], b"quick");
        assert!(proof.replies.finished.iter().all(|finished| *finished));
        for (_, stream) in proof.replies.streams.into_iter().flatten() {
            assert_eq!(
                proof
                    .trace
                    .events
                    .iter()
                    .filter(|event| matches!(
                        event, Event::ExchangeRetired(exchange) if exchange.stream() == stream,
                    ))
                    .count(),
                1
            );
        }
        let required = Capability::REQUEST_BOOK_ENTRIES
            .union(Capability::PRE_ADMISSION_BYTES)
            .union(Capability::H3_RESPONSE_OWNER_BYTES);
        assert!(!proof.trace.audits.is_empty());
        assert!(
            proof
                .trace
                .audits
                .iter()
                .all(|(_, snapshot)| snapshot.is_zero(required))
        );
    }
}

/// Checks exact responses and lifecycle accounting for split and consecutive DATA frames.
/// Requests start together; this does not establish a full receive-credit ring at DATA resume.
#[test]
fn concurrent_bodies() {
    use std::num::NonZero;

    for (name, copies, size, byte, table, chunk) in [
        (
            "split-body-concurrent-requests",
            0,
            40 * 1024,
            b'x',
            0,
            None,
        ),
        (
            "consecutive-data-frames",
            0,
            0,
            0,
            0,
            Some(NonZero::<usize>::MIN),
        ),
        (
            "split-body-advertised-qpack-capacity",
            6,
            48 * 1024,
            b'y',
            4096,
            None,
        ),
    ] {
        let bulk = vec![byte; size];
        let mut request = Spec::new(b"/body", b"abc");
        request.data.split = chunk.is_none().then_some(1);
        request.data.chunk_size = chunk;
        let count = copies + 2 + usize::from(size != 0);
        let mut requests = Vec::with_capacity(count);
        requests.push(request);
        let mut bodies = Vec::with_capacity(count);
        bodies.push(Some(&b"abc"[..]));
        for _ in 0..copies {
            requests.push(Spec::new(b"/body", b"dq"));
            bodies.push(Some(&b"dq"[..]));
        }
        if !bulk.is_empty() {
            requests.push(Spec::new(b"/body", &bulk));
            bodies.push(Some(bulk.as_slice()));
        }
        let tail = if chunk.is_some() {
            &b"follow-up"[..]
        } else {
            &b"tail"[..]
        };
        requests.push(Spec::new(b"/body", tail));
        bodies.push(Some(tail));
        let mut protocol = options::Config::default();
        protocol.qpack.decoder.table_bytes = table;
        Scenario {
            task_capacity: count,
            linked: count,
            ..Scenario::new(name, requests, bodies)
        }
        .try_run_with(
            Scenario::plain,
            protocol,
            None,
            Disabled,
            deadline::Disabled,
            |_| {},
            |probe| Ok(mode::Observed::new(probe)),
            |outcome| outcome.expect(name),
        );
    }
}

#[test]
fn head_response_paths() {
    let mut instant = Spec::new(b"/body", b"");
    instant.head.method = b"HEAD";
    let mut sync = Spec::new(b"/body", b"sync-body");
    sync.head.method = b"HEAD";
    sync.data.split = Some(4);
    let mut task = Spec::new(b"/async/raw", b"task-body");
    task.head.method = b"HEAD";
    let mut stream = Spec::new(b"/async/stream/fail", b"unpolled-stream-body");
    stream.head.method = b"HEAD";
    let mut guard = Spec::new(b"/guarded", b"unread");
    guard.head.method = b"HEAD";
    guard.data.boundary = Boundary::More;
    guard.expect.status = b"401";
    guard.expect.input_finished = false;
    let proof = run(Scenario {
        task_capacity: 2,
        ..Scenario::new(
            "head-response-paths",
            vec![instant, sync, task, stream, guard],
            vec![Some(b""), Some(b""), Some(b""), Some(b""), Some(b"")],
        )
    });
    assert_eq!(proof.stream.polls.get(), 0);
    assert_eq!(proof.stream.drops.get(), 1);
}

#[test]
fn pending_head() {
    use std::{cell::Cell, num::NonZero};

    use common::h3::{
        probe::Probe,
        proof::{CancelAction, Cancellation, Dispatch, Readiness},
    };
    use dope_test::harness::observe::VecCellExt as _;
    use o3::base::time::Positive;
    use sark_core::{
        deadline::{Phase, config::Config},
        life::Event,
    };
    use sark_h3::{conn::options, frame, qpack::stream};

    let max = usize::MAX;
    for (action, fixed, slots, wire, resident) in [
        (Some(CancelAction::StopSending), false, 2, max, max),
        (Some(CancelAction::RequestCancelled), false, 2, max, max),
        (Some(CancelAction::QpackAcknowledgment), false, 2, max, max),
        (Some(CancelAction::QpackIncrement), false, 8, 900, max),
        (None, false, 2, max, max),
        (Some(CancelAction::StopSending), false, 8, 900, max),
        (Some(CancelAction::StopSending), false, 8, max, 9000),
        (Some(CancelAction::StopSending), true, 8, 900, 10000),
    ] {
        let invalid = matches!(
            action,
            Some(CancelAction::QpackAcknowledgment | CancelAction::QpackIncrement)
        );
        let expired = action.is_none();
        let head = action != Some(CancelAction::StopSending);
        let followup = head && !invalid && !expired;
        let mut blocker = Spec::new(b"/async/stream/two_park", b"");
        blocker.read_response = false;
        let pending = Spec::new(
            if fixed {
                b"/async/qpack/fixed"
            } else {
                b"/async/qpack"
            },
            b"q",
        );
        let (mut requests, mut expected) = if head {
            (vec![pending, blocker], vec![None, None])
        } else {
            (vec![blocker, pending], vec![None, Some(b"q".as_slice())])
        };
        if expired {
            for request in &mut requests {
                request.expect.error = Some(frame::ErrorCode::RequestCancelled);
            }
        } else if invalid {
            for request in &mut requests {
                request.expect.connection_closed = true;
            }
        } else if head {
            requests[1].expect.error = Some(frame::ErrorCode::RequestCancelled);
            let mut next = Spec::new(b"/async/qpack", b"q");
            next.dispatch = Dispatch::AfterCancellation;
            requests.push(next);
            expected.push(Some(b"q"));
        }
        let errors = Cell::new(Vec::new());
        let mut deadline = Config::new(Phase::Total, Positive::from_secs::<1>());
        if expired {
            deadline = deadline.with(Phase::ResponseAdmission, Positive::from_millis::<250>());
        }
        let proof = Scenario {
            task_capacity: 2,
            cancellation: action.map(|action| Cancellation {
                action,
                readiness: Readiness::TaskPollReady(usize::from(!head)),
            }),
            linked: usize::from(fixed),
            ..Scenario::new("pending-response-head", requests, expected)
        }
        .try_run_with(
            Scenario::plain,
            options::Config {
                egress: options::Egress {
                    write_capacity: slots,
                    wire_bytes: wire,
                    resident_bytes: resident,
                },
                ..Default::default()
            },
            NonZero::new(700),
            Disabled,
            deadline,
            |cause| errors.push(format!("{cause:?}")),
            Probe::qpack,
            |outcome| outcome.expect("pending response head"),
        );
        let (_, stream) = proof.replies.streams[0].expect("first stream");
        assert_eq!(
            proof.stream.heads.get(),
            1 + usize::from(followup),
            "each response emits its header source once across admission pressure"
        );
        if invalid || expired {
            let polls = proof
                .trace
                .events
                .iter()
                .filter_map(|event| match event {
                    Event::TaskPollReady(exchange) if exchange.stream() == stream => Some(true),
                    Event::TaskPollPending(exchange) if exchange.stream() == stream => Some(false),
                    _ => None,
                })
                .skip_while(|ready| !ready);
            assert_eq!(
                polls.collect::<Vec<_>>(),
                [true],
                "pending head never polls its body: {action:?}, slots={slots}, wire={wire}, resident={resident}"
            );
        }
        assert_eq!(
            proof.stream.drops.get(),
            if followup { 3 } else { 2 - usize::from(fixed) }
        );
        assert!(!proof.stream.moved.get());
        let commit = proof
            .trace
            .events
            .iter()
            .filter(|event| matches!(event, Event::ResponseCommitted { .. }))
            .count();
        assert_eq!(commit, if invalid || expired { 1 } else { 2 });
        assert_eq!(proof.cancel.followup, followup);
        if !invalid && !expired {
            assert!(proof.cancel.issued && proof.cancel.retired);
            assert!(!proof.trace.events.iter().any(|event| matches!(event,
                Event::ExchangeDeadlineExpired { exchange, .. }
                    if !head || exchange.stream() == stream
            )));
        }
        if expired {
            assert!(proof.trace.events.iter().any(|event| matches!(
                event,
                Event::TaskPollReady(exchange) if exchange.stream() == stream
            )));
            assert!(proof.trace.events.iter().any(|event| matches!(
                event,
                Event::ExchangeDeadlineExpired { exchange, phase: Phase::ResponseAdmission, .. }
                    if exchange.stream() == stream
            )));
        }
        let expected = if invalid {
            let error = if action == Some(CancelAction::QpackIncrement) {
                stream::Error::IncrementBeyondTable {
                    known: 0,
                    increment: 1,
                    inserted: 0,
                }
            } else {
                stream::Error::UnknownSection {
                    stream_id: stream.get(),
                }
            };
            vec![format!(
                "{:?}",
                manifold::Error::H3(conn::Error::QpackDecoderStream(error))
            )]
        } else {
            Vec::new()
        };
        assert_eq!(errors.take(), expected);
    }
}
