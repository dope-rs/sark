pub mod common {
    pub mod chunks;
    pub mod decimal;
    pub mod full;
    pub mod h3;
}

use std::{cell::Cell, convert::Infallible};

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
    life::{self, exchange, session::Disabled},
    manifold::stream::Boundary,
};
use sark_h3::{
    conn::options::{self, Egress},
    frame,
    manifold::server::{Config, deadline, rotation::Policy},
    qpack::encoder::Encoder,
};

use sark_http::field::{Entry, Lower, Pseudo, Value, literal};

fn run(scenario: Scenario<'_>) -> Proof<'_> {
    run_with(scenario, Disabled)
}

fn run_with<'a>(scenario: Scenario<'a>, lifetime: impl for<'d> Policy<'d>) -> Proof<'a> {
    let name = scenario.name;
    scenario.try_run_with(
        common::h3::sessions::plain,
        options::Config::default(),
        None,
        lifetime,
        deadline::Disabled,
        |cause| eprintln!("lifecycle diagnostic: {cause:?}"),
        sark_core::life::mode::Observed::new,
        |outcome| outcome.expect(name),
    )
}

#[test]
fn dispatches_compressed_fields() {
    use sark_http::field::{self, Entry, Lower, Pseudo, Value};

    let method = const { Entry::pseudo(Pseudo::Method, field::literal!(Value::try_bytes(b"GET"))) };
    let scheme = const { Entry::pseudo(Pseudo::Scheme, field::literal!(Value::try_bytes(b"https"))) };
    let path = const { Entry::pseudo(Pseudo::Path, field::literal!(Value::try_bytes(b"/metadata"))) };
    let host = const { Entry::new(field::literal!(Lower::try_bytes(b"host")), field::literal!(Value::try_bytes(b"x"))) };
    let ignored = const { Entry::new(field::literal!(Lower::try_bytes(b"x-ignored")), field::literal!(Value::try_bytes(b"discarded value"))) };
    let name = const { Entry::new(field::literal!(Lower::try_bytes(b"x-name")), field::literal!(Value::try_bytes(b"alice"))) };
    let length = const { Entry::new(field::literal!(Lower::try_bytes(b"content-length")), field::literal!(Value::try_bytes(b"0"))) };
    let fields = [method, scheme, path, host, ignored, name, length];
    let mut request = Spec::new(b"/metadata", b"");
    request.head.method = b"GET";
    request.head.fields = Some(&fields);
    request.expect.content_type = Some(b"text/plain");
    run(Scenario {
        name: "generated-head-through-native-dispatch",
        requests: vec![request],
        expected_bodies: vec![Some(b"hello-h3")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
}

#[test]
fn folds_scalar_until_fin() {
    use sark_http::field::{self, Entry, Lower, Value};

    let trailers = [const {
        Entry::new(field::literal!(Lower::try_bytes(b"x-end")), field::literal!(Value::try_bytes(b"yes")))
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
    let mut incomplete = Spec::new(b"/decimal", b"x");
    incomplete.data.declared_body_len = Some(2);
    incomplete.expect.error = Some(frame::ErrorCode::Message);
    incomplete.expect.input_finished = false;
    let proof = run(Scenario {
        name: "mixed-scalar-raw-and-task-completion",
        requests: vec![split, invalid, empty, overflow, trailer, incomplete,
            Spec::new(b"/body", RAW_INPUT), Spec::new(b"/async/quick", b"")],
        expected_bodies: vec![Some(b"1237"), Some(b"invalid"), Some(b"empty"), Some(b"overflow"), Some(b"7"), None, Some(RAW_INPUT), Some(b"quick")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 1,
    });
    for slot in 0..5 {
        let (_, stream) = proof.replies.streams[slot].expect("scalar stream");
        let finished = proof.trace.events.iter().position(|event| matches!(event,
            life::Event::InputFinished(id) if id.stream() == stream)).expect("actual input FIN");
        let committed = proof.trace.events.iter().position(|event| matches!(event,
            life::Event::ResponseCommitted { exchange, .. } if exchange.stream() == stream)).expect("scalar response");
        assert!(finished < committed);
        assert!(!proof.trace.events.iter().any(|event| matches!(event,
            life::Event::PreAdmissionReserved { exchange, .. } if exchange.stream() == stream)));
    }
    let mut pending = Spec::new(b"/decimal", b"x");
    pending.data.boundary = Boundary::More;
    pending.expect.input_finished = false;
    let mut followup = Spec::new(b"/async/quick", b"");
    followup.dispatch = Dispatch::AfterCancellation;
    let proof = run(Scenario {
        name: "scalar-cancellation-before-fin",
        requests: vec![pending, followup],
        expected_bodies: vec![None, Some(b"quick")],
        task_capacity: 1,
        cancellation: Some(Cancellation {
            action: CancelAction::RequestCancelled,
            readiness: Readiness::HeadAdmitted,
        }),
        must_finish_before_last: None,
        linked: 0,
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
        name: "sync-and-rejection",
        requests: vec![body, missing],
        expected_bodies: vec![Some(RAW_INPUT), Some(b"")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 1,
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
        let proof = Scenario {
            name: "response-preparation-rejected",
            requests: vec![request],
            expected_bodies: vec![None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
            Default::default(),
            None,
            Disabled,
            deadline::Disabled,
            |error| assert!(cause.replace(Some(format!("{error:?}"))).is_none()),
            |probe| {
                {
                    let mut proof = probe.0.write().expect("proof");
                    proof.network.protocol.ingress.field_section_bytes = 0;
                }
                life::mode::Observed::new(probe)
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
    run(Scenario {
        name: "guard-before-body-fin",
        requests: vec![guarded],
        expected_bodies: vec![Some(b"denied")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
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
        run(Scenario {
            name: "invalid-content-before-response",
            requests: vec![request],
            expected_bodies: vec![None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        });
    }
}

#[test]
fn extended_duplex() {
    const INPUT: &[u8] = b"h3-duplex-owner";
    let mut request = Spec::duplex(INPUT);
    request.data.split = Some(5);
    request.data.defer_tail = true;
    run(Scenario {
        name: "extended-connect-duplex",
        requests: vec![request],
        expected_bodies: vec![Some(INPUT)],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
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
        name: "concurrent-segmented-duplex",
        requests: vec![first, second],
        expected_bodies: vec![Some(FIRST), Some(SECOND)],
        task_capacity: 2,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
}

#[test]
fn duplex_retries_only_temporary_pressure() {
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
        let diagnostics = Cell::new(Vec::new());
        Scenario {
            name,
            requests: vec![request],
            expected_bodies: vec![(!rejected).then_some(DUPLEX_INITIAL)],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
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
            |cause| diagnostics.push(format!("{cause:?}")),
            sark_core::life::mode::Observed::new,
            |outcome| outcome.expect(name),
        );
        let expected = if rejected {
            vec![format!(
                "{:?}",
                sark_h3::conn::Error::BudgetWire {
                    retained: 5,
                    additional: 71,
                    limit: 70,
                }
            )]
        } else {
            Vec::new()
        };
        assert_eq!(diagnostics.take(), expected);
    }
}

#[test]
fn classic_duplex() {
    const INPUT: &[u8] = b"h3-classic-duplex-owner";
    run(Scenario {
        name: "classic-connect-duplex",
        requests: vec![Spec::classic(INPUT)],
        expected_bodies: vec![Some(INPUT)],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
}

#[test]
fn classic_rejects_length() {
    let mut request = Spec::classic(b"");
    request.data.declared_body_len = Some(1);
    request.data.boundary = Boundary::More;
    request.expect.status = b"400";
    request.expect.input_finished = false;
    run(Scenario {
        name: "classic-connect-declared-body",
        requests: vec![request],
        expected_bodies: vec![Some(b"")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
}

#[test]
fn static_response() {
    use sark_core::life::Event;

    let mut declared = Spec::new(b"/pipeline", b"");
    declared.head.method = b"GET";
    declared.expect.content_type = Some(b"text/plain");
    let proof = run(Scenario {
        name: "static-response-owner-projection",
        requests: vec![Spec::new(b"/async/quick", b""), declared],
        expected_bodies: vec![Some(b"quick"), Some(b"ok")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    });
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
fn async_owners() {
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
        name: "async-owner-lifetimes",
        requests: vec![
            segments,
            Spec::new(b"/async/raw", RAW_INPUT),
            Spec::new(b"/async/save", b"saved-across-requests"),
            Spec::new(b"/async/replay", b""),
            delayed,
            json,
            nested,
            large,
            Spec::new(b"/users/beta/teams/alpha", b""),
            Spec::new(b"/async/stream/ok", RAW_INPUT),
        ],
        expected_bodies: vec![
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
        task_capacity: 9,
        cancellation: None,
        must_finish_before_last: None,
        linked: 2,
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
        let cancelled = Spec::new(b"/async/cancel", b"");
        let (requests, expected_bodies) = if followup {
            let mut quick = Spec::new(b"/async/quick", b"");
            quick.dispatch = Dispatch::AfterCancellation;
            (
                vec![cancelled, quick],
                vec![None, Some(b"quick".as_slice())],
            )
        } else {
            (vec![cancelled], vec![None])
        };
        let proof = run(Scenario {
            name,
            requests,
            expected_bodies,
            task_capacity: 1,
            cancellation: Some(Cancellation {
                action,
                readiness: Readiness::TaskPollPending,
            }),
            must_finish_before_last: None,
            linked: 0,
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
        name: "reserved-stop-then-quick",
        requests: vec![Spec::reserved(), quick],
        expected_bodies: vec![None, Some(b"quick")],
        task_capacity: 1,
        cancellation: Some(Cancellation {
            action: CancelAction::StopSending,
            readiness: Readiness::ExchangeOpened,
        }),
        must_finish_before_last: None,
        linked: 0,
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
        name: "pending-body-reset-then-quick",
        requests: vec![pending, quick],
        expected_bodies: vec![None, Some(b"quick")],
        task_capacity: 1,
        cancellation: Some(Cancellation {
            action: CancelAction::RequestCancelled,
            readiness: Readiness::HeadAdmitted,
        }),
        must_finish_before_last: None,
        linked: 0,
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
            name,
            requests: vec![failed, followup],
            expected_bodies: vec![None, Some(failed.data.bytes)],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 1,
        });
        assert!(
            proof.cancel.followup,
            "{name}: same-connection follow-up was not causally dispatched"
        );
    }
}

#[test]
fn json_failure_precedes_next_data() {
    use sark_core::life::Event;

    let mut invalid = Spec::new(b"/async/json", b"!x");
    invalid.head.content_type = Some(b"application/json");
    invalid.data.split = Some(1);
    invalid.data.boundary = Boundary::More;
    invalid.expect.error = Some(frame::ErrorCode::Message);
    invalid.expect.input_finished = false;
    let mut followup = Spec::new(b"/body", b"ok");
    followup.dispatch = Dispatch::AfterFailure;
    let diagnostics = Cell::new(Vec::new());
    let proof = Scenario {
        name: "json-cleanup-before-next-data",
        requests: vec![invalid, followup],
        expected_bodies: vec![None, Some(b"ok")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 1,
    }
    .try_run_with(
        common::h3::sessions::plain,
        options::Config::default(),
        None,
        Disabled,
        deadline::Disabled,
        |cause| diagnostics.push(format!("{cause:?}")),
        sark_core::life::mode::Observed::new,
        |outcome| outcome.expect("JSON cleanup before next DATA"),
    );
    let errors = diagnostics.take();
    assert!(
        matches!(errors.as_slice(), [cause]
            if cause.starts_with("Build(") && cause.ends_with("(Parse(Invalid)))")),
        "{errors:?}"
    );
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
fn stream_observes_without_retention() {
    use common::h3::observer::StreamObserver;
    use o3::buffer::hold;

    let charge = Cell::new(None);
    let proof = Scenario {
        name: "custom-stream-observer",
        requests: vec![Spec::new(b"/async/stream/resident", b"retained-input")],
        expected_bodies: vec![Some(b"retained-")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    }
    .try_run_with(
        common::h3::sessions::plain,
        Default::default(),
        None,
        Disabled,
        deadline::Disabled,
        |cause| panic!("{cause:?}"),
        |probe| StreamObserver {
            probe,
            charge: &charge,
        },
        |outcome| outcome.expect("custom stream observation"),
    );
    let resident = proof.stream.resident.get();
    assert!(resident > 0);
    assert_eq!(charge.get(), Some(hold::Charge::from_owner(9, resident)));
}

#[test]
fn stream_failure_isolated() {
    use sark_h3::manifold::server::failure::Quiet;

    let mut failed = Spec::new(b"/async/stream/fail", b"before-error");
    failed.expect.error = Some(frame::ErrorCode::Internal);
    let mut followup = Spec::new(b"/async/quick", b"");
    followup.dispatch = Dispatch::AfterFailure;
    let diagnostics = Cell::new(Vec::new());
    let proof = Scenario {
        name: "quiet-stream-error",
        requests: vec![failed, followup],
        expected_bodies: vec![None, Some(b"quick")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    }
    .try_run_with(
        common::h3::sessions::plain,
        Default::default(),
        None,
        Disabled,
        deadline::Disabled,
        |cause| diagnostics.push(format!("{cause:?}")),
        Quiet::new,
        |outcome| outcome.expect("quiet stream failure"),
    );
    assert_eq!(diagnostics.take(), ["Read(\"read-failed\")"]);
    assert_eq!(proof.stream.polls.get(), 4);
    assert_eq!(proof.stream.drops.get(), 1);
    assert!(!proof.stream.moved.get());
    assert!(proof.cancel.followup);
}

#[test]
fn routed_response_or_unsupported() {
    use common::h3::sessions::Error;
    use dope::core::io::datagram;
    use dope_quic::runtime::{endpoint::server::Plan, routing};

    let mut group = None;
    let result = Scenario {
        name: "routed-response",
        requests: vec![Spec::new(b"/async/quick", b"")],
        expected_bodies: vec![Some(b"quick")],
        task_capacity: 1,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    }
    .try_run_with(
        |(address, reservation), tls, options, endpoint| {
            drop(reservation);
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
        |error| panic!("{error:?}"),
        life::mode::Observed::new,
        |outcome| match outcome {
            Ok(_) => Ok(()),
            Err(Error::Group(error @ datagram::Error::Unsupported { .. })) => Err(error),
            Err(error) => panic!("{error:?}"),
        },
    );
    eprintln!("routed native outcome: {result:?}");
}

#[test]
fn quiet_connection_failures() {
    use std::{num::NonZero, time::Duration};

    use common::h3::{proof::Failure, sessions::Error};
    use sark_core::life::session::Config;
    use sark_h3::manifold::server::failure::Quiet;

    let short = Duration::from_millis(1);
    let mut deferred = [0x21, 0].repeat(33);
    deferred.push(frame::TYPE_HEADERS.get() as u8);
    for (streams, age, drain, send_bytes, wire, expected) in [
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
        let diagnostics = Cell::new(Vec::new());
        let mut request = Spec::new(
            if send_bytes.is_some() {
                b"/async/stream/two_park"
            } else {
                b"/async/stream/park"
            },
            if wire.is_some() { b"" } else { b"x" },
        );
        request.head.wire = wire;
        request.dispatch = Dispatch::Established;
        Scenario {
            name: expected,
            requests: vec![request],
            expected_bodies: vec![None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
            Default::default(),
            send_bytes,
            Config::try_new(age, drain).expect("finite lifetime"),
            deadline::Disabled,
            |cause| diagnostics.push(format!("{cause:?}")),
            |probe| {
                {
                    let mut proof = probe.0.write().expect("proof");
                    if streams == 1 {
                        proof.network.protocol.qpack.decoder.table_bytes = 1024;
                    }
                    let params = &mut proof.network.connect[0].params;
                    *params = params
                        .to_builder()
                        .uni_count(streams)
                        .try_build()
                        .expect("peer stream limit");
                }
                Quiet::new(probe)
            },
            |outcome| match outcome {
                Err(Error::Fixture(errors))
                    if matches!(errors.as_slice(), [Failure::Scenario(error)]
                        if error.starts_with("E2E H3 connection: ")) => {}
                Err(error) => panic!("{expected}: {error:?}"),
                Ok(_) => panic!("connection failure must terminate"),
            },
        );
        let errors = diagnostics.take();
        if streams <= 1 || send_bytes.is_some() || wire.is_some() {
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
        let mut expected_bodies = vec![None];
        if action != CancelAction::KeyClose {
            let mut quick = Spec::new(b"/async/quick", b"");
            quick.dispatch = Dispatch::AfterCancellation;
            requests.push(quick);
            expected_bodies.push(Some(b"quick".as_slice()));
        }
        let proof = run(Scenario {
            name: "post-await-stream-cancellation",
            requests,
            expected_bodies,
            task_capacity: 1,
            cancellation: Some(Cancellation {
                action,
                readiness: Readiness::StreamPending,
            }),
            must_finish_before_last: None,
            linked: 0,
        });
        assert!(proof.cancel.issued && proof.cancel.retired);
        assert_eq!(proof.cancel.followup, action != CancelAction::KeyClose);
        assert!(proof.stream.polls.get() >= 3);
        assert_eq!(proof.stream.drops.get(), 1);
        assert!(!proof.stream.moved.get());
    }
}

#[test]
fn stream_rejects_intrinsic_pressure() {
    use std::num::NonZero;

    use sark_core::life::{Event, mode::Observed};
    use sark_h3::conn;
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
        let streaming = request.head.method != b"CONNECT";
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
        options::plan::Config::new(protocol.clone())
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
        let send_bytes = NonZero::new(control.len()).expect("control stream bytes");
        let diagnostics = Cell::new(Vec::new());
        let proof = Scenario {
            name: "stream-intrinsic-pressure",
            requests: vec![request],
            expected_bodies: vec![None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
            protocol,
            Some(send_bytes),
            Disabled,
            deadline::Disabled,
            |cause| diagnostics.push(format!("{cause:?}")),
            |probe| {
                // Unsent SETTINGS fill QUIC's budget, so HEAD remains in the H3 queue.
                let mut proof = probe.0.write().expect("proof");
                let params = &mut proof.network.connect[0].params;
                *params = params
                    .to_builder()
                    .stream_uni(0)
                    .try_build()
                    .expect("zero control credit");
                assert_eq!(params.flow().stream_uni().get(), 0);
                drop(proof);
                Observed::new(probe)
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
        assert_eq!(proof.stream.polls.get(), if streaming { 2 } else { 0 });
        assert_eq!(proof.stream.drops.get(), usize::from(streaming));
        assert!(!proof.stream.moved.get());
        let expected = if slots == 2 {
            conn::Error::BudgetRegularWire {
                retained: 0,
                additional: if streaming { 67 } else { 71 },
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
        assert_eq!(diagnostics.take(), [format!("{expected:?}")]);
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
            name: "new-stream-during-graceful-drain",
            requests: vec![pending, newcomer],
            expected_bodies: vec![Some(RAW_INPUT), None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 1,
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
        name: "scheduler-fairness",
        requests,
        expected_bodies: expected,
        task_capacity: FAIR_REQUESTS + 1,
        cancellation: None,
        must_finish_before_last: Some(quick),
        linked: 0,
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
        let proof = Scenario {
            name: "handler-deadline-then-quick",
            requests: vec![pending, quick],
            expected_bodies: vec![None, Some(b"quick")],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
            Default::default(),
            None,
            Disabled,
            Config::new(phase, Positive::from_secs::<1>()),
            |cause| eprintln!("lifecycle diagnostic: {cause:?}"),
            sark_core::life::mode::Observed::new,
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
fn reports_rejected_ingress() {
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
        Scenario {
            name: "invalid-ingress-closes",
            requests: vec![request],
            expected_bodies: vec![None],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 0,
        }
        .try_run_with(
            common::h3::sessions::plain,
            Default::default(),
            None,
            Disabled,
            deadline::Disabled,
            |error| assert!(cause.replace(Some(format!("{error:?}"))).is_none()),
            sark_core::life::mode::Observed::new,
            |outcome| outcome.expect("invalid ingress closes without waiting for input"),
        );
        assert_eq!(cause.take().as_deref(), Some(expected));
    }
}

#[test]
fn rejected_head_reconciles_pending_parser_credit() {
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
        let proof = Scenario {
            name: "reject-with-pending-parser-credit",
            requests: vec![rejected, followup],
            expected_bodies: vec![None, Some(b"x")],
            task_capacity: 1,
            cancellation: None,
            must_finish_before_last: None,
            linked: 1,
        }
        .try_run_with(
            common::h3::sessions::plain,
            protocol,
            None,
            Disabled,
            deadline::Disabled,
            |error| panic!("{unknown} unknown frames: {error:?}"),
            sark_core::life::mode::Observed::new,
            |outcome| outcome.unwrap_or_else(|error| panic!("{unknown} unknown frames: {error:?}")),
        );
        assert!(proof.cancel.followup);
    }
}

#[test]
fn rejected_request_drains_inflight_data_before_reusing_capacity() {
    use std::{
        net::SocketAddr,
        rc::Rc,
        time::{Duration, Instant},
    };

    use common::h3::{
        Client,
        apps::SrvApp,
        native::Native,
        observer::{Probe, StoragePlan, config_with_streams},
        proof::{DIALER, LISTENER, Proof, Shared},
    };
    use dope::core::driver::life::creation::Attempt;
    use dope::core::driver::life::domain::Teardown;
    use dope::core::driver::{settings, storage};
    use dope::core::driver::settings::claim::{Claim, Needs};
    use dope::core::driver::settings::demands;
    use dope::core::{control, executor};
    use dope::core::executor::{Build as _, session};
    use dope_fiber::task::storage::scope::Brand;
    use dope_quic::{
        config,
        conn::{life::tls::clients::Authority, stream::access::bindings},
        runtime::{
            embedded::{self, client, link::Link, plan},
            routing,
        },
    };
    use sark_core::life::{Event, audit::Capability, mode::Observed};
    use sark_h3::manifold::{Phase, server::startup::embedded::Embedded};
    use sark_http::payload::compress::dynamic::hash;

    for (path, status, expected_body, expected_error, stop_before_fin) in [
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
        let client_addr = SocketAddr::from(([127, 0, 0, 1], 4000));
        let server_addr = SocketAddr::from(([127, 0, 0, 1], 443));
        let identity = config::raw::Identity::from_seed(&[0x71; 32]).expect("identity");
        let mut client_tls =
            config::raw::Identity::client(identity.public_key()).expect("client TLS");
        let mut tls = identity.server().expect("server TLS");
        tls.alpn_protocols = vec![b"h3".to_vec()];
        client_tls.alpn_protocols = vec![b"h3".to_vec()];
        let auth = Authority::try_new(client_tls, server_addr.ip().into()).expect("authority");
        let plan = plan::Plan::try_new(embedded::Config {
            max_connections: 1,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 16_384,
            link_capacity: 2,
            max_flight_resident_bytes: 4096,
        })
        .expect("embedded plan");
        let client = client::Plan::<DIALER>::new(plan);
        let mut config = Config {
            max_request_body_bytes: usize::from(expected_error.is_none()),
            ..Config::default()
        };
        config.protocol.streams.capacity = 1;
        let server = Embedded::<LISTENER>::try_new(
            tls,
            config_with_streams(2, None).expect("server streams"),
            plan,
            config,
        )
        .expect("server plan");
        let forward = plan.link::<19, DIALER, LISTENER>(client_addr, server_addr);
        let reverse = plan.link::<20, LISTENER, DIALER>(server_addr, client_addr);
        let config = Needs::from_tree(&(&client, &server, &forward, &reverse))
            .expect("claims")
            .include(
                Claim::new(settings::Routes::EMPTY).schedule(demands::Schedule::fixed::<1, 1>()),
            )
            .expect("task claims")
            .apply_to(settings::Config::default())
            .expect("driver config");
        let mut rejected = Spec::new(path, b"x");
        rejected.data.split = Some(0);
        rejected.data.defer_tail = true;
        rejected.data.boundary = if stop_before_fin {
            Boundary::More
        } else {
            Boundary::End
        };
        rejected.expect.status = status;
        rejected.expect.error = expected_error;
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
        let delivered = Cell::new(false);
        let mut create = Attempt::new();
        let generation = ().try_build(&mut create, config)
            .unwrap_or_else(|error| panic!("driver: {:?}", error.kind()));
        let arenas = storage::Scope::new((
            forward.try_arena().expect("forward arena"), reverse.try_arena().expect("reverse arena"),
        ));
        let mut teardown = Teardown::default();
        let mut retirements = dope_test::reclaim::Events::default();
        executor::scope(
            generation, &mut teardown, arenas,
            dope_test::scope::Run::new::<
                storage::Scope<(
                    o3::buffer::storage::provided::Arena<
                        dope_quic::runtime::mux::output::Flight,
                        embedded::link::Plan<19, DIALER, LISTENER>,
                    >,
                    o3::buffer::storage::provided::Arena<
                        dope_quic::runtime::mux::output::Flight,
                        embedded::link::Plan<20, LISTENER, DIALER>,
                    >,
                )>,
                (),
                (),
                dope_test::reclaim::Events,
            >(|store, mut session| {
                let state = storage::Direct::build(storage);
                Brand::with(|brand| {
                    let (forward, reverse) = *store.pinned().get_ref();
                    let runtime = {
                        let mut driver = session.driver();
                        let seed = hash::Seed::new(driver.driver_ref().random_seed());
                        let observer = Observed::new(Probe(
                            Rc::clone(&proof), |cause: &dyn std::fmt::Debug| panic!("H3: {cause:?}"),
                        ));
                        let binding = server.quic.binding(driver.driver_ref());
                        let router = SrvApp::try_h3::<LISTENER>(
                            brand, &state, sark_fiber::Config::new(1), binding,
                        ).expect("server application");
                        let handler = sark_h3::manifold::server::Handler::<
                            _, _, _, _, dope_quic::runtime::mux::handler::hook::wire::packet::Off,
                        >::new(
                            router, server.config, observer, Disabled, deadline::Disabled, seed.clone(),
                        );
                        let server = server.quic.bind_app(
                            handler, sark_h3::manifold::server::Tasks::new(), &mut driver,
                        ).expect("server bind");
                        let client = client.bind(Client::new(seed, Rc::clone(&proof)), &mut driver)
                            .expect("client bind");
                        let forward = Link::try_new(forward, &mut driver).expect("forward bind");
                        let reverse = Link::try_new(reverse, &mut driver).expect("reverse bind");
                        let mut auth = Some(auth);
                        let mut phase = 0;
                        let proof = Rc::clone(&proof);
                        let delivered = &delivered;
                        Native { client, server, forward, reverse,
                            run: move |mut client, mut server, mut forward, mut reverse, now| {
                                if let Some(auth) = auth.take() {
                                    client.connect(now, server_addr, &auth,
                                        config_with_streams(2, None).expect("client streams"), routing::Plain)
                                        .expect("connect");
                                }
                                assert!(client.relay(&mut server, &mut forward, now).is_ok(), "forward relay");
                                // Deliver STOP after late DATA; FIN cases also wait for server EOF.
                                if phase == 0 || phase == 3 || (phase == 2 && stop_before_fin) {
                                    assert!(server.relay(&mut client, &mut reverse, now).is_ok(), "reverse relay");
                                }
                                let request = proof.read().expect("proof").replies.streams[0];
                                let Some((_, stream)) = request else { return control::Flow::More; };
                                if phase == 0 { phase = 1; return control::Flow::More; }
                                let client_id = client.sole().expect("same client connection");
                                let server_id = server.sole().expect("same server connection");
                                if phase == 1 && proof.read().expect("proof").trace.events.iter().any(
                                    |event| matches!(event, Event::ExchangeRetired(exchange) if exchange.stream() == stream),
                                ) {
                                    server.with(now, server_id, |mut selected| {
                                        let (_, state, quic) = selected.split();
                                        assert!(matches!(state.phase(quic, stream).expect("request phase"), Phase::Missing), "retired response retained its request slot");
                                        let recv = quic.streams().view().resolve_recv(stream).expect("receive identity");
                                        assert!(!quic.streams().view().is_recv_eof(recv), "request FIN was not sent");
                                    }).expect("server scope");
                                    client.with(now, client_id, |mut selected| {
                                        let (_, link, quic) = selected.split();
                                        let send = quic.streams().view().resolve_send(stream).expect("send identity");
                                        assert!(quic.streams().view().stopped(send).is_none());
                                        let (id, data) = proof.write().expect("proof").tail(0)
                                            .expect("tail").expect("unsent tail");
                                        link.h3.send().data(id, data.bytes, data.body_boundary()).expect("late DATA");
                                        link.h3.egress().settle_scope(quic).expect("late DATA queue");
                                    }).expect("client scope");
                                    phase = 2;
                                } else if phase == 2 {
                                    let eof = server.with(now, server_id, |mut selected| {
                                        let (_, state, quic) = selected.split();
                                        assert!(!quic.view().lifecycle().is_closing(), "late DATA closed the connection");
                                        let recv = quic.streams().view().resolve_recv(stream).expect("receive identity");
                                        if !quic.streams().view().is_recv_eof(recv) { return false; }
                                        assert!(matches!(state.phase(quic, stream).expect("request phase"), Phase::Missing));
                                        if let Some(handle) = quic.streams().resident().handle(stream) {
                                            assert!(matches!(quic.streams().binding().try_release(handle), Ok(bindings::Release::Vacant)));
                                        }
                                        true
                                    }).expect("server scope");
                                    if eof {
                                        delivered.set(true);
                                        client.with(now, client_id, |mut selected| {
                                            let (_, link, quic) = selected.split();
                                            link.try_send(&proof, quic, Dispatch::AfterFailure).expect("capacity reused");
                                        }).expect("followup scope");
                                        phase = 3;
                                    }
                                }
                                control::Flow::More
                            },
                        }
                    };
                    let completed = match session.admit(None) {
                        Ok(session) => session.with_app(runtime, |mut app| {
                            proof.failures.try_wait(&mut app)
                        }),
                        Err(failed) => failed.complete(),
                    };
                    let mut finish = session::Completion::new();
                    let result: dope::core::topology::lending::Result<'_, Infallible, _> =
                        completed.finish(&mut finish);
                    match result {
                        Ok(Ok(_)) => assert!(delivered.get(), "late DATA and input termination actually consumed"),
                        Ok(Err(error)) => panic!("execution: {error:?}"),
                        Err(error) => panic!("teardown: {error:?}"),
                    }
                });
            }),
            &mut retirements,
        ).as_ref().map_err(|error| error.cause()).expect("driver retirement");
        assert!(
            retirements.0.is_empty(),
            "unexpected retirement: {:?}",
            retirements.0
        );
        let proof = Rc::into_inner(proof)
            .expect("released fixture")
            .into_inner();
        assert!(proof.network.failures.values.take().is_empty());
        assert!(proof.replies.status_ok[1]);
        if expected_error.is_some() || stop_before_fin {
            assert!(proof.replies.error_ok[0]);
        }
        if let Some(body) = expected_body {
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

mod ingress_held_resume {
    //! Concurrent request bodies on the public H3 server path.
    //!
    //! All requests are dispatched initially. The scenarios check exact responses
    //! and lifecycle accounting for split and consecutive DATA frames; they do not
    //! establish a full receive-credit ring at DATA resume.

    use std::{ num::NonZero};

    use super::{Boundary, Disabled, Scenario, Spec, common, deadline, options};

    /// Checks responses, lifecycle accounting, and native receive-route teardown.
    fn run<'a>(scenario: Scenario<'a>, protocol: options::Config) {
        scenario.try_run_with(
            common::h3::sessions::plain,
            protocol,
            None,
            Disabled,
            deadline::Disabled,
            |error| panic!("server diagnostic: {error:?}"),
            sark_core::life::mode::Observed::new,
            |outcome| outcome.unwrap_or_else(|error| panic!("scenario failed: {error:?}")),
        );
    }

    /// A three-byte request encoded as two DATA frames.
    fn split_body_request() -> Spec<'static> {
        let mut request = Spec::new(b"/body", b"abc");
        request.data.split = Some(1);
        request.data.boundary = Boundary::End;
        request
    }

    #[test]
    fn split_body_with_concurrent_requests() {
        let bulk = vec![b'x'; 40 * 1024];
        let scenario = Scenario {
            name: "split-body-concurrent-requests",
            requests: vec![
                split_body_request(),
                Spec::new(b"/body", bulk.as_slice()),
                Spec::new(b"/body", b"tail"),
            ],
            expected_bodies: vec![Some(&b"abc"[..]), Some(bulk.as_slice()), Some(&b"tail"[..])],
            task_capacity: 3,
            cancellation: None,
            must_finish_before_last: None,
            linked: 3,
        };
        run(scenario, options::Config::default());
    }

    #[test]
    fn consecutive_data_frames_preserve_body() {
        let mut request = Spec::new(b"/body", b"abc");
        request.data.chunk_size = Some(NonZero::<usize>::MIN);
        let scenario = Scenario {
            name: "consecutive-data-frames",
            requests: vec![request, Spec::new(b"/body", b"follow-up")],
            expected_bodies: vec![Some(&b"abc"[..]), Some(&b"follow-up"[..])],
            task_capacity: 2,
            cancellation: None,
            must_finish_before_last: None,
            linked: 2,
        };
        run(scenario, options::Config::default());
    }

    #[test]
    fn split_body_with_advertised_qpack_capacity() {
        let bulk = vec![b'y'; 48 * 1024];
        let mut protocol = options::Config::default();
        protocol.qpack.decoder.table_bytes = 4096;
        let mut requests = vec![split_body_request()];
        let mut bodies = vec![Some(&b"abc"[..])];
        for _ in 0..6 {
            requests.push(Spec::new(b"/body", b"dq"));
            bodies.push(Some(&b"dq"[..]));
        }
        requests.push(Spec::new(b"/body", bulk.as_slice()));
        bodies.push(Some(bulk.as_slice()));
        requests.push(Spec::new(b"/body", b"tail"));
        bodies.push(Some(&b"tail"[..]));
        let scenario = Scenario {
            name: "split-body-advertised-qpack-capacity",
            requests,
            expected_bodies: bodies,
            task_capacity: 9,
            cancellation: None,
            must_finish_before_last: None,
            linked: 9,
        };
        run(scenario, protocol);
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
    let proof = Scenario {
        name: "head-response-paths",
        requests: vec![instant, sync, task, stream, guard],
        expected_bodies: vec![Some(b""), Some(b""), Some(b""), Some(b""), Some(b"")],
        task_capacity: 2,
        cancellation: None,
        must_finish_before_last: None,
        linked: 0,
    }
    .try_run_with(
        common::h3::sessions::plain,
        Default::default(),
        None,
        Disabled,
        deadline::Disabled,
        |cause| eprintln!("lifecycle diagnostic: {cause:?}"),
        sark_core::life::mode::Observed::new,
        |outcome| outcome.expect("HEAD sync, task and guard responses"),
    );
    assert_eq!(proof.stream.polls.get(), 0);
    assert_eq!(proof.stream.drops.get(), 1);
}

#[test]
fn pending_response_head_ownership() {
    use std::{cell::Cell, num::NonZero};

    use common::h3::{
        observer::qpack_pressure,
        proof::{CancelAction, Cancellation, Dispatch, Readiness},
    };
    use dope_test::harness::observe::VecCellExt as _;
    use o3::base::time::Positive;
    use sark_core::{
        deadline::{Phase, config::Config},
        life::Event,
    };
    use sark_h3::{conn::options, frame, qpack};

    let unlimited = usize::MAX;
    for (action, fixed, slots, wire, resident) in [
        (
            Some(CancelAction::StopSending),
            false,
            2,
            unlimited,
            unlimited,
        ),
        (
            Some(CancelAction::RequestCancelled),
            false,
            2,
            unlimited,
            unlimited,
        ),
        (
            Some(CancelAction::QpackAcknowledgment),
            false,
            2,
            unlimited,
            unlimited,
        ),
        (Some(CancelAction::QpackIncrement), false, 8, 900, unlimited),
        (None, false, 2, unlimited, unlimited),
        (Some(CancelAction::StopSending), false, 8, 900, unlimited),
        (Some(CancelAction::StopSending), false, 8, unlimited, 9000),
        (Some(CancelAction::StopSending), true, 8, 900, 10000),
    ] {
        let invalid_feedback = matches!(
            action,
            Some(CancelAction::QpackAcknowledgment | CancelAction::QpackIncrement)
        );
        let expired = action.is_none();
        let cancel_head = action != Some(CancelAction::StopSending);
        let followup = cancel_head && !invalid_feedback && !expired;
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
        let (mut requests, mut expected) = if cancel_head {
            (vec![pending, blocker], vec![None, None])
        } else {
            (vec![blocker, pending], vec![None, Some(b"q".as_slice())])
        };
        if expired {
            for request in &mut requests {
                request.expect.error = Some(frame::ErrorCode::RequestCancelled);
            }
        } else if invalid_feedback {
            for request in &mut requests {
                request.expect.connection_closed = true;
            }
        } else if cancel_head {
            requests[1].expect.error = Some(frame::ErrorCode::RequestCancelled);
            let mut next = Spec::new(b"/async/qpack", b"q");
            next.dispatch = Dispatch::AfterCancellation;
            requests.push(next);
            expected.push(Some(b"q"));
        }
        let diagnostics = Cell::new(Vec::new());
        let mut deadline = Config::new(Phase::Total, Positive::from_secs::<1>());
        if expired {
            deadline = deadline.with(Phase::ResponseAdmission, Positive::from_millis::<250>());
        }
        let proof = Scenario {
            name: "pending-response-head",
            requests,
            expected_bodies: expected,
            task_capacity: 2,
            cancellation: action.map(|action| Cancellation {
                action,
                readiness: Readiness::TaskPollReady(usize::from(!cancel_head)),
            }),
            must_finish_before_last: None,
            linked: usize::from(fixed),
        }
        .try_run_with(
            common::h3::sessions::plain,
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
            |cause| diagnostics.push(format!("{cause:?}")),
            qpack_pressure,
            |outcome| {
                outcome.unwrap_or_else(|cause| panic!(
                "pending head {action:?}/{cancel_head}/{fixed}/{slots}/{wire}/{resident}: {cause:?}"
            ))
            },
        );
        let (_, stream) = proof.replies.streams[0].expect("first stream");
        assert_eq!(
            proof.stream.heads.get(),
            1 + usize::from(followup),
            "each response emits its header source once across admission pressure"
        );
        if invalid_feedback || expired {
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
            assert!(polls.eq([true]), "pending head never polls its body");
        }
        assert_eq!(
            proof.stream.drops.get(),
            if followup { 3 } else { 2 - usize::from(fixed) }
        );
        assert!(!proof.stream.moved.get());
        let committed = proof
            .trace
            .events
            .iter()
            .filter(|event| matches!(event, Event::ResponseCommitted { .. }))
            .count();
        assert_eq!(committed, if invalid_feedback || expired { 1 } else { 2 });
        assert_eq!(proof.cancel.followup, followup);
        if !invalid_feedback && !expired {
            assert!(proof.cancel.issued && proof.cancel.retired);
            assert!(!proof.trace.events.iter().any(|event| matches!(event,
                Event::ExchangeDeadlineExpired { exchange, .. }
                    if !cancel_head || exchange.stream() == stream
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
        let expected = if invalid_feedback {
            let error = if action == Some(CancelAction::QpackIncrement) {
                qpack::stream::Error::IncrementBeyondTable {
                    known: 0,
                    increment: 1,
                    inserted: 0,
                }
            } else {
                qpack::stream::Error::UnknownSection {
                    stream_id: stream.get(),
                }
            };
            vec![format!(
                "{:?}",
                sark_h3::manifold::Error::H3(sark_h3::conn::Error::QpackDecoderStream(error))
            )]
        } else {
            Vec::new()
        };
        assert_eq!(diagnostics.take(), expected);
    }
}
