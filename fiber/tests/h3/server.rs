use crate::common::h3::{
    apps::{DUPLEX_INITIAL, FAIR_REQUESTS},
    probe::{Probe, Stream},
    proof::{
        CancelAction, Dispatch, JSON_INPUT, LARGE_JSON_INPUT, NESTED_JSON_INPUT, Network,
        RAW_INPUT, Readiness, SEGMENTED_FIRST, SEGMENTED_INPUT, request::Spec,
    },
    sessions::{self, Scenario},
};
use dope_test::harness::observe::VecCellExt as _;
use o3::{base::time::Positive, buffer::hold::Charge};
use sark_core::{
    http::field::{Entry, Lower, Value},
    literal,
};
use sark_core::{
    life::{
        Outcome,
        audit::Capability,
        mode,
        session::{self, Disabled},
    },
    manifold::{
        deadline::{Phase, config, control},
        stream::Boundary,
    },
    route::fault::Full,
};
use sark_h3::{
    conn::{
        self,
        options::{self, Egress},
    },
    frame,
    manifold::{self, server::Config},
};
use std::{cell::Cell, num::NonZero, time::Duration};

#[test]
fn compressed_fields() {
    let mut request = Spec::new(b"/metadata", b"").serves(b"hello-h3");
    request.head.method = b"GET";
    request.head.fields = Some(&Spec::METADATA);
    request.expect.field = Some((b"content-type", b"text/plain"));
    let proof = Scenario::new("generated-head-through-native-dispatch", [request])
        .run()
        .expect("H3 scenario");
    assert!(proof.is_immediate(0));
}

#[test]
fn folds_scalar_until_fin() {
    let trailers = [Entry::new(
        literal!(Lower::try_bytes(b"x-end")),
        literal!(Value::try_bytes(b"yes")),
    )];
    let mut trailer =
        Spec::new(b"/decimal", b"18446744073709551615").serves(b"18446744073709551615");
    trailer.data.trailers = Some(&trailers);
    let proof = Scenario::new(
        "mixed-scalar-raw-and-task-completion",
        [
            Spec::new(b"/decimal?a=1&b=2", b"1234")
                .split(2)
                .serves(b"1237"),
            Spec::new(b"/decimal?a=18446744073709551615&b=1", b"x1")
                .split(1)
                .response(b"400", b"invalid"),
            Spec::new(b"/decimal", b"").response(b"400", b"empty"),
            Spec::new(b"/decimal", b"18446744073709551616x")
                .split(20)
                .response(b"400", b"overflow"),
            trailer,
            Spec::bad_length(b"/decimal", b"x", 2),
            Spec::echo(RAW_INPUT),
            Spec::quick(Dispatch::Initial),
        ],
    )
    .linked(1)
    .run()
    .expect("H3 scenario");
    for row in &proof.facts.rows[..5] {
        assert_eq!(row.credit.reservations, 0);
        assert!(
            row.order
                .input
                .zip(row.order.commit)
                .is_some_and(|(fin, commit)| fin < commit)
        );
    }
    let mut pending = Spec::new(b"/decimal", b"x");
    pending.data.boundary = Boundary::More;
    pending.expect.input_finished = false;
    let scalar = Spec::new(b"/decimal", b"12")
        .split(1)
        .after(Dispatch::AfterCancellation)
        .serves(b"12");
    let mut scenario = Scenario::new("scalar-cancellation-before-fin", [pending, scalar]);
    scenario.config.max_connection_body_bytes = 0;
    let proof = scenario
        .cancel(
            CancelAction::RequestCancelled,
            Readiness::HeadAdmitted,
            true,
        )
        .run()
        .expect("H3 scenario");
    assert!(proof.is_cancelled() && proof.cancel.followup);
}

#[test]
fn sync_rejection() {
    let mut missing = Spec::new(b"/missing", b"rejected-owner-is-not-retained")
        .split(9)
        .response(b"404", b"");
    missing.expect.input_finished = false;
    Scenario::new(
        "sync-and-rejection",
        [Spec::echo(RAW_INPUT).split(7), missing],
    )
    .linked(1)
    .run()
    .expect("H3 scenario");
    for (path, body, outcome) in [
        (b"/missing".as_slice(), b"".as_slice(), Outcome::Rejected),
        (b"/guarded", b"", Outcome::Rejected),
        (b"/body", b"", Outcome::Cancelled),
        (b"/body", b"x", Outcome::Cancelled),
    ] {
        let mut request = Spec::new(path, body);
        request.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        let cause = Cell::new(None);
        let proof = Scenario::new("response-preparation-rejected", [request]).try_run_with(
            Network::plain,
            Disabled,
            control::Disabled,
            |error| assert!(cause.replace(Some(format!("{error:?}"))).is_none()),
            Probe::no_fields,
            |outcome| outcome.expect("response preparation rejected"),
        );
        assert_eq!(
            cause.take().as_deref(),
            Some("Encode(FieldSection { remaining: 0, name: 7, value: 3 })")
        );
        assert_eq!(proof.facts.rows[0].terminal, Some(outcome));
    }
}

#[test]
fn rejection_before_fin() -> Result<(), String> {
    let mut guard = Spec::new(b"/guarded", b"not-admitted").response(b"401", b"denied");
    guard.expect.input_finished = false;
    guard.data.boundary = Boundary::More;
    for request in [
        guard,
        Spec::bad_length(b"/guarded", b"", 1),
        Spec::bad_length(b"/guarded", b"x", 0),
        Spec::bad_length(b"/missing", b"x", 0),
    ] {
        Scenario::new("pre-response admission", [request]).run()?;
    }
    Ok(())
}

#[test]
fn connect_requests() -> Result<(), String> {
    let input = b"h3-duplex-owner";
    let mut extended = Spec::duplex(input).split(5).serves(input);
    extended.data.defer_tail = true;
    let input = b"h3-classic-duplex-owner";
    let classic = Spec::classic(input).serves(input);
    let mut declared = Spec::classic(b"").response(b"400", b"");
    declared.data.declared_body_len = Some(1);
    declared.data.boundary = Boundary::More;
    declared.expect.input_finished = false;
    for request in [extended, classic, declared] {
        Scenario::new("CONNECT", [request]).run()?;
    }
    Ok(())
}

#[test]
fn duplex_segments() {
    let first = b"first-h3-duplex-owner";
    let second = b"second-h3-duplex-owner";
    Scenario::new(
        "concurrent-segmented-duplex",
        [
            Spec::duplex(first).split(7).serves(first),
            Spec::duplex(second).split(8).serves(second),
        ],
    )
    .tasks(2)
    .run()
    .expect("H3 scenario");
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
        if !rejected {
            request = request.serves(DUPLEX_INITIAL);
        }
        let (_, errors) = Scenario::new(name, [request])
            .diagnostics(options::Config {
                egress: Egress {
                    write_capacity: capacity,
                    wire_bytes: wire,
                    ..Egress::default()
                },
                ..Default::default()
            })
            .expect("H3 scenario");
        if rejected {
            let fault = conn::Error::BudgetWire(Full {
                used: 5,
                added: 71,
                limit: 70,
            });
            assert_eq!(errors, [format!("{fault:?}")]);
        } else {
            assert!(errors.is_empty(), "{errors:?}");
        }
    }
}

#[test]
fn static_response() {
    let mut declared = Spec::new(b"/lean", b"").serves(b"ok");
    declared.head.method = b"GET";
    declared.expect.field = Some((b"content-type", b"text/plain"));
    let proof = Scenario::new(
        "static-response-owner-projection",
        [Spec::quick(Dispatch::Initial), declared],
    )
    .run()
    .expect("H3 scenario");
    assert_eq!(proof.facts.commits(), proof.replies.streams.len());
    for row in &proof.facts.rows {
        assert!(row.response.charge.is_empty());
        assert_eq!(row.response.ownership.changes, 0);
    }
}

#[test]
fn async_owners() {
    let proof = Scenario::new(
        "async-owner-lifetimes",
        [
            Spec::new(b"/segmented", SEGMENTED_INPUT)
                .split(SEGMENTED_FIRST.len())
                .serves(SEGMENTED_INPUT),
            Spec::new(b"/async/raw", RAW_INPUT)
                .split(RAW_INPUT.len() / 2)
                .serves(RAW_INPUT),
            Spec::new(b"/async/save", b"saved-across-requests").serves(b"saved"),
            Spec::new(b"/async/replay", b"").serves(b"saved-across-requests"),
            Spec::new(b"/async/segmented", SEGMENTED_INPUT)
                .split(SEGMENTED_FIRST.len())
                .serves(b"segmented"),
            Spec::json(b"/async/json", JSON_INPUT)
                .split(JSON_INPUT.len() - 2)
                .serves(JSON_INPUT),
            Spec::json(b"/async/json/nested", NESTED_JSON_INPUT)
                .split(0)
                .serves(b"nested"),
            Spec::json(b"/async/json/large", LARGE_JSON_INPUT).serves(b"large"),
            Spec::new(b"/users/beta/teams/alpha", b"").serves(b"named-h3"),
            Spec::new(b"/async/stream/ok", RAW_INPUT).serves(RAW_INPUT),
        ],
    )
    .tasks(9)
    .linked(2)
    .run()
    .expect("H3 scenario");
    assert!(proof.stream.resident.get() > 0);
    proof.stream_count(3, 1);
}

#[test]
fn cancels_all() {
    use CancelAction::{KeyClose, Qpack, RequestCancelled, StopSending};
    for (action, followup, name) in [
        (RequestCancelled, false, "reset-cancellation"),
        (StopSending, false, "stop-sending-cancellation"),
        (KeyClose, false, "connection-close-cancellation"),
        (RequestCancelled, true, "active-task-cancel-then-quick"),
        (StopSending, true, "active-task-cancel-then-quick"),
        (Qpack, true, "active-task-cancel-then-quick"),
    ] {
        let proof = Scenario::new(name, [Spec::new(b"/async/cancel", b"")])
            .cancel(action, Readiness::TaskPollPending, followup)
            .run()
            .expect("H3 scenario");
        assert!(proof.cancel.issued, "{name}: cancellation was not issued");
        assert_eq!(
            proof.cancel.dropped.get(),
            1,
            "{name}: task future drop count"
        );
        if followup {
            assert!(proof.cancel.retired && proof.cancel.followup);
        }
    }
}

#[test]
fn stop_reserved() {
    let proof = Scenario::new("reserved-stop-then-quick", [Spec::reserved()])
        .cancel(CancelAction::StopSending, Readiness::ExchangeOpened, true)
        .run()
        .expect("H3 scenario");
    assert!(proof.is_cancelled() && proof.cancel.followup);
    let conn = proof.exchange(0).expect("reserved request").connection();
    assert!(proof.replies.streams[1].map(|(other, _)| other) == Some(conn));
    assert!(proof.is_pre_task(0, false, Outcome::Cancelled));
}

#[test]
fn stop_before_headers() {
    let mut request = Spec::new(b"/", b"");
    request.head.wire = Some(&[]);
    request.data.boundary = Boundary::More;
    request.expect.error = Some(frame::ErrorCode::RequestCancelled);
    let reported = Cell::new(false);
    let proof = Scenario::new(
        "stop before request bytes",
        [request, Spec::quick(Dispatch::AfterFailure)],
    )
    .cancel(CancelAction::StopSending, Readiness::ClientOpened, false)
    .try_run_with(
        Network::plain,
        Disabled,
        control::Disabled,
        |_| reported.set(true),
        |probe| Ok(mode::Disabled(probe)),
        |outcome| outcome.expect("pre-admission stop"),
    );
    assert!(proof.cancel.issued && proof.cancel.followup && !reported.get());
}

#[test]
fn reset_then_followup() {
    use CancelAction::{KeyClose, RequestCancelled, StopSending};

    let mut incoming = Spec::new(b"/body", b"partial");
    incoming.data.declared_body_len = Some(64);
    let duplex = Spec::duplex(b"partial");
    for (mut request, action) in [
        (incoming, RequestCancelled),
        (incoming, StopSending),
        (duplex, StopSending),
        (duplex, KeyClose),
    ] {
        request.data.boundary = Boundary::More;
        request.expect.input_finished = false;
        let followup = action != KeyClose;
        let proof = Scenario::new("pending-body-cancellation", [request])
            .cancel(action, Readiness::HeadAdmitted, followup)
            .run()
            .expect("H3 scenario");
        assert!(proof.is_cancelled(), "{action:?} must precede retirement");
        assert_eq!(
            proof.cancel.dropped.get(),
            0,
            "pending request owned a task"
        );
        assert_eq!(proof.cancel.followup, followup);
        assert!(proof.is_pre_task(0, true, Outcome::Cancelled));
    }
}

#[test]
fn fail_then_followup() {
    let mut invalid = Spec::json(b"/async/json", b"{");
    invalid.expect.error = Some(frame::ErrorCode::Message);
    for failed in [
        Spec::bad_length(b"/body", b"abc", 4),
        Spec::bad_length(b"/body", b"abc", 2),
        invalid,
    ] {
        let next = Spec::echo(failed.data.bytes).after(Dispatch::AfterFailure);
        let proof = Scenario::new("echo after failure", [failed, next])
            .linked(1)
            .run()
            .expect("H3 scenario");
        assert!(proof.cancel.followup);
    }
}

#[test]
fn json_before_data() {
    let mut invalid = Spec::json(b"/async/json", b"!x").split(1);
    invalid.data.boundary = Boundary::More;
    invalid.expect.error = Some(frame::ErrorCode::Message);
    invalid.expect.input_finished = false;
    let next = Spec::echo(b"ok").after(Dispatch::AfterFailure);
    let mut scenario = Scenario::new("json-cleanup-before-next-data", [invalid, next]);
    scenario.config.max_connection_body_bytes = next.data.bytes.len();
    scenario.config.max_connection_body_chunks = 1;
    let (proof, errors) = scenario
        .linked(1)
        .diagnostics(Default::default())
        .expect("H3 scenario");
    assert_eq!(errors.as_slice(), ["Parse(Invalid)"]);
    let credit = &proof.facts.rows[0].credit;
    assert_eq!(
        (credit.reservations, credit.unit_reservations),
        (1, 1),
        "next DATA must stay behind the cleanup barrier"
    );
    assert!(proof.cancel.followup);
}

#[test]
fn stream_observation() {
    use o3::buffer::hold;
    let charge = Cell::new(None);
    let request = Spec::new(b"/async/stream/resident", b"retained-input").serves(b"retained-");
    let proof = Scenario::new("custom-stream-observer", [request]).try_run_with(
        Network::plain,
        Disabled,
        control::Disabled,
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
    use sark_core::http::payload::response::status::Code;

    let length = consume::Error::new(NonZero::new(2).expect("length"), 1);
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
        let errors = Cell::new(Vec::new());
        let proof = Scenario::new(
            "quiet-response-error",
            [failed, Spec::quick(Dispatch::AfterFailure)],
        )
        .try_run_with(
            Network::plain,
            Disabled,
            control::Disabled,
            |cause| errors.push(format!("{cause:?}")),
            |probe| Ok(mode::Disabled(probe)),
            |outcome| outcome.expect("quiet response failure"),
        );
        assert_eq!(errors.take(), [cause]);
        assert_eq!(proof.stream.heads.get(), 0);
        proof.stream_count(polls, drops);
        assert!(proof.cancel.followup);
    }
}

#[test]
fn routed_response() {
    let proof = Scenario::new("routed-response", [Spec::quick(Dispatch::Initial)])
        .routed()
        .expect("H3 scenario");
    assert!(proof.network.retried);
}

#[test]
fn quiet_failures() {
    let short = Duration::from_millis(1);
    let minute = Duration::from_secs(60);
    let deferred = Spec::incomplete();
    for (streams, age, drain, send, wire, expected) in [
        (0, short, short, None, None, "QuicStream(PeerLimit)"),
        (1, minute, short, None, None, "QuicStream(PeerLimit)"),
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
            minute,
            short,
            NonZero::new(256),
            None,
            "Resident(Stream(ValueOutOfRange))",
        ),
        (
            3,
            minute,
            short,
            None,
            Some(deferred.as_slice()),
            Spec::INCOMPLETE,
        ),
    ] {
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
        let errors = Scenario::new(expected, [request])
            .quiet(streams, age, drain, send)
            .expect("H3 scenario");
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
        let followup = action != CancelAction::KeyClose;
        let parked = Spec::new(b"/async/stream/park", RAW_INPUT);
        let proof = Scenario::new("post-await-stream-cancellation", [parked])
            .cancel(action, Readiness::StreamPending, followup)
            .run()
            .expect("H3 scenario");
        assert!(proof.is_cancelled());
        assert_eq!(proof.cancel.followup, followup);
        assert!(proof.stream.polls.get() >= 3);
        assert_eq!(proof.stream.drops.get(), 1);
        assert!(!proof.stream.moved.get());
    }
}

#[test]
fn parked_suffix_reset() {
    let mut parked = Spec::new(b"/async/stream/two_park", b"");
    parked.read_after_polls = None;
    let run = Scenario::new("reset with staged and transport owners", [parked]).cancel(
        CancelAction::StopSending,
        Readiness::Parked,
        true,
    );
    let (proof, errors) = sessions::qpack(run, Egress::default(), "parked", control::Disabled)
        .expect("parked response");
    assert!(errors.is_empty(), "{errors:?}");
    assert!(proof.is_cancelled() && proof.cancel.followup);
    proof.stream_count(5, 1);
    assert_eq!(proof.stream.resident.get(), 16_384);
    let owners = &proof.facts.rows[0].response.ownership;
    let charge = Charge::from_owner(697, 8192);
    assert_eq!(owners.chunks, 2);
    assert_eq!(owners.discarded, charge);
    assert_eq!(owners.stopped, charge);
}

#[test]
fn drain_rejects_new_stream() {
    let mut pending = Spec::echo(RAW_INPUT).split(7);
    pending.data.defer_tail = true;
    let mut newcomer = Spec::new(b"/async/quick", b"").after(Dispatch::AfterGoAway);
    newcomer.expect.error = Some(frame::ErrorCode::RequestRejected);
    newcomer.expect.input_finished = false;
    let proof = Scenario::new("new-stream-during-graceful-drain", [pending, newcomer])
        .linked(1)
        .policies(
            session::Config::new(Positive::from_secs::<1>(), Positive::from_secs::<5>()),
            control::Disabled,
        )
        .expect("H3 scenario");
    assert_eq!(
        proof.network.goaway,
        Some(proof.exchange(1).expect("submitted request").stream().get())
    );
    assert_eq!(proof.replies.completion_order, [1, 0]);
    assert!(proof.is_pre_task(1, false, Outcome::Rejected));
}

#[test]
fn scheduler_fairness() {
    let count = FAIR_REQUESTS + 1;
    let routes = [
        Spec::new(b"/fair/a", b"").serves(b"a"),
        Spec::new(b"/fair/b", b"").serves(b"b"),
    ];
    let mut requests = Vec::with_capacity(count);
    requests.extend(routes.into_iter().cycle().take(FAIR_REQUESTS));
    requests.push(Spec::quick(Dispatch::Initial));
    let mut scenario = Scenario::new("scheduler-fairness", requests).tasks(count);
    scenario.must_finish_before_last = Some(FAIR_REQUESTS);
    scenario.run().expect("H3 scenario");
}

#[test]
fn handler_deadline() {
    for (mut pending, phase) in [
        (Spec::new(b"/async/cancel", b""), Phase::Handler),
        (
            Spec::new(b"/async/stream/park", b"retained-stream"),
            Phase::Total,
        ),
        (Spec::reserved(), Phase::Head),
    ] {
        pending.expect.error = Some(frame::ErrorCode::RequestCancelled);
        let proof = Scenario::new(
            "handler-deadline-then-quick",
            [pending, Spec::quick(Dispatch::AfterFailure)],
        )
        .policies(
            Disabled,
            config::Config::new(phase, Positive::from_secs::<1>()),
        )
        .expect("H3 scenario");
        if phase == Phase::Handler {
            assert_eq!(proof.cancel.dropped.get(), 1);
        } else if phase == Phase::Total {
            assert!(proof.stream.polls.get() >= 3);
            assert_eq!(proof.stream.drops.get(), 1);
            assert!(!proof.stream.moved.get());
        }
        assert!(proof.cancel.followup);
        let rows = &proof.facts.rows;
        assert_eq!(rows.iter().map(|row| row.expiry.count).sum::<usize>(), 1);
        assert_eq!(rows[0].expiry.phase, Some(phase));
    }
}

#[test]
fn rejected_ingress() {
    let limit = Config::default().protocol.ingress.field_section_bytes;
    let field = Entry::new(
        literal!(Lower::try_bytes(b"accept")),
        literal!(Value::try_bytes(b"*/*")),
    );
    let wire = Spec::headers(vec![field; limit / 41 + 1]).expect("oversized HEADERS");
    let expected = format!(
        "H3(Qpack(FieldCapacity {{ available: {}, required: 32 }}))",
        limit % 41
    );
    let deferred = Spec::incomplete();
    for (wire, boundary, expected) in [
        (wire.as_slice(), Boundary::More, expected.as_str()),
        (wire.as_slice(), Boundary::End, expected.as_str()),
        (deferred.as_slice(), Boundary::End, Spec::INCOMPLETE),
    ] {
        let mut request = Spec::new(b"/", b"");
        request.head.wire = Some(wire);
        request.data.boundary = boundary;
        request.expect.input_finished = false;
        request.expect.connection_closed = true;
        let (_, errors) = Scenario::new("invalid-ingress-closes", [request])
            .diagnostics(Default::default())
            .expect("H3 scenario");
        assert_eq!(errors, [expected]);
    }
}

#[test]
fn rejected_head_credit() {
    let len = Config::default().max_request_body_bytes + 1;
    let mut wire = Spec::length_head(len).expect("declared HEADERS");
    for unknown in [0, 100] {
        for _ in 0..unknown {
            wire.extend_from_slice(&[0x21, 0]);
        }
        let mut rejected = Spec::new(b"/body", b"x");
        rejected.head.wire = Some(&wire);
        rejected.data.boundary = Boundary::More;
        rejected.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        rejected.expect.input_finished = false;
        let followup = Spec::echo(b"x").after(Dispatch::AfterFailure);
        let mut protocol = options::Config::default();
        protocol.qpack.decoder.blocked_streams = 1;
        let (proof, errors) =
            Scenario::new("reject-with-pending-parser-credit", [rejected, followup])
                .linked(1)
                .diagnostics(protocol)
                .expect("H3 scenario");
        assert!(errors.is_empty(), "{unknown} frames: {errors:?}");
        assert!(proof.cancel.followup);
    }
}

#[test]
fn late_data_reclaim() {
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
        let mut rejected = Spec::new(path, b"x");
        rejected.data.split = Some(0);
        rejected.data.defer_tail = true;
        rejected.data.boundary = if stop { Boundary::More } else { Boundary::End };
        rejected.expect.status = status;
        rejected.expect.error = error;
        rejected.expect.input_finished = false;
        rejected.expect.body = body;
        let proof = Scenario::new(
            "late data native reclaim",
            [rejected, Spec::quick(Dispatch::AfterFailure)],
        )
        .late_data(usize::from(error.is_none()), stop)
        .expect("native late DATA");
        assert!(proof.network.failures.values.take().is_empty());
        if error.is_some() || stop {
            assert!(proof.replies.error_ok[0]);
        }
        assert!(proof.replies.finished.iter().all(|finished| *finished));
        assert!(
            proof
                .facts
                .rows
                .iter()
                .all(|row| row.order.retired.is_some())
        );
        let required = Capability::REQUEST_BOOK_ENTRIES
            .union(Capability::PRE_ADMISSION_BYTES)
            .union(Capability::H3_RESPONSE_OWNER_BYTES);
        assert!(
            proof
                .facts
                .closed()
                .expect("native close")
                .is_zero(required)
        );
    }
}

/// Checks exact responses and lifecycle accounting for split and consecutive DATA frames.
/// Requests start together; this does not establish a full receive-credit ring at DATA resume.
#[test]
fn concurrent_bodies() {
    for (copies, size, byte, table, chunk) in [
        (0, 40 * 1024, b'x', 0, None),
        (0, 0, 0, 0, Some(NonZero::<usize>::MIN)),
        (6, 48 * 1024, b'y', 4096, None),
    ] {
        let bulk = vec![byte; size];
        let mut protocol = options::Config::default();
        protocol.qpack.decoder.table_bytes = table;
        Scenario::echoes("concurrent DATA", &bulk, copies, chunk)
            .observed(protocol, Disabled, control::Disabled, |_| {})
            .expect("H3 scenario");
    }
}

#[test]
fn head_response_paths() {
    let mut guard = Spec::head(b"/guarded", b"unread");
    guard.data.boundary = Boundary::More;
    guard.expect.status = b"401";
    guard.expect.input_finished = false;
    let proof = Scenario::new(
        "head-response-paths",
        [
            Spec::head(b"/body", b""),
            Spec::head(b"/body", b"sync-body").split(4),
            Spec::head(b"/async/raw", b"task-body"),
            Spec::head(b"/async/stream/fail", b"unpolled-stream-body"),
            guard,
        ],
    )
    .tasks(2)
    .run()
    .expect("H3 scenario");
    assert_eq!(proof.stream.polls.get(), 0);
    assert_eq!(proof.stream.drops.get(), 1);
}

#[test]
fn pending_head() {
    let max = usize::MAX;
    for (action, fixed, slots, wire, resident) in [
        (Some(CancelAction::StopSending), false, 2, max, max),
        (Some(CancelAction::RequestCancelled), false, 2, max, max),
        (Some(CancelAction::Qpack), false, 2, max, max),
        (Some(CancelAction::QpackAcknowledgment), false, 2, max, max),
        (Some(CancelAction::QpackIncrement), false, 8, 900, max),
        (None, false, 2, max, max),
        (Some(CancelAction::StopSending), false, 8, 900, max),
        (Some(CancelAction::StopSending), false, 8, max, 9000),
        (Some(CancelAction::StopSending), true, 8, 900, 10000),
    ] {
        let expired = action.is_none();
        let head = action != Some(CancelAction::StopSending);
        let (proof, errors) =
            Scenario::pending_head(action, fixed, slots, wire, resident).expect("H3 scenario");
        let stream = proof.exchange(0).expect("submitted request").stream();
        let reason = action.and_then(|action| action.decoder(stream));
        let invalid = reason.is_some();
        let followup = head && !invalid && !expired;
        let count = 1 + usize::from(followup);
        assert_eq!(
            proof.stream.heads.get(),
            count,
            "each response emits its header source once across admission pressure"
        );
        assert_eq!(
            proof.stream.calls.get(),
            count,
            "each QPACK handler entry is counted once before its first await"
        );
        let rows = &proof.facts.rows;
        if rows[usize::from(head)].order.task.is_some() {
            assert_eq!(
                proof.stream.resident.get(),
                16_384,
                "both eager chunks retain their 8192-byte backing before the first poll"
            );
        }
        if invalid || expired {
            let tasks = &rows[0].tasks;
            assert!(
                tasks.ready == 1 && !tasks.pending_after_ready,
                "pending head never polls its body: {action:?}, slots={slots}, wire={wire}, resident={resident}"
            );
        }
        assert_eq!(
            proof.stream.drops.get(),
            if followup { 3 } else { 2 - usize::from(fixed) }
        );
        assert!(!proof.stream.moved.get());
        assert_eq!(
            proof.facts.commits(),
            if invalid || expired { 1 } else { 2 }
        );
        assert_eq!(proof.cancel.followup, followup);
        if !invalid && !expired {
            assert!(proof.is_cancelled());
            assert_eq!(rows[0].expiry.count, 0);
            if !head {
                assert!(rows.iter().all(|row| row.expiry.count == 0));
            }
        }
        if expired {
            assert!(rows[0].expiry.admission_timeout);
        }
        let expected = reason.map(|error| {
            format!(
                "{:?}",
                manifold::Error::H3(conn::Error::QpackDecoderStream(error))
            )
        });
        assert!(
            errors.into_iter().eq(expected),
            "QPACK failure for {action:?}"
        );
    }
}
