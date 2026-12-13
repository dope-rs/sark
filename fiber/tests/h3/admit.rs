use crate::common;

use common::h3::{
    apps::DUPLEX_INITIAL,
    proof::{
        CancelAction, Dispatch, Proof, RAW_INPUT, Readiness, ledger::Admission, request::Spec,
    },
    sessions::Scenario,
};
use sark_core::{life::audit::Capability, route::fault::Full};
use sark_h3::{
    conn::{self, options},
    frame,
};

fn admission(proof: &Proof<'_>, slot: usize, expected: Admission) {
    let stream = proof.exchange(slot).expect("submitted request").stream();
    assert_eq!(stream.get(), 4 * slot as u64);
    assert_eq!(proof.facts.rows[slot].admission(), Some(expected));
}

#[test]
fn egress_pressure() {
    use conn::Error::{BudgetRegularResident, BudgetRegularWire, QueueRegular};

    fn full(added: usize, limit: usize) -> Full {
        Full {
            used: 0,
            added,
            limit,
        }
    }

    let sync = Spec::new(b"/body", &[b'w'; 64]);
    let wire = Spec::new(b"/async/stream/wire", &[b'w'; 64]);
    let resident = Spec::new(b"/async/stream/resident", &[b'r'; 8192]);
    let duplex = Spec::classic(DUPLEX_INITIAL);
    let max = usize::MAX;
    for (mut request, slots, bytes, cap, fault) in [
        (sync, 2, 64, max, QueueRegular(full(2, 1))),
        (wire, 2, 64, max, BudgetRegularWire(full(67, 60))),
        (
            resident,
            8,
            16,
            8192,
            BudgetRegularResident(full(8192, 7680)),
        ),
        (duplex, 2, 64, max, BudgetRegularWire(full(71, 60))),
    ] {
        request.dispatch = Dispatch::Established;
        request.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
        let (proof, errors) = Scenario::new("response pressure", [request])
            .throttle(slots, bytes, cap)
            .expect("H3 scenario");
        assert_eq!(errors, [format!("{fault:?}")]);
        if matches!(fault, QueueRegular(_)) {
            admission(&proof, 0, Admission::Cancelled);
            continue;
        }
        assert_eq!(proof.facts.rows[0].reply.status_ok, None);
        assert_eq!(proof.facts.commits(), 1);
        let streams = usize::from(request.head.method != b"CONNECT");
        proof.stream_count(2 * streams, streams);
        if cap != max {
            assert_eq!(proof.stream.resident.get(), cap);
        }
    }
}

#[test]
fn row_limit_refuses() {
    let mut protocol = options::Config::default();
    protocol.streams.capacity = 1;
    let mut refused = Spec::new(b"/body", &[b'x'; 256]);
    refused.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
    refused.expect.input_finished = false;
    let (proof, errors) = Scenario::new(
        "request-row-limit",
        [
            Spec::new(b"/async/raw", RAW_INPUT).serves(RAW_INPUT),
            refused,
            Spec::quick(Dispatch::AfterResponse),
        ],
    )
    .tasks(2)
    .linked(1)
    .diagnostics(protocol)
    .expect("H3 scenario");
    assert_eq!(errors, ["ExcessiveLoad"]);
    admission(&proof, 0, Admission::Task);
    admission(&proof, 1, Admission::Refused);
    admission(&proof, 2, Admission::Task);
}

#[test]
fn task_pressure() {
    use common::h3::apps::RESIDENT;
    let mut protocol = options::Config::default();
    protocol.egress.write_capacity = 2;
    let mut before = Spec::new(b"/async/cancel", b"");
    before.expect.error = Some(frame::ErrorCode::RequestRejected);
    let mut after = Spec::new(b"/resident", b"");
    after.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
    let (proof, errors) = Scenario::new(
        "held task and resident spill",
        [
            Spec::new(b"/async/cancel", b"").after(Dispatch::Established),
            before,
            after,
            Spec::new(b"/resident", b"")
                .serves(RESIDENT)
                .after(Dispatch::AfterCancellation),
        ],
    )
    .tasks(1)
    .cancel(CancelAction::StopSending, Readiness::Refused, false)
    .diagnostics(protocol)
    .expect("task pressure");
    assert!(errors.is_empty(), "{errors:?}");
    assert!(proof.facts.rows[0].tasks.pending);
    assert_eq!(proof.cancel.dropped.get(), 1);
    assert_eq!(proof.stream.calls.get(), 2);
    admission(&proof, 1, Admission::Rejected);
    admission(&proof, 2, Admission::Cancelled);
    assert_eq!(proof.facts.rows[2].reply.status_ok, None);
    assert!(proof.replies.bodies[2].is_empty());
    assert!(proof.cancel.retired && proof.cancel.followup);
    admission(&proof, 3, Admission::Task);
}

#[test]
fn retained_sibling() {
    use o3::base::time::Positive;
    use sark_core::{
        life::session::Disabled,
        manifold::deadline::{Phase, config::Config},
    };

    let mut input = Spec::new(b"/async/raw", RAW_INPUT)
        .split(1)
        .serves(RAW_INPUT);
    input.data.defer_tail = true;
    for enabled in [false, true] {
        let sibling = Scenario::new(
            "cancel with sibling prefix retained",
            [Spec::new(b"/async/cancel", b""), input],
        )
        .cancel(CancelAction::StopSending, Readiness::Retained(1), false)
        .linked(1);
        let proof = if enabled {
            sibling.policies(
                Disabled,
                Config::new(Phase::Total, Positive::from_secs::<5>()),
            )
        } else {
            sibling.run()
        }
        .expect("retained sibling");
        assert!(proof.is_cancelled() && proof.cancel.followup);
        assert_eq!(proof.cancel.dropped.get(), 1);
        let rows = &proof.facts.rows;
        let retired = rows[0].order.retired.expect("sibling retired");
        assert!(retired < rows[1].order.input.expect("suffix received"));
        assert!(rows.iter().all(|row| row.expiry.count == 0));
        admission(&proof, 1, Admission::Task);
    }
}

#[test]
fn cancel_in_flight() {
    use CancelAction::{RequestCancelled, StopSending};

    let raw = Spec::new(b"/async/raw", RAW_INPUT);
    let post = Spec::new(b"/direct/stream", b"");
    let mut head = post;
    head.head.method = b"HEAD";
    for (action, request) in [
        (RequestCancelled, raw),
        (StopSending, raw),
        (StopSending, post),
        (StopSending, head),
    ] {
        let proof = Scenario::new("cancel in request flight", [request])
            .cancel(action, Readiness::Sent, true)
            .run()
            .expect("H3 scenario");
        if action == RequestCancelled {
            assert!(!proof.facts.rows[0].observed);
        } else {
            admission(&proof, 0, Admission::Cancelled);
            proof.stream_count(0, 0);
        }
        admission(&proof, 1, Admission::Task);
    }
}

#[test]
fn stop_after_sync_commit() {
    let mut protocol = options::Config::default();
    protocol.streams.capacity = 1;
    let (proof, errors) = Scenario::new(
        "stop-sending-in-sync-flight",
        [
            Spec::new(b"/body", RAW_INPUT),
            Spec::quick(Dispatch::AfterResponse),
        ],
    )
    .cancel(CancelAction::StopSending, Readiness::Sent, false)
    .linked(1)
    .diagnostics(protocol)
    .expect("H3 scenario");
    assert_eq!(errors, [""; 0]);
    admission(&proof, 0, Admission::Immediate);
    let response = &proof.facts.rows[0].response;
    assert!(!response.linked.is_empty());
    assert_eq!(response.ownership.changes, 1);
    assert!(response.ownership.peer_release);
    let snapshot = proof.facts.closed().expect("connection close");
    let reported = snapshot.capabilities().bits() & Capability::QUIESCENT.bits();
    let required = Capability::from_bits(reported).expect("reported capabilities");
    assert!(snapshot.is_zero(required), "{snapshot:?}");
    admission(&proof, 1, Admission::Task);
}

#[test]
fn stream_credit_returns() {
    let proof = Scenario::new(
        "stream-credit-after-completion",
        [
            Spec::echo(RAW_INPUT),
            Spec::echo(b"next").after(Dispatch::AfterResponse),
        ],
    )
    .linked(2)
    .run()
    .expect("H3 scenario");
    for slot in 0..2 {
        admission(&proof, slot, Admission::Immediate);
    }
}

#[test]
fn parks_credit() {
    use sark_core::http::field::Entry;

    let [method, scheme, host, path] = Spec::POST_BODY;
    let fields = [method, scheme, host, path, Entry::fixed_len::<2>()];
    let mut wire = [0x21, 0].repeat(32);
    for piece in [b"x", b"y"] {
        frame::Payload::encode(frame::TYPE_DATA, piece, &mut wire).expect("DATA");
    }
    let mut held = Spec::echo(b"xy");
    held.head.fields = Some(&fields);
    held.head.wire = Some(&wire);
    let mut protocol = options::Config::default();
    protocol.ingress.event_capacity = 1;
    let (proof, errors) = Scenario::new("held DATA credit", [held, Spec::echo(b"other")])
        .linked(2)
        .diagnostics(protocol)
        .expect("competing streams");
    assert!(errors.is_empty(), "{errors:?}");
    let credit = &proof.facts.rows[0].credit;
    assert_eq!((credit.reservations, credit.unit_reservations), (2, 2));
    assert!(proof.is_immediate(0));
    assert!(proof.is_immediate(1));
}

#[test]
fn blocked_head_credit() {
    use common::h3::proof::Network;
    use dope_quic::conn::life::options::{Config, Options};
    use o3::base::time::Positive;
    use sark_core::{
        http::field::{Entry, Lower, Value},
        literal,
    };
    use sark_core::{
        life::{mode::Observed, session::Disabled},
        manifold::deadline::{Phase, config},
    };
    use sark_h3::qpack::encoder::Encoder;
    use std::cell::Cell;

    const UNI: u64 = 14;
    const BODY: &[u8] = b"after-progress";
    let [method, scheme, host, path] = Spec::POST_BODY;
    let field = Entry::new(
        literal!(Lower::try_bytes(b"x-held-credit")),
        literal!(Value::try_bytes(b"retained-until-encoder-progress")),
    );
    let fields = [
        method,
        scheme,
        host,
        path,
        Entry::fixed_len::<{ BODY.len() }>(),
        field,
        field,
    ];
    let mut encoder = Encoder::try_bounded(256, 8).expect("QPACK capacity");
    encoder.set_blocked(1);
    let mut block = Vec::new();
    encoder
        .encode(0, fields, &mut block)
        .expect("field section");
    assert_ne!(block[0], 0);
    assert!(encoder.take_wire().len() as u64 > UNI);
    let mut head = Vec::new();
    frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut head).expect("HEADERS");
    let credit = head.len() as u64;

    let mut request = Spec::echo(BODY);
    request.head.fields = Some(&fields);
    let mut scenario = Scenario::new("blocked HEADERS and final DATA", [request]).linked(1);
    scenario.config.protocol.qpack.decoder = options::Decode {
        table_bytes: 256,
        blocked_streams: 1,
    };
    let fault = Cell::new(None);
    let proof = scenario.try_run_with(
        |bind, tls, options, endpoint| {
            let mut server = Config::from(options);
            server.path.params = server
                .path
                .params
                .to_builder()
                .remote_bidi(credit)
                .stream_uni(UNI)
                .initial_data(credit + 2 * UNI)
                .try_build()
                .expect("QUIC receive windows");
            Network::plain(
                bind,
                tls,
                Options::try_from(server).expect("limits"),
                endpoint,
            )
        },
        Disabled,
        config::Config::new(Phase::Head, Positive::from_secs::<3>()),
        |cause| fault.set(Some(format!("{cause:?}"))),
        |probe| Ok(Observed::new(probe)),
        |result| result.expect("blocked request"),
    );
    assert_eq!(fault.take(), None);
    assert!(proof.is_immediate(0));
}
