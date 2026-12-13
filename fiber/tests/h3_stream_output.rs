pub mod common;

use common::h3::{
    apps::RESIDENT,
    proof::{CancelAction, Dispatch, Readiness, request::Spec},
    sessions::{self, Scenario},
};
use sark_core::deadline::control;
use sark_h3::conn::options::{Config, Egress};

#[test]
fn failed_inline_body() {
    use o3::buffer::{storage::BuildError, write::consume};
    use sark_h3::{conn, frame};
    use std::num::NonZero;

    let cause = BuildError::Build(consume::Error::new(NonZero::new(3).expect("fragment"), 1));
    let mut failed = Spec::new(b"/async/broken", b"");
    failed.expect.error = Some(frame::ErrorCode::Internal);
    let (proof, errors) = Scenario::new(
        "inline body failure",
        [failed, Spec::quick(Dispatch::AfterFailure)],
    )
    .diagnostics(Config::default())
    .expect("inline body failure");
    assert_eq!(errors, [format!("{:?}", conn::Error::Build(cause))]);
    assert_eq!(proof.stream.heads.get(), 0);
    assert_eq!(proof.facts.rows[0].reply.status_ok, None);
    assert!(proof.replies.bodies[0].is_empty());
    assert_eq!(proof.facts.commits(), 1);
    assert!(proof.facts.rows[1].order.commit.is_some());
    assert!(proof.cancel.followup);
}

#[test]
fn resident_body() {
    let mut request = Spec::new(b"/resident", b"").serves(RESIDENT);
    request.expect.field = Some((b"content-length", b"67294"));
    let base = Config::default();
    let mut slots = Config::default();
    slots.egress.write_capacity = 2;
    let mut wire = Config::default();
    wire.egress.wire_bytes = 65_536;
    wire.egress.resident_bytes = 262_144;
    for (config, expected) in [(base, RESIDENT.len()), (slots, 0), (wire, 0)] {
        let (proof, errors) = Scenario::new("resident response", [request])
            .diagnostics(config)
            .expect("resident response");
        assert!(errors.is_empty());
        assert_eq!(proof.stream.calls.get(), 1);
        assert_eq!(proof.facts.commits(), 1);
        assert_eq!(proof.facts.rows[0].response.body_bytes, expected);
    }
}

#[test]
fn direct_stream_fin() {
    let mut known = Spec::head(b"/count?n=18446744073709551615", b"");
    known.expect.field = Some((b"content-length", b"18446744073709551615"));
    Scenario::new(
        "direct-stream-fin",
        [
            Spec::new(b"/direct/stream", b"").serves(b"direct"),
            Spec::head(b"/direct/stream", b""),
            known,
        ],
    )
    .run()
    .expect("H3 scenario")
    .stream_count(2, 2);
}

#[test]
fn stream_quota_isolation() {
    let direct = Spec::new(b"/direct/stream", b"").serves(b"direct");
    let proof = Scenario::new(
        "independent-stream-quotas",
        [
            Spec::new(b"/async/stream/park", b"held"),
            direct,
            direct.after(Dispatch::AfterCancellation),
            Spec::new(b"/async/stream/ok", b"")
                .serves(b"")
                .after(Dispatch::AfterCancellation),
        ],
    )
    .tasks(2)
    .cancel(
        CancelAction::RequestCancelled,
        Readiness::StreamPending,
        false,
    )
    .run()
    .expect("H3 scenario");
    let rows = &proof.facts.rows;
    let first = rows
        .iter()
        .filter_map(|row| row.order.retired)
        .min()
        .expect("retirement");
    let admitted = rows
        .iter()
        .filter_map(|row| row.order.task)
        .filter(|order| *order < first);
    assert_eq!(admitted.count(), 2);
}

#[test]
fn cancelled_qpack_group() {
    let (proof, errors) = Scenario::pending_head(
        Some(CancelAction::QpackLateInsert),
        true,
        3,
        usize::MAX,
        usize::MAX,
    )
    .expect("deferred QPACK group");
    assert!(errors.is_empty(), "{errors:?}");
    assert!(proof.is_cancelled() && proof.cancel.followup);
    assert_eq!(proof.cancel.feedback, Some(1));
    assert_eq!(proof.stream.heads.get(), 2);
    assert_eq!(proof.facts.rows[0].reply.status_ok, None);
    assert!(proof.replies.bodies[0].is_empty());
    let [stopped, blocker, reused] = proof.facts.rows.as_slice() else {
        unreachable!("requests")
    };
    assert!(stopped.order.commit.is_none());
    assert_eq!(stopped.response.ownership.copies, 0);
    assert_eq!(blocker.response.linked.logical, 0);
    assert_ne!(reused.response.linked.logical, 0);
    assert!(blocker.order.task.is_some());
    let retired = stopped.order.retired.expect("stopped retirement");
    let admitted = reused.order.task.expect("reused admission");
    assert!(retired < admitted, "retirement before fresh admission");
    assert!(
        admitted < blocker.order.retired.expect("blocker retirement"),
        "blocker remains resident"
    );
    assert_eq!(proof.replies.bodies[2], b"q");
}

#[test]
fn fin_pressure() -> Result<(), String> {
    for (path, slots, read) in [
        (b"/async/stream/terminal".as_slice(), 2, (6, 0)),
        (b"/async/stream/eof", 3, (7, 1)),
    ] {
        let mut request = Spec::new(path, &[b'x'; 697]).serves(&[b'x'; 2091]);
        request.read_after_polls = Some(read);
        let (proof, errors) = sessions::qpack(
            Scenario::new("stream-fin-pressure", [request]),
            Egress {
                write_capacity: slots,
                ..Default::default()
            },
            "stream FIN",
            control::Disabled,
        )?;
        assert!(errors.is_empty());
        assert_eq!(proof.requests[0].read_after_polls, Some((0, 0)));
        proof.stream_count(read.0, 1);
        assert_eq!(proof.facts.rows[0].response.ownership.chunks, 3);
    }
    Ok(())
}

#[test]
fn date_follows_route() {
    let get = |path, date| {
        let mut request = Spec::new(path, b"").serves(b"ok");
        request.head.method = b"GET";
        request.expect.date = Some(date);
        request
    };
    let mut missing = Spec::new(b"/absent", b"").response(b"404", b"");
    missing.expect.date = Some(true);
    Scenario::new(
        "date-follows-route",
        [
            get(b"/pipeline", true),
            get(b"/lean", false),
            get(b"/no-date", false),
            missing,
        ],
    )
    .run()
    .expect("H3 scenario");
}
