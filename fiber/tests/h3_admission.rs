pub mod common;

use common::h3::{
    proof::{CancelAction, Dispatch, Proof, RAW_INPUT, Readiness, request::Spec},
    sessions::Scenario,
};
use o3::buffer::hold;
use sark_core::life::{Event, Outcome, audit::Capability};
use sark_h3::{conn::options, frame};
use sark_http::owner::{Change, cause::Staging};

const TASK: [&str; 7] = ["open", "head", "input", "task", "commit", "done", "retire"];

fn steps(proof: &Proof<'_>, stream: u64) -> Vec<&'static str> {
    proof
        .trace
        .events
        .iter()
        .filter_map(|event| {
            let (id, step) = match event {
                Event::ExchangeOpened(id) => (id, "open"),
                Event::HeadAdmitted(id) => (id, "head"),
                Event::InputFinished(id) => (id, "input"),
                Event::TaskAdmitted(id) => (id, "task"),
                Event::ResponseCommitted { exchange, .. } => (exchange, "commit"),
                Event::Terminal { exchange, outcome } => (
                    exchange,
                    match outcome {
                        Outcome::Completed => "done",
                        Outcome::Cancelled => "cancelled",
                        Outcome::Rejected => "rejected",
                    },
                ),
                Event::ExchangeRetired(id) => (id, "retire"),
                _ => return None,
            };
            (id.stream().get() == stream).then_some(step)
        })
        .collect()
}

#[test]
fn sync_pressure_refused() {
    let mut request = Spec::new(b"/body", &[b'w'; 64]);
    request.dispatch = Dispatch::Established;
    request.expect.error = Some(frame::ErrorCode::ExcessiveLoad);
    let (proof, errors) = Scenario::new("sync-response-egress-pressure", [request])
        .throttle(2, 64, usize::MAX)
        .expect("H3 scenario");
    assert_eq!(
        errors,
        ["QueueRegular { queued: 0, additional: 2, limit: 1 }"]
    );
    assert_eq!(
        steps(&proof, 0),
        ["open", "head", "input", "rejected", "retire"]
    );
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
    assert_eq!(steps(&proof, 0), TASK);
    assert_eq!(steps(&proof, 4), ["open", "rejected", "retire"]);
    assert_eq!(steps(&proof, 8), TASK);
}

#[test]
fn stop_before_task() {
    let proof = Scenario::new(
        "stop-sending-in-request-flight",
        [Spec::new(b"/async/raw", RAW_INPUT)],
    )
    .cancel(CancelAction::StopSending, Readiness::Sent, true)
    .run()
    .expect("H3 scenario");
    assert_eq!(
        steps(&proof, 0),
        ["open", "head", "input", "cancelled", "retire"]
    );
    assert_eq!(steps(&proof, 4), TASK);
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
    assert_eq!(
        steps(&proof, 0),
        ["open", "head", "input", "commit", "done", "retire"]
    );
    let mut staged = hold::Charge::default();
    let owned: Vec<_> = proof
        .trace
        .events
        .iter()
        .filter_map(|event| match event {
            Event::ResponseCommitted {
                exchange,
                charge,
                linked,
                ..
            } if exchange.stream().get() == 0 => {
                staged = *charge;
                Some(if linked.is_empty() {
                    "unlinked"
                } else {
                    "commit"
                })
            }
            Event::Terminal { exchange, .. } if exchange.stream().get() == 0 => Some("done"),
            Event::ExchangeRetired(id) if id.stream().get() == 0 => Some("retire"),
            Event::ResponseOwnership(effect) if effect.key().stream().get() == 0 => Some(
                if effect.change() == Change::StagingReleased(Staging::PeerRetired)
                    && effect.charge() == staged
                {
                    "released"
                } else {
                    "other"
                },
            ),
            _ => None,
        })
        .collect();
    assert_eq!(owned, ["commit", "done", "retire", "released"]);
    assert!(!proof.trace.audits.is_empty());
    proof
        .trace
        .owners(
            Capability::REQUEST_BOOK_ENTRIES
                .union(Capability::REQUEST_OWNERS)
                .union(Capability::H3_RESPONSE_OWNER_BYTES),
        )
        .expect("owners retired");
    assert_eq!(steps(&proof, 4), TASK);
}

#[test]
fn reset_opens_nothing() {
    let proof = Scenario::new(
        "reset-in-request-flight",
        [Spec::new(b"/async/raw", RAW_INPUT)],
    )
    .cancel(CancelAction::RequestCancelled, Readiness::Sent, true)
    .run()
    .expect("H3 scenario");
    assert_eq!(steps(&proof, 0), [""; 0]);
    assert_eq!(steps(&proof, 4), TASK);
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
    for stream in [0, 4] {
        assert_eq!(
            steps(&proof, stream),
            ["open", "head", "input", "commit", "done", "retire"]
        );
    }
}
