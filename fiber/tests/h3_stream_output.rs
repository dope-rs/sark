pub mod common;

use common::h3::{
    proof::{CancelAction, Dispatch, Readiness, request::Spec},
    sessions::{self, Scenario},
};
use sark_core::life::Event;
use sark_h3::{conn::options::Egress, manifold::server::deadline};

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
    let admitted = proof
        .trace
        .events
        .iter()
        .take_while(|event| !matches!(event, Event::ExchangeRetired(_)))
        .filter(|event| matches!(event, Event::TaskAdmitted(_)));
    assert_eq!(admitted.count(), 2);
}

#[test]
fn terminal_chunk_pressure() {
    use sark_http::owner::{Change, cause::Acquire};

    let mut request = Spec::new(b"/async/stream/terminal", &[b'x'; 697]).serves(&[b'x'; 2091]);
    request.read_after_polls = Some(6);
    let (proof, errors) = sessions::qpack(
        Scenario::new("terminal-chunk-pressure", [request]),
        Egress {
            write_capacity: 2,
            ..Default::default()
        },
        "terminal chunk",
        deadline::Disabled,
    )
    .expect("H3 scenario");
    assert!(errors.is_empty());
    assert_eq!(proof.requests[0].read_after_polls, Some(0));
    proof.stream_count(6, 1);
    let admitted = proof.trace.events.iter().filter(|event| {
        matches!(event, Event::ResponseOwnership(effect)
            if effect.change() == Change::StagingAcquired(Acquire::StreamChunk))
    });
    assert_eq!(admitted.count(), 3);
}
