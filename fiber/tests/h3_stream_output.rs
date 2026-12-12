pub mod common;

use common::h3::{
    apps::RESIDENT,
    proof::{CancelAction, Dispatch, Readiness, request::Spec},
    sessions::{self, Scenario},
};
use sark_core::{deadline::control, life::Event};
use sark_h3::conn::options::{Config, Egress};

#[test]
fn resident_body() {
    let mut request = Spec::new(b"/resident", b"").serves(RESIDENT);
    request.expect.field = Some((b"content-length", b"4097"));
    for (writes, expected) in [(1024, RESIDENT.len()), (2, 0)] {
        let mut config = Config::default();
        config.egress.write_capacity = writes;
        let (proof, errors) = Scenario::new("resident response", [request])
            .diagnostics(config)
            .expect("resident response");
        assert!(errors.is_empty());
        assert!(proof.trace.events.iter().any(|event| {
            matches!(event, Event::ResponseCommitted { body_bytes, .. } if *body_bytes == expected)
        }));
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
    fin_pressure(b"/async/stream/terminal", 2, (6, 0)).expect("terminal chunk");
}

#[test]
fn standalone_fin_pressure() {
    fin_pressure(b"/async/stream/eof", 3, (7, 1)).expect("standalone FIN");
}

fn fin_pressure(path: &[u8], capacity: usize, read: (usize, usize)) -> Result<(), String> {
    use sark_http::owner::{Change, cause::Acquire};

    let mut request = Spec::new(path, &[b'x'; 697]).serves(&[b'x'; 2091]);
    request.read_after_polls = Some(read);
    let (proof, errors) = sessions::qpack(
        Scenario::new("stream-fin-pressure", [request]),
        Egress {
            write_capacity: capacity,
            ..Default::default()
        },
        "stream FIN",
        control::Disabled,
    )?;
    assert!(errors.is_empty());
    assert_eq!(proof.requests[0].read_after_polls, Some((0, 0)));
    proof.stream_count(read.0, 1);
    let admitted = proof.trace.events.iter().filter(|event| {
        matches!(event, Event::ResponseOwnership(effect)
            if effect.change() == Change::StagingAcquired(Acquire::StreamChunk))
    });
    assert_eq!(admitted.count(), 3);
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
