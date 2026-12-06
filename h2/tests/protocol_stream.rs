use sark_core::manifold::stream::Boundary;
use sark_h2::{
    stream,
    stream::{Error, Id, Lifecycle},
};

#[test]
fn stream_id_classification() {
    let conn = Id::new(0).expect("connection ID");
    assert_eq!(conn, Id::CONNECTION);
    assert!(conn.is_zero());
    assert!(!conn.is_client());
    assert!(!conn.is_server());
    for (raw, client) in [(1, true), (2, false), (3, true), (4, false)] {
        let id = Id::new(raw).expect("stream ID");
        assert!(!id.is_zero());
        assert_eq!((id.is_client(), id.is_server()), (client, !client), "{raw}");
    }
}

#[test]
fn stream_transitions() {
    use stream::{
        Event::{Data, Headers},
        Side::{Local, Remote},
        State::{
            Closed, HalfClosedLocal, HalfClosedRemote, Idle, Open, ReservedLocal, ReservedRemote,
        },
    };
    let headers = Headers {
        boundary: Boundary::More,
    };
    let fin_head = Headers {
        boundary: Boundary::End,
    };
    let data = Data {
        boundary: Boundary::More,
    };
    let fin_data = Data {
        boundary: Boundary::End,
    };
    for (local, remote, event, sent, received) in [
        (Idle, Idle, headers, Open, Open),
        (Idle, Idle, fin_head, HalfClosedLocal, HalfClosedRemote),
        (Open, Open, fin_data, HalfClosedLocal, HalfClosedRemote),
        (Open, Open, fin_head, HalfClosedLocal, HalfClosedRemote),
        (Open, Open, data, Open, Open),
        (HalfClosedRemote, HalfClosedLocal, fin_data, Closed, Closed),
        (HalfClosedRemote, HalfClosedLocal, fin_head, Closed, Closed),
        (
            ReservedLocal,
            ReservedRemote,
            headers,
            HalfClosedRemote,
            HalfClosedLocal,
        ),
        (ReservedLocal, ReservedRemote, fin_head, Closed, Closed),
    ] {
        assert_eq!(
            (local.send(event), remote.recv(event)),
            (Ok(sent), Ok(received)),
            "{local:?} / {remote:?} {event:?}"
        );
    }

    for (local, remote, event, closed) in [
        (Idle, Idle, data, false),
        (ReservedRemote, ReservedLocal, headers, false),
        (HalfClosedLocal, HalfClosedRemote, data, true),
        (Closed, Closed, headers, true),
    ] {
        for (state, side, next) in [
            (local, Local, local.send(event)),
            (remote, Remote, remote.recv(event)),
        ] {
            let error = if closed {
                Error::StreamClosed { state, side, event }
            } else {
                Error::Protocol { state, side, event }
            };
            assert_eq!(next, Err(error));
        }
    }
}

#[test]
fn reserved_lifecycle() {
    assert_eq!(Lifecycle::reserved().state, stream::State::ReservedRemote);
}
