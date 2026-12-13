use sark_core::manifold::stream::Boundary;
use sark_h2::frame::numbers::ErrorCode;
use std::ops::ControlFlow;

use crate::common::body::{self, Echo, LIMITS, PROBE, Peer};

#[test]
fn chunk_credit() -> Result<(), body::ReadError> {
    enum Case {
        Second,
        Cancel,
        Compete,
        Empty,
    }
    for (case, req, conn, path, len) in [
        (Case::Second, 1, 2, b"/too-many-owners".as_slice(), b"2"),
        (Case::Cancel, 2, 1, b"/abandoned", b"2"),
        (Case::Compete, 2, 1, b"/owner", b"1"),
        (Case::Empty, 0, 0, b"/empty", b"0"),
    ] {
        let mut server = LIMITS;
        server.max_request_body_chunks = req;
        server.max_connection_body_chunks = conn;
        Echo.try_serve(server, |client, socket| {
            let owner = client
                .try_request(path, len, Boundary::More)
                .expect("request");
            if !matches!(case, Case::Empty) {
                client
                    .try_send_all(owner, b"a", false)
                    .expect("first owner");
                client.ping(PROBE).expect("owner probe");
                client.try_flush(socket).expect("flush");
                client.try_ping(socket).expect("owner accepted");
            }
            match case {
                Case::Cancel => {
                    let (key, _) = client.state().streams().get(owner).expect("live owner");
                    client
                        .egress()
                        .try_cancel(key, ErrorCode::Cancel)
                        .expect("reset");
                    client.ping(PROBE).expect("reset probe");
                    client.try_flush(socket).expect("flush");
                    client.try_ping(socket).expect("credit returned");
                    let next = client
                        .try_request(b"/replacement", b"1", Boundary::More)
                        .expect("replacement");
                    client
                        .try_send_all(next, b"b", true)
                        .expect("replacement body");
                    client.try_flush(socket).expect("flush");
                    assert_eq!(client.try_read(socket, next).expect("echo"), b"b");
                    return;
                }
                Case::Second | Case::Compete => {
                    let (rejected, data) = if matches!(case, Case::Second) {
                        (owner, b"b")
                    } else {
                        let other = client
                            .try_request(b"/rejected", b"1", Boundary::More)
                            .expect("competing request");
                        (other, b"x")
                    };
                    client
                        .try_send_all(rejected, data, true)
                        .expect("final DATA");
                    client.try_flush(socket).expect("flush");
                    assert_eq!(
                        client.try_reset(socket, rejected).expect("reset"),
                        ErrorCode::EnhanceYourCalm
                    );
                    if matches!(case, Case::Second) {
                        return;
                    }
                }
                Case::Empty => {}
            }
            assert_eq!(
                client
                    .egress()
                    .try_send(owner, b"", Boundary::End)
                    .expect("empty FIN"),
                ControlFlow::Continue(0),
            );
            client.try_flush(socket).expect("flush");
            let expected = if matches!(case, Case::Empty) {
                b"".as_slice()
            } else {
                b"a"
            };
            assert_eq!(client.try_read(socket, owner).expect("echo"), expected);
        })?;
    }
    Ok(())
}
