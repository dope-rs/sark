use dope_test::harness::server::Pair;
pub mod common;

use sark_core::manifold::stream::Boundary;
use sark_h2::frame::numbers::ErrorCode;
use std::ops::ControlFlow;

use crate::common::body::{Configure, LIMITS, PROBE, Peer};

#[test]
fn rejects_second_owner() {
    let mut server = LIMITS;
    server.max_request_body_chunks = 1;
    server.max_connection_body_chunks = 2;
    server
        .try_serve(
            Pair::bind().expect("H2 body-credit harness"),
            |client, socket| {
                let stream = client
                    .try_request(b"/too-many-owners", b"2", Boundary::More)
                    .expect("start bounded request");
                client
                    .try_send_all(stream, b"a", false)
                    .expect("H2 request DATA");
                client
                    .control()
                    .ping(PROBE)
                    .expect("queue first-owner probe");
                client.try_flush(socket).expect("H2 peer flush");
                client.try_ping(socket).expect("H2 peer progress");

                client
                    .try_send_all(stream, b"b", true)
                    .expect("H2 request DATA");
                client.try_flush(socket).expect("H2 peer flush");
                assert_eq!(
                    client.try_reset(socket, stream).expect("H2 peer reset"),
                    ErrorCode::EnhanceYourCalm,
                );
            },
            |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
            |server| server.expect("H2 server reclamation"),
        )
        .expect("body-credit E2E")
        .expect("H2 peer setup");
}

#[test]
fn reset_returns_credit() {
    let mut server = LIMITS;
    server.max_request_body_chunks = 2;
    server.max_connection_body_chunks = 1;
    server
        .try_serve(
            Pair::bind().expect("H2 body-credit harness"),
            |client, socket| {
                let old = client
                    .try_request(b"/abandoned", b"2", Boundary::More)
                    .expect("start abandoned request");
                client
                    .try_send_all(old, b"a", false)
                    .expect("H2 request DATA");
                client
                    .control()
                    .ping(PROBE)
                    .expect("queue retained-owner probe");
                client.try_flush(socket).expect("H2 peer flush");
                client.try_ping(socket).expect("H2 peer progress");

                let key = client
                    .status()
                    .streams()
                    .get(old)
                    .map(|(key, _)| key)
                    .expect("active request stream");
                client
                    .streams()
                    .try_cancel(key, ErrorCode::Cancel)
                    .expect("reset retained request");
                client.control().ping(PROBE).expect("queue reset probe");
                client.try_flush(socket).expect("H2 peer flush");
                client.try_ping(socket).expect("H2 peer progress");

                let next = client
                    .try_request(b"/replacement", b"1", Boundary::More)
                    .expect("start replacement request");
                client
                    .try_send_all(next, b"b", true)
                    .expect("H2 request DATA");
                client.try_flush(socket).expect("H2 peer flush");
                assert_eq!(
                    client.try_read(socket, next).expect("H2 response body"),
                    b"b"
                );
            },
            |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
            |server| server.expect("H2 server reclamation"),
        )
        .expect("body-credit E2E")
        .expect("H2 peer setup");
}

#[test]
fn rejects_atomically() {
    let mut server = LIMITS;
    server.max_request_body_chunks = 2;
    server.max_connection_body_chunks = 1;
    server
        .try_serve(
            Pair::bind().expect("H2 body-credit harness"),
            |client, socket| {
                let owner = client
                    .try_request(b"/owner", b"1", Boundary::More)
                    .expect("start owner request");
                client
                    .try_send_all(owner, b"a", false)
                    .expect("H2 request DATA");
                client.control().ping(PROBE).expect("queue owner probe");
                client.try_flush(socket).expect("H2 peer flush");
                client.try_ping(socket).expect("H2 peer progress");

                let rejected = client
                    .try_request(b"/rejected", b"1", Boundary::More)
                    .expect("start competing request");
                client
                    .try_send_all(rejected, b"x", true)
                    .expect("H2 request DATA");
                client.try_flush(socket).expect("H2 peer flush");
                assert_eq!(
                    client.try_reset(socket, rejected).expect("H2 peer reset"),
                    ErrorCode::EnhanceYourCalm,
                );

                assert_eq!(
                    client
                        .streams()
                        .try_send(owner, b"", Boundary::End)
                        .expect("owner stream remains writable after peer rejection"),
                    ControlFlow::Continue(0),
                );
                client.try_flush(socket).expect("H2 peer flush");
                assert_eq!(
                    client.try_read(socket, owner).expect("H2 response body"),
                    b"a"
                );
            },
            |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
            |server| server.expect("H2 server reclamation"),
        )
        .expect("body-credit E2E")
        .expect("H2 peer setup");
}

#[test]
fn empty_fin_uses_no_credit() {
    let mut server = LIMITS;
    server.max_request_body_chunks = 0;
    server.max_connection_body_chunks = 0;
    server
        .try_serve(
            Pair::bind().expect("H2 body-credit harness"),
            |client, socket| {
                let stream = client
                    .try_request(b"/empty", b"0", Boundary::More)
                    .expect("start empty request");
                assert_eq!(
                    client
                        .streams()
                        .try_send(stream, b"", Boundary::End)
                        .expect("empty FIN fits zero chunk credit"),
                    ControlFlow::Continue(0),
                );
                client.try_flush(socket).expect("H2 peer flush");
                assert!(
                    client
                        .try_read(socket, stream)
                        .expect("H2 response body")
                        .is_empty()
                );
            },
            |native| assert!(matches!(&native, Ok(Ok(Ok(())))), "{native:?}"),
            |server| server.expect("H2 server reclamation"),
        )
        .expect("body-credit E2E")
        .expect("H2 peer setup");
}
