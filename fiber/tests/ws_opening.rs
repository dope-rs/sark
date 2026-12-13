pub mod common;

use common::h1::ws::{
    Failure,
    bytes::{Opening as _, Payload as _},
    opening::Authorized,
    peer::{ACCEPTED, BAD_KEY, BAD_PATH, Peer},
};
use sark_ws::server;

#[test]
fn rejection_cause_once() -> Result<(), Failure> {
    let (openings, messages, failures, probe) = Authorized::try_serve(None, |bind| {
        for (request, response) in [
            (BAD_KEY.to_vec(), server::Response::REJECTION),
            (
                b"Origin: https://other.test\r\n".with_headers(),
                server::Response::FORBIDDEN,
            ),
            (
                b"Origin: x\r\nOrigin: y\r\n".with_headers(),
                server::Response::REJECTION,
            ),
            (
                b"Cookie: x\r\nCookie: y\r\n".with_headers(),
                server::Response::REJECTION,
            ),
        ] {
            let mut peer = Peer::try_new(bind)?;
            peer.try_send(&request)?;
            peer.try_bytes(response)?;
            peer.try_eof()?;
        }
        let mut peer = Peer::try_new(bind)?;
        peer.try_send(BAD_PATH)?;
        peer.try_status(b"HTTP/1.1 404")?;
        Ok(())
    })?;
    assert_eq!((openings, messages, probe.inputs), (1, 0, 0));
    assert!(matches!(failures.as_slice(), [server::Error::Forbidden]));
    assert_eq!(
        probe.diagnostics,
        [
            "Upgrade(Key(Length { actual: 3 }))",
            "Upgrade(Duplicate(Origin))",
            "Upgrade(Duplicate(Cookie))",
        ]
    );
    Ok(())
}

#[test]
fn opening_policy() -> Result<(), Failure> {
    let (openings, messages, failures, probe) =
        Authorized::try_serve(Some((b"https://allowed.test", b"session=good")), |bind| {
            for (fields, allowed) in [
                (
                    b"Origin: https://allowed.test\r\nCookie: session=good\r\n".as_slice(),
                    true,
                ),
                (
                    b"Origin: https://other.test\r\nCookie: session=good\r\n",
                    false,
                ),
                (
                    b"Origin: https://allowed.test\r\nCookie: session=bad\r\n",
                    false,
                ),
            ] {
                let mut peer = Peer::try_new(bind)?;
                let mut request = fields.with_headers();
                request.extend(b"tail".try_masked(0x2, true)?);
                peer.try_send(&request)?;
                peer.try_bytes(if allowed {
                    ACCEPTED
                } else {
                    server::Response::FORBIDDEN
                })?;
                peer.try_eof()?;
            }
            Ok(())
        })?;
    assert_eq!((openings, messages, probe.inputs), (3, 1, 1));
    assert!(matches!(
        failures.as_slice(),
        [server::Error::Forbidden, server::Error::Forbidden]
    ));
    assert!(probe.diagnostics.is_empty(), "{:?}", probe.diagnostics);
    Ok(())
}
