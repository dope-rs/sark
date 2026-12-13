use std::convert::Infallible;
pub mod common;

use std::{net::Shutdown, time::Duration};

use common::{
    h1::retained,
    route::chunked::{
        apps::ChunkedDispatch,
        peer::{Error, Peer},
        wire::{LARGE_BODY_LEN, Request, UPLOAD},
    },
    server::{MAX_CONNECTIONS, Plan},
};
use dope::core::io::socket::option::Buffer;
use dope_test::harness::{peer, server::Pair};

#[test]
fn chunked_body_contracts() {
    #[derive(Debug)]
    enum Case {
        Empty,
        Waits,
        QueryFirst,
        DiscardClose,
        DrainResponse,
        SplitPipeline,
        DiscardPipeline,
        InvalidAtomic,
        InvalidAfter,
        ClosePipeline,
        MixedPipeline,
        FixedDiscard,
        BodyWakes,
        JsonFailure,
        JsonInput,
        WireRelease,
    }
    use Case::*;

    for case in [
        Empty,
        Waits,
        QueryFirst,
        DiscardClose,
        DrainResponse,
        SplitPipeline,
        DiscardPipeline,
        InvalidAtomic,
        InvalidAfter,
        ClosePipeline,
        MixedPipeline,
        FixedDiscard,
        BodyWakes,
        JsonFailure,
        JsonInput,
        WireRelease,
    ] {
        let pair = Pair::bind().expect("listener");
        let plan = Plan::new(pair.addr(), Duration::from_secs(10));
        let plan = if matches!(case, DrainResponse | MixedPipeline) {
            plan.with_buffers(Buffer::try_from(16 * 1024_usize).expect("bounded socket buffers"))
        } else {
            plan
        }
        .build();
        pair.run(
            |context, listener| {
                let failures = &Default::default();
                let reports = Plan::try_plain::<ChunkedDispatch, _>(
                    plan.with_bound(listener),
                    context,
                    retained::State(failures),
                    sark_fiber::Config::new(MAX_CONNECTIONS),
                ).expect("server execution");
                reports.events().expect("retirement");
                let failures = failures.take();
                assert!(failures.is_empty(), "{case:?} retention {failures:?}");
                Ok::<(), Infallible>(())
            },
            |bind| -> Result<(), Error> {
                match case {
                    Empty => {
            let mut peer = Peer::try_connect(bind)?;
            peer.socket.write_all(b"GET /ping HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n")?;
            assert_eq!(peer.try_response()?.0, 100);
            peer.socket.write_all(b"0\r\nX-Note: ok\r\n\r\nGET /ping HTTP/1.1\r\nHost: local\r\n\r\n")?;
            peer.try_ok(b"pong")?;
            peer.try_ok(b"pong")?;

            peer.socket.write_all(b"HEAD /async/discard HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n")?;
            assert_eq!(peer.try_response()?.0, 100);
            peer.socket.write_all(b"0\r\n\r\n")?;
            let mut head = Vec::new();
            peer.socket.read_to_end(&mut head)?;
            assert!(head.starts_with(b"HTTP/1.1 200 "));
            assert_eq!(head.windows(4).position(|end| end == b"\r\n\r\n"), head.len().checked_sub(4));

            let mut peer = Peer::try_connect(bind)?;
            assert_eq!(peer.try_exchange(b"GET /ping HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")?, (200, b"pong".to_vec()));
            peer.socket.write_all(b"GET /ping HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n")?;
            assert_eq!(peer.try_response()?.0, 100);
            peer.socket.write_all(b"1\r\nx\r\n0\r\n\r\n")?;
            assert_eq!(peer.try_response()?.0, 400);
            assert!(matches!(peer.try_response(), Err(Error::Closed { buffered: 0 })));
                        Ok(())
                    }
                    Case::Waits => {
                        for (head, body, expected) in [
                            (b"POST /public/expect?offset=1&offset=2 HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n".as_slice(), b"body".as_slice(), b"ody".as_slice()),
                            (b"POST /expect HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n", b"4\r\nbody\r\n0\r\n\r\n", b"body"),
                        ] {
                            let mut peer = Peer::try_connect(bind)?;
                            assert_eq!(peer.try_exchange(head)?, (100, Vec::new()));
                            peer.socket.write_all(body)?;
                            peer.try_ok(expected)?;
                        }
                        let mut ready = Peer::try_connect(bind)?;
                        ready.socket.write_all(
                                b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\nPOST /expect HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\nExpect: 100-cont",
                            )?;
                        ready.try_ok(b"pong")?;
                        ready
                            .socket
                            .write_all(b"inue\r\n\r\nbodyGET /ping HTTP/1.1\r\nHost: local\r\n\r\n")?;
                        ready.try_ok(b"body")?;
                        ready.try_ok(b"pong")?;

                        let mut bad = Peer::try_connect(bind)?;
                        bad.socket.write_all(
                                b"POST /expect HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\nExpect: fancy\r\n\r\n",
                            )?;
                        assert_eq!(bad.try_response()?.0, 400);
                        Ok(())
                    }
                    Case::QueryFirst => {
                        for (offset, framing, status) in [
                            ("x", "Transfer-Encoding: chunked\r\n\r\n", 400),
                            ("x", "Transfer-Encoding: chunked\r\n\r\n100001\r\n", 400),
                            ("1", "Transfer-Encoding: chunked\r\n\r\n100001\r\n", 413),
                            ("x", "Content-Length: 1048577\r\n\r\n", 413),
                        ] {
                            let mut peer = Peer::try_connect(bind)?;
                            let wire =
                                format!("POST /expect?offset={offset} HTTP/1.1\r\nHost: local\r\n{framing}");
                            assert_eq!(peer.try_exchange(wire.as_bytes())?, (status, Vec::new()));
                            assert!(matches!(
                                peer.try_response(),
                                Err(Error::Closed { buffered: 0 })
                            ));
                        }
                        Ok(())
                    }
                    Case::DiscardClose => {
                        for complete in [true, false] {
                            let mut peer = Peer::try_connect(bind)?;
                            peer.socket.write_wait(Some(Duration::from_secs(5)))?;
                            peer.socket
                                .write_all(&Request::new("/discard").close_head(UPLOAD.len()))?;
                            peer.try_ok(UPLOAD.len().to_string().as_bytes())?;
                            peer.socket.read_wait(Some(Duration::from_millis(25)))?;
                            assert_eq!(peer.socket.read(&mut [0; 1]), Err(peer::Error::TimedOut));
                            peer.socket.read_wait(Some(Duration::from_secs(5)))?;
                            if complete {
                                peer.socket.write_all(UPLOAD)?;
                            } else {
                                peer.socket.write_all(&UPLOAD[..8192])?;
                                peer.socket.shutdown(Shutdown::Write)?;
                            }
                            peer.try_closed()?;
                        }
                        Ok(())
                    }
                    Case::DrainResponse => {
                        let mut peer = Peer::try_bounded(bind)?;
                        peer.socket.write_wait(Some(Duration::from_secs(5)))?;
                        peer.socket
                            .write_all(&Request::new("/discard/large").close_head(LARGE_BODY_LEN))?;
                        for chunk in UPLOAD[..LARGE_BODY_LEN].chunks(16 * 1024) {
                            peer.socket.write_all(chunk)?;
                        }
                        let (status, body) = peer.try_response()?;
                        assert_eq!(status, 200);
                        assert_eq!(body.len(), LARGE_BODY_LEN);
                        assert!(body.iter().all(|&byte| byte == b'x'));
                        peer.try_closed()
                    }
                    Case::SplitPipeline => {
                        let mut peer = Peer::try_connect(bind)?;
                        let request = Request::new("/sync").chunked(&[b"abc", b"defg"], true);
                        let end = request
                            .windows(4)
                            .position(|bytes| bytes == b"\r\n\r\n")
                            .expect("request head terminator")
                            + 4;
                        peer.socket.write_all(&request[..end])?;
                        for byte in &request[end..request.len() - 1] {
                            peer.socket.write_all(&[*byte])?;
                        }
                        let mut tail = vec![request[request.len() - 1]];
                        tail.extend_from_slice(b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n");
                        peer.socket.write_all(&tail)?;

                        peer.try_ok(b"abcdefg")?;
                        peer.try_ok(b"pong")
                    }
                    Case::DiscardPipeline => {
                        let mut peer = Peer::try_connect(bind)?;
                        let mut request = Request::new("/discard").chunked(&[b"abc", b"defg"], true);
                        request.extend_from_slice(b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n");
                        peer.socket.write_all(&request)?;

                        peer.try_ok(b"7")?;
                        peer.try_ok(b"pong")
                    }
                    Case::InvalidAtomic => {
                        let mut bad = Peer::try_connect(bind)?;
                        bad.socket.write_all(
                                b"POST /expect HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n",
                            )?;
                        assert_eq!(bad.try_response()?.0, 100);
                        bad.socket.write_all(b"3\r\nabcX\n0\r\n\r\n")?;
                        assert_eq!(bad.try_response()?.0, 400);
                        bad.try_closed()?;

                        let mut large = Peer::try_connect(bind)?;
                        large
                            .socket
                            .write_all(&Request::new("/limited").chunked(&[b"123456"], false))?;
                        assert_eq!(large.try_response()?.0, 413);
                        large.try_closed()
                    }
                    Case::InvalidAfter => {
                        let mut peer = Peer::try_connect(bind)?;
                        peer.socket.write_all(
                                b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\nPOST /discard HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcX\n0\r\n\r\n",
                            )?;
                        peer.try_ok(b"pong")?;
                        assert_eq!(peer.try_response()?.0, 400);
                        peer.try_closed()
                    }
                    Case::ClosePipeline => {
                        let mut peer = Peer::try_connect(bind)?;
                        peer.socket.write_all(
                                b"GET /ping HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\nGET /ping HTTP/1.1\r\nHost: local\r\n\r\n",
                            )?;
                        peer.try_ok(b"pong")?;
                        peer.try_closed()
                    }
                    Case::MixedPipeline => {
                        let mut peer = Peer::try_bounded(bind)?;
                        let ping = b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n";
                        let body: Vec<_> = (0..=8 * 1024_u32).flat_map(u32::to_be_bytes).collect();
                        let mut requests = ping.to_vec();
                        requests.extend_from_slice(&Request::new("/async/discard").fixed(b"x"));
                        requests.extend_from_slice(&Request::new("/discard").fixed(b"abcd"));
                        requests.extend_from_slice(
                            &Request::new("/discard").chunked(&[b"abc", b"defg"], false),
                        );
                        requests.extend_from_slice(&Request::new("/async/discard").chunked(&[b"x"], false));
                        requests.extend_from_slice(&Request::new("/async/contiguous").fixed(&body));
                        requests.extend_from_slice(ping);
                        peer.socket.write_all(&requests)?;

                        for expected in [b"pong".as_slice(), b"1", b"4", b"7", b"1", &body, b"pong"] {
                            peer.try_ok(expected)?;
                        }
                        assert!(peer.buffered.is_empty());
                        Ok(())
                    }
                    Case::FixedDiscard => {
                        let mut peer = Peer::try_connect(bind)?;
                        peer.socket.write_wait(Some(Duration::from_secs(5)))?;
                        peer.socket
                            .write_all(&Request::new("/async/discard").close_head(UPLOAD.len()))?;
                        peer.socket.write_all(UPLOAD)?;
                        peer.try_ok(UPLOAD.len().to_string().as_bytes())?;
                        peer.try_closed()
                    }
                    Case::BodyWakes => {
                        let mut peer = Peer::try_connect(bind)?;
                        let mut requests =
                            Request::new("/async/segments").chunked(&[b"one-", b"two-", b"three"], false);
                        requests.extend_from_slice(
                            &Request::new("/async/contiguous").chunked(&[b"owner-", b"backed"], false),
                        );
                        requests.extend_from_slice(
                            &Request::new("/async/json")
                                .chunked(&[br#"{"value":"#, br#""json-owner""#, br#"}"#], false),
                        );
                        peer.socket.write_all(&requests)?;

                        peer.try_ok(b"one-two-three")?;
                        peer.try_ok(b"owner-backed")?;
                        peer.try_ok(b"json-owner")
                    }
                    Case::JsonFailure => {
                        for (framing, head, tail) in [
                                (
                                    "fixed",
                                    b"POST /async/json HTTP/1.1\r\nHost: local\r\nContent-Length: 32768\r\n\r\n".as_slice(),
                                    b"".as_slice(),
                                ),
                                (
                                    "chunked",
                                    b"POST /async/json HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n4000\r\n".as_slice(),
                                    b"\r\n".as_slice(),
                                ),
                            ] {
                                let mut request = head.to_vec();
                                request.extend_from_slice(&[b'!'; 16 * 1024]);
                                request.extend_from_slice(tail);
                                let mut peer = Peer::try_connect(bind)?;
                                peer.socket.write_all(&request)?;
                            assert_eq!(peer.try_response()?.0, 400, "{framing}");
                            peer.try_closed()?;
                        }
                        Ok(())
                    }
                    Case::JsonInput => {
                        for (chunked, byte, kib, pipeline) in [
                            (false, b'k', 16, false),
                            (true, b'k', 16, false),
                            (true, b'x', 48, true),
                            (false, b'y', 96, true),
                        ] {
                            let mut json = br#"{"value":""#.to_vec();
                            let start = json.len();
                            json.resize(start + kib * 1024, byte);
                            let end = json.len();
                            json.extend_from_slice(br#""}"#);
                            let route = Request::new("/async/json");
                            let (mut wire, tail) = if chunked {
                                let suffix = if pipeline { b"0\r\n\r\n".len() } else { b"\"}\r\n0\r\n\r\n".len() };
                                (route.chunked(&[&json], false), suffix)
                            } else {
                                (route.fixed(&json), 2)
                            };
                            let split = wire.len() - tail;
                            let mut peer = Peer::try_connect(bind)?;
                            peer.socket.write_all(&wire[..split])?;
                            if pipeline {
                                wire.extend_from_slice(b"GET /ping HTTP/1.1\r\nHost: local\r\n\r\n");
                            } else {
                                peer.socket.read_wait(Some(Duration::from_millis(25)))?;
                                assert_eq!(peer.socket.read(&mut [0; 1]), Err(peer::Error::TimedOut));
                                peer.socket.read_wait(Some(Duration::from_secs(5)))?;
                            }
                            peer.socket.write_all(&wire[split..])?;
                            peer.try_ok(&json[start..end])?;
                            if pipeline {
                                peer.try_ok(b"pong")?;
                            }
                        }
                        Ok(())
                    }
                    Case::WireRelease => {
                        const BODY_LEN: usize = 128 * 1024;
                        let mut peer = Peer::try_connect(bind)?;
                        let mut prefix =
                                b"POST /async/discard HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n"
                                    .to_vec();
                        prefix.extend_from_slice(format!("{BODY_LEN:x}\r\n").as_bytes());
                        prefix.resize(prefix.len() + BODY_LEN, b'x');
                        prefix.extend_from_slice(b"\r\n");
                        peer.socket.write_all(&prefix)?;
                        peer.socket.write_all(b"0\r\n\r\n")?;

                        peer.try_ok(BODY_LEN.to_string().as_bytes())
                    }
                }
            },
        )
        .expect("server")
        .unwrap_or_else(|error| panic!("{case:?} {error:?}"));
    }
}
