pub mod common;
pub mod ws;

use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    io::Write as _,
    net::{SocketAddr, TcpStream},
    ops::ControlFlow,
};

use dope_test::harness::server::Pair;
use sark_ws::server::{self, app::Sink};
use ws::{
    FRAME, Plan, Probe, State,
    bytes::{Opening as _, Payload as _},
    peer::{ACCEPTED, BAD_KEY, BAD_PATH, Peer as _},
};

#[derive(Clone, Copy)]
struct Authorized<'a> {
    allowed: Option<(&'a [u8], &'a [u8])>,
    openings: &'a Cell<usize>,
    messages: &'a Cell<usize>,
    failures: &'a RefCell<Vec<server::Error>>,
}

impl Sink for Authorized<'_> {
    type Capacity = usize;

    fn opening(&self, request: server::Opening<'_>) -> Result<(), server::Error> {
        self.openings.set(self.openings.get() + 1);
        assert_eq!(request.authority, "x");
        assert_eq!(request.target, "/");
        match self.allowed {
            Some((origin, cookie))
                if request.origin == Some(origin) && request.cookie == Some(cookie) =>
            {
                Ok(())
            }
            None if request.origin.is_none() => Ok(()),
            _ => Err(server::Error::Forbidden),
        }
    }

    fn message(
        &self,
        _: server::Message<'_>,
        _: server::Response<'_>,
    ) -> Result<ControlFlow<()>, server::Error> {
        self.messages.set(self.messages.get() + 1);
        Ok(ControlFlow::Break(()))
    }

    fn failed(&self, error: server::Error) {
        self.failures.borrow_mut().push(error);
    }
}

fn serve(
    allowed: Option<(&[u8], &[u8])>,
    check: impl FnOnce(usize, usize, Vec<server::Error>, Vec<String>) + Send,
    client: impl FnOnce(SocketAddr),
) {
    Pair::bind()
        .expect("listener")
        .run(
            move |context, bound| {
                let openings = Cell::new(0);
                let messages = Cell::new(0);
                let failures = RefCell::new(Vec::new());
                let notes = Cell::new(Vec::new());
                let state = State {
                    sink: Authorized {
                        allowed,
                        openings: &openings,
                        messages: &messages,
                        failures: &failures,
                    },
                    message: FRAME,
                };
                Plan::default().serve(
                    context,
                    bound,
                    &state,
                    Probe {
                        diagnostics: &notes,
                        seen: &|_| {},
                    },
                );
                check(
                    openings.get(),
                    messages.get(),
                    failures.into_inner(),
                    notes.into_inner(),
                );
                Ok::<_, Infallible>(())
            },
            client,
        )
        .expect("server");
}

#[test]
fn rejection_cause_once() {
    serve(
        None,
        |openings, messages, failures, notes| {
            assert_eq!((openings, messages), (1, 0));
            assert!(matches!(failures.as_slice(), [server::Error::Forbidden]));
            assert_eq!(
                notes,
                [
                    "Upgrade(Key(Length { actual: 3 }))",
                    "Upgrade(Duplicate(Origin))",
                    "Upgrade(Duplicate(Cookie))",
                ]
            );
        },
        |bind| {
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
                let mut socket = TcpStream::try_socket(bind).expect("peer");
                socket.write_all(&request).expect("request");
                assert_eq!(socket.try_all().expect("rejection"), response);
            }
            let mut socket = TcpStream::try_socket(bind).expect("peer");
            socket.write_all(BAD_PATH).expect("request");
            let (head, _) = socket.try_head(&mut Vec::new()).expect("rejection");
            assert!(
                head.starts_with(b"HTTP/1.1 404"),
                "{:?}",
                String::from_utf8_lossy(&head)
            );
        },
    );
}

#[test]
fn opening_policy() {
    serve(
        Some((b"https://allowed.test", b"session=good")),
        |openings, messages, failures, notes| {
            assert_eq!((openings, messages), (3, 1));
            assert!(matches!(
                failures.as_slice(),
                [server::Error::Forbidden, server::Error::Forbidden]
            ));
            assert!(notes.is_empty(), "{notes:?}");
        },
        |bind| {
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
                let mut socket = TcpStream::try_socket(bind).expect("peer");
                let mut request = fields.with_headers();
                request.extend(b"tail".masked(0x2, true));
                socket.write_all(&request).expect("opening and frame");
                assert_eq!(
                    socket.try_all().expect("opening response"),
                    if allowed {
                        ACCEPTED
                    } else {
                        server::Response::FORBIDDEN
                    }
                );
            }
        },
    );
}
