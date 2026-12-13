use std::{cell::Cell, task::Poll};

use dope::core::driver::route::KeyTag;
use dope::core::io::transfer::Length as _;
use dope::manifold::network::conn::pool::send;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire::{Identity, terminal};
use dope_fiber::net::{self, server};
use dope_fiber::task::context::wake::RootWaker;
use dope_fiber::task::{self, context};
use o3::buffer::write::consume::Consume as _;
use sark_core::http::preface::CLIENT;
use sark_grpc::client::manifold;
use sark_h2::frame::{Ack, controls::Settings, numbers::ParseError, payload::Payload};

pub const ZERO_WINDOW: &[u8] = &[
    0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 0, 0, 0,
];

pub const DEFAULT_SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 4, 1, 0, 0, 0, 0];

pub const CANCELLATION_RESPONSES: &[u8] = b"\
\0\0\x14\x01\x04\0\0\0\x01\x88\x0f\x10\x10application/grpc\
\0\0\x06\0\0\0\0\0\x01\0\0\0\0\x01a\
\0\0\x14\x01\x04\0\0\0\x03\x88\x0f\x10\x10application/grpc\
\0\0\x06\0\0\0\0\0\x03\0\0\0\0\x01b\
\0\0\x14\x01\x04\0\0\0\x05\x88\x0f\x10\x10application/grpc\
\0\0\x07\0\0\0\0\0\x05\0\0\0\0\x02ok\
\0\0\x0f\x01\x05\0\0\0\x05\0\x0bgrpc-status\x010\
\0\0\x08\x06\0\0\0\0\0cancels!";

pub const SIBLING_PREFIX: &[u8] = b"\
\0\0\x14\x01\x04\0\0\0\x07\x88\x0f\x10\x10application/grpc\
\0\0\x06\0\0\0\0\0\x07\0\0\0\0\x02z\
\0\0\x01\0\0\0\0\0\x07y\
\0\0\x08\x06\0\0\0\0\0siblings";

pub const SIBLING_END: &[u8] = b"\
\0\0\x0f\x01\x05\0\0\0\x07\0\x0bgrpc-status\x010";

/// stream 3 trailers-only error with request half open
pub const UNIMPLEMENTED_RESPONSE: &[u8] = b"\
\0\0\x24\x01\x05\0\0\0\x03\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x02\x31\x32";

pub const SPLIT_RETAINED_RESPONSE: &[u8] = b"\
\0\0\x23\x01\x05\0\0\0\x01\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x010";

pub const SPLIT_REUSED_RESPONSE: &[u8] = b"\
\0\0\x23\x01\x05\0\0\0\x05\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x010";

type Io<'scope, 'w, 'd> = net::Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>;

pub struct Peer<'scope, 'w: 'scope, 'd: 'w> {
    io: Io<'scope, 'w, 'd>,
    input: Vec<u8>,
}

impl<'scope, 'w, 'd> Peer<'scope, 'w, 'd> {
    pub fn accept(
        listener: server::Handle<'scope, 'w, 'd, Identity, KeyTag<1>>,
        settings: &'d [u8],
    ) -> impl task::Fiber<'d, Output = Self> + 'scope {
        dope_fiber::fiber!('_ => async move {
            let io = listener.accept().await.unwrap_or_else(|error| match error {
                server::accept::Error::Wait(cause) => panic!("native accept waiter: {:?}", cause.cause()),
                server::accept::Error::Listener(cause) => panic!("native accept: {cause:?}"),
            });
            let mut peer = Self { io, input: Vec::new() };
            while peer.input.len() < CLIENT.len() {
                peer.read().await;
            }
            assert_eq!(&peer.input[..CLIENT.len()], CLIENT);
            peer.input.drain(..CLIENT.len());
            let ack = Settings::new(Ack::Complete, &[]);
            loop {
                match peer.next(|frame| match frame {
                    Payload::Settings(settings) => Some(Some(settings) == ack),
                    _ => None,
                }).await {
                    Some(true) => break,
                    Some(false) => peer.write(settings).await,
                    None => {}
                }
            }
            peer
        })
    }

    pub fn write(&mut self, bytes: &'d [u8]) -> impl task::Fiber<'d, Output = ()> + '_ {
        use dope_fiber::net::error::Write;

        dope_fiber::fiber!('_ => async move {
            self.io.write_all(bytes).await.unwrap_or_else(|error| match error {
                Write::PortShuttingDown { .. } => panic!("peer write: port shutting down"),
                Write::ConnectionUnavailable { .. } => panic!("peer write: connection unavailable"),
                Write::ConnectionClosed { .. } => panic!("peer write: connection closed"),
                Write::ConnectionFailed { .. } => panic!("peer write: connection failed"),
                Write::Rejected(send::Rejected::ConnectionUnavailable(_)) => panic!("peer write: unavailable send"),
                Write::Rejected(send::Rejected::Egress(cause)) => panic!("peer write capacity: {:?}", cause.cause),
                Write::Invalid(cause) => panic!("peer write load: {:?}", cause.error()),
                Write::Admission(cause) => panic!("peer write admission: {:?}", cause.error()),
            });
        })
    }

    pub fn next<'a, T: 'a>(
        &'a mut self,
        consume: impl for<'frame> FnOnce(Payload<'frame>) -> T + 'a,
    ) -> impl task::Fiber<'d, Output = T> + 'a {
        dope_fiber::fiber!('_ => async move {
            loop {
                match Payload::parse(&self.input) {
                    Ok((frame, used)) => {
                        let value = consume(frame);
                        self.input.drain(..used);
                        return value;
                    }
                    Err(ParseError::Need { .. }) => self.read().await,
                    Err(error) => panic!("client frame: {error:?}"),
                }
            }
        })
    }

    fn read(&mut self) -> impl task::Fiber<'d, Output = ()> + '_ {
        dope_fiber::fiber!('_ => async move {
            let mut input = match self.io.read().await {
                Ok(Some(input)) => input,
                Ok(None) => panic!("peer reached EOF"),
                Err(error) => panic!("client read: {:?}", error.map_ref(terminal::Error::causes)),
            };
            while !input.is_empty() {
                let bytes = input.as_ref();
                self.input.extend_from_slice(bytes);
                let length = bytes.len();
                input.consume_max(length);
            }
        })
    }
}

#[derive(Debug)]
pub enum Outcome {
    Payload,
    Http,
    Media,
    Trailers,
    Override,
    Status,
    Flag,
    Partial,
    Reset,
    Compression,
}

#[derive(Clone, Copy, Debug)]
pub enum Sender {
    Unary,
    Stream,
    Borrowed,
}

#[pin_project::pin_project]
pub struct CancelSender<'a, 'd, F> {
    #[pin]
    wait: Option<task::Task<F>>,
    cancel: bool,
    start: Option<(&'a Cell<usize>, RootWaker<'d>)>,
}

impl<'a, 'd, F> CancelSender<'a, 'd, F> {
    pub fn new(wait: F, cancel: bool, count: &'a Cell<usize>, root: RootWaker<'d>) -> Self {
        Self {
            wait: Some(task::Task::new(wait)),
            cancel,
            start: Some((count, root)),
        }
    }
}

impl<'d, F, T> task::Fiber<'d> for CancelSender<'_, 'd, F>
where
    F: task::Fiber<'d, Output = Result<T, manifold::Error>>,
{
    type Output = Option<F::Output>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let mut this = this.project();
        if this.start.is_none() && *this.cancel {
            this.wait.set(None);
            return Poll::Ready(None);
        }
        let Some(wait) = this.wait.as_mut().as_pin_mut() else {
            return Poll::Pending;
        };
        let (poll, context) = admit.poll(wait);
        match poll {
            Poll::Ready(output) => {
                assert!(
                    this.start.is_none(),
                    "sender must first wait: {:?}",
                    output.as_ref().err()
                );
                Poll::Ready(Some(output))
            }
            Poll::Pending => {
                if this.start.is_some()
                    && let context::Continue::Permit(_) = context.try_continue()
                    && let Some((waiting, root)) = this.start.take()
                {
                    let count = waiting.get() + 1;
                    waiting.set(count);
                    if count == 2 {
                        root.wake();
                    }
                }
                Poll::Pending
            }
        }
    }
}
