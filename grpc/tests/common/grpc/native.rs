use std::{cell::Cell, task::Poll};

use dope::core::driver::route::KeyTag;
use dope::core::executor::task::context::wake::RootWaker;
use dope::core::executor::task::{self as abi, context};
use dope::core::io::transfer::Length as _;
use dope::manifold::network::connection::pool::send;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire::{Identity, terminal};
use dope_fiber::net::server;
use o3::buffer::write::consume::Consume as _;
use sark_h2::{
    conn::CLIENT_PREFACE,
    frame::{Ack, controls::Settings, numbers::ParseError, payload::Payload},
};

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

// Stream 3 ends with a valid trailers-only gRPC error; its request half stays open.
pub const UNIMPLEMENTED_RESPONSE: &[u8] = b"\
\0\0\x24\x01\x05\0\0\0\x03\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x02\x31\x32";

pub const SPLIT_RETAINED_RESPONSE: &[u8] = b"\
\0\0\x23\x01\x05\0\0\0\x01\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x010";

pub const SPLIT_REUSED_RESPONSE: &[u8] = b"\
\0\0\x23\x01\x05\0\0\0\x05\x88\x0f\x10\x10application/grpc\
\0\x0bgrpc-status\x010";

type Io<'scope, 'w, 'd> = dope_fiber::net::Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>;

pub struct Peer<'scope, 'w: 'scope, 'd: 'w> {
    io: Io<'scope, 'w, 'd>,
    input: Vec<u8>,
}

impl<'scope, 'w: 'scope, 'd: 'w> Peer<'scope, 'w, 'd> {
    pub fn accept(
        listener: server::Handle<'scope, 'w, 'd, Identity, KeyTag<1>>,
        settings: &'d [u8],
    ) -> impl abi::Fiber<'d, Output = Self> + 'scope {
        dope_fiber::fiber!('_ => async move {
            let io = listener.accept().await.unwrap_or_else(|error| match error {
                server::accept::Error::Wait(cause) => panic!("native accept waiter: {:?}", cause.cause()),
                server::accept::Error::Listener(cause) => panic!("native accept: {cause:?}"),
            });
            let mut peer = Self { io, input: Vec::new() };
            while peer.input.len() < CLIENT_PREFACE.len() {
                peer.read().await;
            }
            assert_eq!(&peer.input[..CLIENT_PREFACE.len()], CLIENT_PREFACE);
            peer.input.drain(..CLIENT_PREFACE.len());
            let ack = Settings::new(Ack::Complete, &[]).expect("empty acknowledgment");
            loop {
                match peer.next(|frame| match frame {
                    Payload::Settings(settings) => Some(settings == ack),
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

    pub fn write(&mut self, bytes: &'d [u8]) -> impl abi::Fiber<'d, Output = ()> + '_ {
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
    ) -> impl abi::Fiber<'d, Output = T> + 'a {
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

    fn read(&mut self) -> impl abi::Fiber<'d, Output = ()> + '_ {
        dope_fiber::fiber!('_ => async move {
            let mut input = self.io.read().await.unwrap_or_else(|error| {
                panic!("client read: {:?}", error.map_ref(terminal::Error::causes))
            }).expect("client EOF");
            while !input.is_empty() {
                let bytes = input.as_ref();
                self.input.extend_from_slice(bytes);
                let length = bytes.len();
                input.try_consume(length).expect("client input credit");
            }
        })
    }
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
    wait: Option<abi::Task<F>>,
    cancel: bool,
    start: Option<(&'a Cell<usize>, RootWaker<'d>)>,
}

impl<'a, 'd, F> CancelSender<'a, 'd, F> {
    pub fn new(wait: F, cancel: bool, count: &'a Cell<usize>, root: RootWaker<'d>) -> Self {
        Self {
            wait: Some(abi::Task::new(wait)),
            cancel,
            start: Some((count, root)),
        }
    }
}

impl<'d, F, T> abi::Fiber<'d> for CancelSender<'_, 'd, F>
where
    F: abi::Fiber<'d, Output = Result<T, sark_grpc::client::manifold::Error>>,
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
