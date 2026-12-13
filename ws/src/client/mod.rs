use std::{num, pin::Pin, task::Poll};

use dope::core::Errno;
use dope::core::client;
use dope::core::driver::Local;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::ready::wake::Address;
use dope::manifold::app::receive;
use dope::manifold::client::{close, conn, conn::open, deadline};
use dope::manifold::network::conn::egress::metadata::batch;
use dope::manifold::network::conn::egress::reserve::exact;
use dope::manifold::network::conn::event;
use dope::net::link::egress::{self, lane, load};
use o3::{
    alloc,
    base::cell::region,
    buffer::{resident::staging, storage, write::consume::scope},
    depot::queue::links::wait::{Endpoint as _, Waiter},
};
use sark_core::http::{
    field,
    h1::{framing, head::ParseError},
    uri::target,
};
use sark_core::manifold::client::Operation;

pub mod channel;
#[doc(hidden)]
pub mod codec;
mod config;
pub mod headers;
pub mod mode;
mod plan;
pub mod send;

pub use config::Config;

const DEFAULT_MAX_MESSAGE: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_OUTBOUND_FRAME: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Overhead { frames: usize, bytes: usize },
    Resident { base: usize, added: usize },
    EntryOverlap { base: usize, added: usize },
    EntryTotal { lanes: usize, each: usize },
    EntryRange { actual: usize },
    EntryZero { lanes: usize, each: usize },
    ResidentOverlap { base: usize, added: usize },
    ResidentTotal { lanes: usize, each: usize },
    ResidentRange { actual: usize },
}

#[derive(Debug)]
pub enum Error {
    NotConnected,
    Exhausted(open::Exhaustion),
    Closing,
    Admission(egress::Admission),
    Inactive,
    Incomplete(egress::Credit),
    Load(load::Error),
    Rejected(batch::Rejected<storage::Shared>),
    Header(headers::Error),
    Agent(field::Error),
    Allocation(alloc::Error),
    Origin(target::Error),
    Target(target::Error),
    Layout(Layout),
    Staging(staging::Error),
    Lanes(lane::Count),
    Entries {
        actual: usize,
        cause: num::TryFromIntError,
    },
    Retention(egress::ResidentOut),
    Entropy(Errno),
    Plan(crate::frame::PlanError),
    Batch(batch::Empty),
    Build(storage::AllocError),
    Payload {
        actual: usize,
        maximum: usize,
    },
    Resident {
        entries: usize,
        frame: usize,
        tail: usize,
    },
}

const _: () = assert!(core::mem::size_of::<Layout>() <= 3 * core::mem::size_of::<usize>());

impl From<crate::frame::PlanError> for Error {
    fn from(error: crate::frame::PlanError) -> Self {
        Self::Plan(error)
    }
}

impl From<batch::Empty> for Error {
    fn from(error: batch::Empty) -> Self {
        Self::Batch(error)
    }
}

impl From<headers::Error> for Error {
    fn from(error: headers::Error) -> Self {
        Self::Header(error)
    }
}

/// A WebSocket message borrowed for the duration of the handler call.
///
/// The payload cannot escape the callback; applications that need to retain it
/// must make that ownership boundary explicit by copying into their own storage.
///
#[derive(Clone, Copy)]
pub enum Message<'message> {
    Text(&'message str),
    Binary(&'message [u8]),
    Ping(&'message [u8]),
    Pong(&'message [u8]),
}

/// Public, one-shot explanation for a WebSocket connection ending.
pub enum CloseReason {
    RemoteClose { code: Option<u16>, reason: String },
    Allocation(alloc::Exhausted),
    Decode(Fault),
    Protocol,
    Io(Errno),
    Transport,
    Egress(egress::Rejection),
    Reserve(exact::Failure),
    Capacity(close::Capacity),
    EndpointRetired,
    Local(close::LocalOrigin),
    Timeout(deadline::Kind),
    Receive(event::ParkError),
    Ingress(receive::Failure),
    Handshake(Error),
    Send(Error),
}

/// A connection's terminal reason and any exact native send failure.
pub struct Closed {
    pub reason: CloseReason,
    pub transmit: Option<conn::Transmit>,
}

impl CloseReason {
    fn lifecycle(&self) -> close::Reason {
        match self {
            Self::RemoteClose { .. } => close::Reason::Remote,
            Self::Decode(Fault::Frame(crate::inbound::Fault::Allocation(_))) => {
                close::Reason::Local(close::LocalOrigin::ResourceFailure)
            }
            Self::Decode(_) | Self::Protocol => close::Reason::Protocol,
            Self::Io(_) => close::Reason::Transport,
            Self::Transport => close::Reason::Transport,
            Self::Egress(_) => close::Reason::Capacity(close::Capacity::Transport),
            Self::Reserve(cause) => close::Reason::Egress(*cause),
            Self::Capacity(cause) => close::Reason::Capacity(*cause),
            Self::EndpointRetired => close::Reason::EndpointRetired,
            Self::Local(origin) => close::Reason::Local(*origin),
            Self::Timeout(kind) => close::Reason::Timeout(*kind),
            Self::Receive(error) => close::Reason::Receive(*error),
            Self::Ingress(cause) => close::Reason::Ingress(*cause),
            Self::Handshake(_) | Self::Send(_) | Self::Allocation(_) => {
                close::Reason::Local(close::LocalOrigin::ResourceFailure)
            }
        }
    }
}

const _: () = assert!(
    core::mem::size_of::<CloseReason>()
        <= core::mem::size_of::<Error>() + core::mem::size_of::<usize>()
);

#[derive(Clone, Copy)]
pub enum Fault {
    Head(ParseError<crate::upgrade::Error>),
    Framing(framing::Error),
    Handshake(crate::upgrade::Error),
    Input(scope::Error),
    OpenTail { actual: usize },
    Frame(crate::inbound::Fault),
    FrameTail { actual: usize },
}

impl Fault {
    pub(crate) const fn close_code(&self) -> crate::inbound::Code {
        match self {
            Self::Frame(cause) => cause.code(),
            _ => crate::inbound::Code::Protocol,
        }
    }
}

pub trait Handshake {
    fn handshake(&mut self, req: headers::Request<'_>) -> Result<headers::Encoded, Error>;
}

pub trait Observer: Handshake {
    fn open(&mut self);
    fn message(&mut self, msg: Message<'_>);
    fn close(&mut self, closed: Closed);
}

pub trait Egress<'d, ID: Identity = KeyTag<0>> {
    fn open(&mut self, send: &mut send::Sender<'_, 'd, ID>);
    fn message(&mut self, msg: Message<'_>);
    fn close(&mut self, closed: Closed);
}

pub trait Handler<'d> {
    fn handshake(
        &mut self,
        req: headers::Request<'_>,
        local: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, Error>;
    fn open(&mut self, local: &mut region::Token<region::Identity<'d>>);
    fn message(&mut self, msg: Message<'_>, local: &mut region::Token<region::Identity<'d>>);
    fn close(&mut self, closed: Closed, local: &mut region::Token<region::Identity<'d>>);
}

/// Activation failure retaining the caller's exact registration error.
#[derive(Debug)]
pub enum Active<W = ()> {
    QueueFull { capacity: usize, wake: W },
    Exhausted(open::Exhaustion),
}

impl Active<Address<'_>> {
    pub const fn cause(&self) -> Active {
        match self {
            Self::QueueFull { capacity, .. } => Active::QueueFull {
                capacity: *capacity,
                wake: (),
            },
            Self::Exhausted(cause) => Active::Exhausted(*cause),
        }
    }
}

/// Copyable WebSocket operations scoped to the installed connector.
pub struct Handle<'app, 'life: 'app, 'd: 'life, B: ?Sized, ID: Identity = KeyTag<0>> {
    port: &'life channel::Port<'d, ID>,
    _bound: client::Bound<'app, 'd, B>,
}

impl<B: ?Sized, ID: Identity> Copy for Handle<'_, '_, '_, B, ID> {}

impl<B: ?Sized, ID: Identity> Clone for Handle<'_, '_, '_, B, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 'life, 'd, B: ?Sized, ID: Identity> Handle<'app, 'life, 'd, B, ID> {
    pub fn wait_active<'b>(
        &'b self,
    ) -> impl Operation<'d, Output = Result<(), Active<Address<'d>>>> + 'b {
        WaitActive::<'b, 'd, ID> {
            waiter: Waiter::new(),
            port: self.port,
        }
    }

    pub fn send_text<'b>(
        &'b self,
        data: &'b str,
    ) -> impl Operation<'d, Output = Result<(), Error>> + 'b {
        Write::<ID, 0x1>(self.port, data.as_bytes())
    }

    /// Claims the connector's sole capacity waiter until the driver is dropped.
    pub fn try_driver(&self) -> Result<send::Driver<'app, 'life, 'd, B, ID>, send::Claimed> {
        if self.port.shared.claimed.replace(true) {
            return Err(send::Claimed);
        }
        Ok(send::Driver { handle: *self })
    }

    pub fn send_binary<'b>(
        &'b self,
        data: &'b [u8],
    ) -> impl Operation<'d, Output = Result<(), Error>> + 'b {
        Write::<ID, 0x2>(self.port, data)
    }

    pub fn close<'b>(
        &'b self,
        close: crate::inbound::Close<'b>,
    ) -> impl Operation<'d, Output = Result<(), Error>> + 'b {
        Write::<ID, 0x8>(self.port, close.payload())
    }
}

struct Write<'a, 'd, ID: Identity, const OP: u8>(&'a channel::Port<'d, ID>, &'a [u8]);

impl<'d, ID: Identity, const OP: u8> Operation<'d> for Write<'_, 'd, ID, OP> {
    type Output = Result<(), Error>;

    fn poll(self: Pin<&mut Self>, driver: &mut Local<'d>, _: Address<'d>) -> Poll<Self::Output> {
        let Self(port, data) = *self;
        let plan = if OP == 0x8 {
            plan::Plan::one(OP, data)
        } else {
            port.try_plan(OP, data)
        }?;
        Poll::Ready(port.try_commit(driver.region_token(), plan))
    }
}

#[pin_project::pin_project]
struct WaitActive<'life, 'd: 'life, ID: Identity> {
    #[pin]
    waiter: Waiter<'life, Address<'d>>,
    port: &'life channel::Port<'d, ID>,
}

impl<'d, ID: Identity> Operation<'d> for WaitActive<'_, 'd, ID> {
    type Output = Result<(), Active<Address<'d>>>;

    fn poll(self: Pin<&mut Self>, _: &mut Local<'d>, wake: Address<'d>) -> Poll<Self::Output> {
        let this = self.as_ref().project_ref();
        let port = *this.port;
        let result = match port.active() {
            Ok(true) => Ok(()),
            Err(cause) => Err(Active::Exhausted(cause)),
            Ok(false) => {
                let queue = &port.shared.waiters;
                if let Some(old) = this.waiter.current() {
                    if old != wake {
                        let _ = this.waiter.rearm(wake);
                        old.wake();
                    }
                } else if let Err(wake) = queue.try_register(this.waiter, wake) {
                    return Poll::Ready(Err(Active::QueueFull {
                        capacity: queue.len(),
                        wake,
                    }));
                }
                return Poll::Pending;
            }
        };
        this.waiter.unregister();
        Poll::Ready(result)
    }
}
