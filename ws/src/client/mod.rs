use dope::{random, timer, wake};
use dope_manifold::{
    desk,
    io::{self, layer},
};
use std::{convert, marker};

mod ask;
mod fault;
mod full;
mod keys;
mod link;
mod over;
mod say;
mod socket;
mod stop;
mod told;

pub use ask::Ask;
pub use fault::Fault;
pub use full::Full;
pub use keys::Keys;
pub use link::Link;
pub use over::Over;
pub use say::Say;
pub use socket::Socket;
pub use stop::Stop;

/// how the connections of a program to its peers behave
pub trait Law {
    /// what the program keeps beside them
    type Own;
    /// how long a lost peer is left alone before it is dialled again
    const RETRY: desk::Retry;
    /// how long the peer may take to agree to the upgrade
    const ANSWER: timer::Span;
    /// how long it may leave unread what is sent to it
    const SEND: timer::Span = <io::Public as io::Pace>::SEND;
    /// bytes of the window for what comes
    const RX: usize;
    /// bytes of the window for what goes
    const TX: usize;
    /// bytes of a message, a longer one closes with 1009
    const MOST: usize;
    /// whether a group that loses a peer pauses as one, or each of its peers by itself
    const WHOLE: bool = true;
    /// completions that one pass of the worker lands at most
    const LAND: u32 = u32::MAX;
}

pub struct Pool<T>(marker::PhantomData<T>);

/// what a pool holds: what its program keeps, and the keys of its upgrades
pub struct Own<T: Law> {
    pub app: T::Own,
    keys: Keys,
}

impl<T: Law> Own<T> {
    pub const fn new(app: T::Own, salt: random::Salt) -> Self {
        Self {
            app,
            keys: Keys::new(salt),
        }
    }
}

impl<T: Law> desk::Pool for Pool<T> {
    type Query = convert::Infallible;
    type Reply = ();
    type Fault = Over;
    type Pin = convert::Infallible;
    type Own = Own<T>;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = T::RETRY;
    const WHOLE: bool = T::WHOLE;
    const WARM: bool = true;
}

impl<T: Law> io::Pace for Pool<T> {
    const LAND: u32 = T::LAND;
    const READ: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = T::SEND;
    const SHUT: Option<timer::Span> = None;
}

/// which connection: its group, and its number in it
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct At {
    pub crowd: usize,
    pub number: u32,
}

impl At {
    fn new<'d, T: Law>(
        desk: &desk::Desk<'d, Pool<T>>,
        lane: &desk::Lane<'d, Pool<T>>,
    ) -> Option<Self> {
        Some(Self {
            crowd: lane.serves(desk),
            number: lane.number(desk)?,
        })
    }
}

/// what a program does with its connections
pub trait Hear<'d, I>: desk::Lend<'d, Pool<Self::Law>, I> {
    type Law: Law;
    /// who makes the TLS of its connections; `()`: nobody
    type Tls: layer::Client;

    /// nothing more is read as long as this is so
    fn is_busy(&self) -> bool;
    /// none for a plain connection
    fn tls(&mut self, at: At) -> Option<<Self::Tls as layer::Client>::Side>;
    /// writes the request of the upgrade
    fn ask<'a>(&mut self, at: At, out: Ask<'a>)
    -> Result<crate::ask::Lines<'a>, crate::ask::Wrong>;
    /// news of the peer, and room for what is said to it
    fn hear(
        &mut self,
        at: At,
        now: timer::Tick,
        wake: wake::Wake<'d>,
        news: News<'_>,
        say: &mut Say<'_>,
    ) -> Flow;
    /// its due has come, or its `wake` has rung
    fn call(&mut self, at: At, now: timer::Tick, wake: wake::Wake<'d>, say: &mut Say<'_>) -> Flow;
    /// it has ended, and its number is free again
    fn over(&mut self, at: At, why: Over);
}

pub enum News<'a> {
    Open,
    Message {
        message: crate::Message<'a>,
        /// the pass that took its last byte from the ring
        landed: timer::Tick,
    },
    Pong(&'a [u8]),
}

/// how a connection goes on
#[derive(Debug)]
pub enum Flow {
    /// until something comes, or this is due
    Go(timer::Due),
    /// it ends if another of its group is up
    Renew,
    Close(crate::Close),
}
