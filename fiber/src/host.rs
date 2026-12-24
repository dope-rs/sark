use crate::{around, disk, run};
use dope::random;
use dope_fiber::{ask, resource};
use dope_manifold::{desk, io, keep, worker};
use dope_quic::stream;

type Stream<'d, A> = keep::Slot<<A as sark::App<'d>>::Work, sark_h2::Talk<A>>;
type Streams<'d, A> = (
    keep::Streams<'d, sark_h2::Talk<A>, sark_h2::Talk<A>, { sark_h2::STREAMS }>,
    keep::Still<sark_h2::Waits<<A as sark::App<'d>>::Held>>,
);
type Quic<'d, A> = keep::Slot<
    (
        keep::Plain<Option<sark_h3::Talk<<A as sark::App<'d>>::Held>>>,
        <A as sark::App<'d>>::Work,
    ),
    stream::Flow,
>;

pub(crate) type Base<'d, A> =
    resource::Host<'d, <A as run::Server>::Pools, <A as run::Server>::Log>;

struct Stocks<'d, A: run::Server> {
    stream: keep::Stock<Stream<'d, A>>,
    streams: keep::Stock<Box<Streams<'d, A>>>,
    quic: keep::Stock<Quic<'d, A>>,
}

pub struct Host<'d, A: run::Server> {
    pub app: &'d A,
    pub(crate) base: Base<'d, A>,
    disk: Option<disk::Disk>,
    pub(crate) table: ask::Table<A::Asks<'d>>,
    stocks: Stocks<'d, A>,
    doors: Vec<run::Port<'d>>,
    pub(crate) pace: Option<around::Pace>,
    pub(crate) ids: around::Ids,
}

impl<'d, A: run::Server> Host<'d, A> {
    pub(crate) fn new(
        app: &'d A,
        (base, disk): (Base<'d, A>, Option<disk::Disk>),
        doors: Vec<run::Port<'d>>,
        peers: u32,
        seed: &random::Seed,
    ) -> Self {
        use dope_fiber::ask::Asks as _;
        use sark_h3::STREAMS;
        Self {
            app,
            table: A::Asks::table(&base),
            base,
            disk,
            stocks: Stocks {
                stream: keep::Stock::new(peers),
                streams: keep::Stock::new(0),
                quic: keep::Stock::new(peers.max(STREAMS as u32)),
            },
            doors,
            pace: around::Pace::new::<A>(seed),
            ids: around::Ids::new(seed),
        }
    }

    pub const fn disk(&self) -> Option<disk::Disk> {
        self.disk
    }

    pub(crate) fn port(&self, door: u8) -> Option<&run::Port<'d>> {
        self.doors.get(usize::from(door))
    }

    /// one poll with the questions of a page
    #[inline(always)]
    pub(crate) fn turn<I: io::Io<'d, Peer = ()>, T>(
        &mut self,
        asks: &mut A::Asks<'d>,
        used: &mut keep::Use,
        io: &mut I,
        poll: impl FnOnce(&mut dope_fiber::Turn<'_>) -> T,
    ) -> (T, io::Pause) {
        use dope_fiber::{Gated as _, ask::Asks as _};
        let mut turn = dope_fiber::Turn::on(io, self.base.gate(), &self.table, asks, used);
        let said = poll(&mut turn);
        let rest = turn.rest();
        asks.back(&mut self.base);
        (said, rest)
    }
}

impl<A: run::Server> worker::Host for Host<'_, A> {
    type Log = A::Log;
}

impl<'d, A: run::Server> keep::Lent<Quic<'d, A>> for Host<'d, A> {
    fn stock(&mut self) -> &mut keep::Stock<Quic<'d, A>> {
        &mut self.stocks.quic
    }
}

impl<'d, A: run::Server> keep::Lent<Stream<'d, A>> for Host<'d, A> {
    fn stock(&mut self) -> &mut keep::Stock<Stream<'d, A>> {
        &mut self.stocks.stream
    }
}

impl<'d, A: run::Server> keep::Lent<Box<Streams<'d, A>>> for Host<'d, A> {
    fn stock(&mut self) -> &mut keep::Stock<Box<Streams<'d, A>>> {
        &mut self.stocks.streams
    }
}

impl<'d, A, U, I> desk::Lend<'d, U, I> for Host<'d, A>
where
    A: run::Server,
    Base<'d, A>: desk::Lend<'d, U, I>,
    U: desk::Pool,
{
    fn desk(&mut self) -> &mut desk::Desk<'d, U> {
        self.base.desk()
    }
}
