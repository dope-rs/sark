use crate::{around, run};
use dope::random;
use dope_fiber::{ask, file, resource};
use dope_manifold::{conn, desk, io, keep, worker};
use dope_quic::stream;

pub(crate) type Stream<'d, A> = keep::Slot<<A as sark::App<'d>>::Work, sark_h2::Talk<A>>;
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

/// what a turn is told, and what of a wire is lent to it
pub(crate) type Wire<'t, 'd> = (&'t io::Seen<'t, 'd>, dope_fiber::Lent<'t>);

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
    disk: Option<file::Disk>,
    pub(crate) table: ask::Table<A::Asks<'d>>,
    stocks: Stocks<'d, A>,
    doors: Vec<run::Port<'d, A>>,
    pub(crate) pace: Option<around::Pace>,
    pub(crate) ids: around::Ids,
}

impl<'d, A: run::Server> Host<'d, A> {
    pub(crate) fn new(
        app: &'d A,
        (base, disk): (Base<'d, A>, Option<file::Disk>),
        doors: Vec<run::Port<'d, A>>,
        (peers, purse): (u32, &conn::Purse),
        seed: &random::Seed,
    ) -> Self {
        use dope_fiber::ask::Asks as _;
        Self {
            app,
            table: A::Asks::table(&base),
            base,
            disk,
            stocks: Stocks {
                stream: spare(purse),
                streams: keep::Stock::new(peers as usize),
                quic: spare(purse),
            },
            doors,
            pace: around::Pace::new::<A>(seed),
            ids: around::Ids::new(seed),
        }
    }

    pub const fn disk(&self) -> Option<file::Disk> {
        self.disk
    }

    pub(crate) fn port(&self, door: u8) -> Option<&run::Port<'d, A>> {
        self.doors.get(usize::from(door))
    }

    /// one turn of a page with its questions; behind it `back` for these
    #[inline(always)]
    pub(crate) fn turn<'t>(
        &'t mut self,
        (asks, used): (&'t mut A::Asks<'d>, &'t mut keep::Use),
        (seen, lent): Wire<'t, 'd>,
    ) -> dope_fiber::Turn<'t> {
        use dope_fiber::Gated as _;
        dope_fiber::Turn::new(seen, lent, self.base.gate(), (&self.table, asks), used)
    }

    #[inline(always)]
    pub(crate) fn back(&mut self, asks: &mut A::Asks<'d>) {
        use dope_fiber::ask::Asks as _;
        asks.back(&mut self.base);
    }
}

/// places of streams for reuse, bought before the doors open
fn spare<W, X>(purse: &conn::Purse) -> keep::Stock<keep::Slot<W, X>> {
    const MOST: usize = 1024;
    let size = keep::Slot::<W, X>::SIZE as u64;
    keep::Stock::new((purse.buy(MOST as u64 * size) / size) as usize)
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
