use crate::{talk, window};
use dope::{queue, timer};
use dope_manifold::{io, keep};
use sark::reply;
use std::num;

/// so many streams whose answer came first may stay for the end of their request
const HALF: usize = 16;

/// a row for each stream whose page was called
pub(crate) type Streams<'d, A> =
    keep::Streams<'d, crate::Talk<A>, crate::Talk<A>, { crate::STREAMS }>;

pub(crate) type Vacant<'t, 'd, A> =
    keep::Turned<'t, 'd, crate::Talk<A>, crate::Talk<A>, { crate::STREAMS }>;

pub(crate) type Row<'t, 'd, A> = keep::Stream<'t, 'd, crate::Talk<A>, crate::Talk<A>>;

pub(crate) type Slot<'d, A> = keep::Slot<<A as sark::App<'d>>::Work, crate::Talk<A>>;

/// what a connection keeps: the rows, and who waits for a body
pub(crate) type Work<'d, A> = (
    Streams<'d, A>,
    keep::Still<crate::Waits<<A as sark::App<'d>>::Held>>,
);

/// how far a connection is
pub(crate) enum Phase {
    /// its peer is gone, some pages end by themselves what they have begun
    Over,
    /// nothing is said yet; who opened it may have met its preface
    Start(Option<crate::Preface>),
    Preface,
    Settings(crate::Preface),
    Open,
    /// its peer opens no stream any more
    Drain,
    End(crate::Code),
}

/// what is left of a request that its peer has given up
pub(crate) enum Lost {
    Gone,
    /// its page ends by itself what it has begun
    Stays,
}

/// what has to go out before anything else
pub(crate) enum Part {
    /// the rest of a head, of the stream in this row
    Head(u8),
    Reset([u8; crate::Frame::HEAD + 4]),
}

/// what all streams of a connection share
pub struct Shared {
    pub(crate) settings: crate::Settings,
    pub(crate) trunk: window::Trunk,
    pub(crate) encoder: crate::Encoder,
    pub(crate) roll: crate::Roll,
    pub(crate) quota: sark::Quota,
    pub(crate) phase: Phase,
    pub(crate) part: Option<Part>,
    /// bodies have grown whose pages have not been asked since
    pub(crate) is_fed: bool,
}

impl Shared {
    pub(crate) fn new(met: Option<crate::Preface>) -> Self {
        Self {
            settings: crate::Settings::INITIAL,
            trunk: window::Trunk::default(),
            encoder: crate::Encoder::default(),
            roll: crate::Roll::default(),
            quota: sark::Quota::NEW,
            phase: Phase::Start(met),
            part: None,
            is_fed: false,
        }
    }

    /// what the peer says of itself, and by which steps the window of each stream moves
    pub(crate) fn hear(
        &mut self,
        rows: &[[u8; 6]],
    ) -> Result<impl Iterator<Item = (i32, i32)> + use<>, crate::Fault> {
        let (low, windows) = self.settings.read(rows)?;
        self.encoder.limit(low, self.settings.table);
        Ok(windows)
    }

    /// the longest frame of a body that may go out now
    pub(crate) fn most(&self, cap: &crate::Cap) -> usize {
        let both = self.trunk.cap.left().min(cap.left());
        both.min(self.settings.frame as usize)
    }

    /// what an answer on this stream is written with
    #[inline(always)]
    pub(crate) fn pen<'a>(
        &'a self,
        ink: &'a mut reply::Ink,
        (stream, most): (num::NonZeroU32, usize),
        offer: reply::Offer,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, crate::Plan<'a>> {
        let reply::Ink { press, clock } = ink;
        reply::Pen {
            terms: None,
            press: Some(press),
            carrier: crate::Plan {
                encoder: &self.encoder,
                date: clock.date(),
                stream,
                most,
                is_open: false,
            },
            offer,
            seen,
        }
    }

    pub(crate) fn spend(&mut self, cap: &mut crate::Cap, n: usize) {
        self.trunk.cap.spend(n);
        cap.spend(n);
    }

    /// a stream goes on, from now on it has a row
    pub(crate) fn enter<'t, 'd, A>(
        &mut self,
        stream: Vacant<'t, 'd, A>,
        own: talk::Stream,
    ) -> Row<'t, 'd, A>
    where
        A: sark::App<'d>,
        A::Host: keep::Lent<Slot<'d, A>>,
    {
        let id = own.id;
        let row = stream.stay(own.into());
        self.roll.enter(id, row.at as u8);
        row
    }

    /// an answer that did not go out whole waits in the row of its stream
    #[inline(never)]
    pub(crate) fn stay<'d, A>(
        &mut self,
        stream: Option<Vacant<'_, 'd, A>>,
        sent: reply::Sent,
        (asker, left): (talk::Asker, Option<u64>),
    ) -> crate::Went
    where
        A: sark::App<'d>,
        A::Host: keep::Lent<Slot<'d, A>>,
    {
        use sark::reply::More;
        let more = More::from(sent);
        let Some(stream) = stream else {
            if more.head != 0 {
                self.encoder.lost();
            } else {
                self.encoder.sent();
            }
            return crate::Went::Cut(crate::Code::Cancel);
        };
        self.encoder.sent();
        self.trunk.cap.spend(more.near);
        let state = crate::State::follow(more, crate::State::Close);
        let own = talk::Stream::new(asker, (left, self.settings.window), state);
        crate::Went::Open(self.enter(stream, own).at as u32)
    }

    pub(crate) fn leave<'d, A>(
        &mut self,
        stream: num::NonZeroU32,
        work: &mut Streams<'d, A>,
        host: &mut sark::Host<A::Host>,
    ) where
        A: sark::App<'d>,
        A::Host: keep::Lent<Slot<'d, A>>,
    {
        if let Some(at) = self.roll.leave(stream) {
            work.close(at.into(), host);
        }
    }

    pub(crate) fn lose<'d, A, T>(
        &mut self,
        at: u8,
        work: &mut Streams<'d, A>,
        host: &mut sark::Host<A::Host>,
    ) -> Lost
    where
        A: sark::App<'d>,
        T: io::Pace,
        A::Host: keep::Lent<Slot<'d, A>>,
    {
        use sark::Gone;
        let Some(mut row) = work.at(at.into()) else {
            return Lost::Gone;
        };
        let own = &mut row.own.own;
        if matches!(own.state, crate::State::Left(_)) {
            return Lost::Stays;
        }
        let Some(left) = Gone::new::<A, T>(&mut host.app, row.live.work()) else {
            let id = own.id;
            self.leave::<A>(id, work, host);
            return Lost::Gone;
        };
        own.state = crate::State::Left(left);
        own.come.is_last = true;
        own.id = self.roll.hide(own.id);
        Lost::Stays
    }

    /// its answer came first: the stream stays for the end of its request, if not too many do
    pub(crate) fn early(&mut self, stream: num::NonZeroU32, near: usize) -> crate::Went {
        if self.roll.half.len() == HALF {
            return crate::Went::Cut(crate::Code::Done);
        }
        let mut cap = crate::Cap::new(self.settings.window);
        cap.spend(near);
        self.roll.half.enter(stream, cap);
        crate::Went::Done
    }

    /// a stream is over before its time, the frame that says so may have to wait
    pub(crate) fn cut(
        &mut self,
        stream: num::NonZeroU32,
        code: crate::Code,
        space: &mut queue::Space<'_>,
        now: timer::Tick,
    ) -> Result<Result<(), queue::Full>, crate::Fault> {
        if code != crate::Code::Done {
            use sark::Cost;
            self.quota.charge(Cost::Broken, now)?;
        }
        self.roll.cut(stream);
        let frame = crate::Frame::reset(stream, code);
        let sent = space.put(&frame);
        if sent.is_err() {
            self.part = Some(Part::Reset(frame));
        }
        Ok(sent)
    }
}
