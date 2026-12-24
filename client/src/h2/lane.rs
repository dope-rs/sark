use crate::h2;
use dope::timer;
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use sark::{pack::rows, reply};
use std::{marker, ops, rc};

type Pool<Q> = crate::Pool<Q, crate::H2>;

/// what is kept of a request until its answer has ended
type Own<'d, Q> = (desk::Tag<'d, Pool<Q>>, h2::Gather);

const LOST: crate::Fault = crate::Fault::Link(desk::Miss::Lost);

/// one connection to an origin over HTTP/2, and all questions on it
pub struct Lane<'d, Q: crate::Request<crate::H2>, H, I, T> {
    origin: rc::Rc<crate::Origin>,
    talk: sark_h2::Client<Own<'d, Q>>,
    rows: Box<rows::Rows>,
    /// TLS agreed on another protocol
    is_alien: bool,
    is_met: bool,
    /// it has answered before
    is_used: bool,
    /// how long it may lie idle
    rest: timer::Due,
    due: timer::Due,
    host: marker::PhantomData<fn(&mut H, I, T)>,
}

impl<'d, Q: crate::Request<crate::H2>, H, I, T: layer::Client> conn::Kind<'d>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, Pool<Q>, T, I>,
{
    type Protocol = T::Wire<'d, Pool<Q>, Self>;
    type Intake = conn::Own<64>;
    type Door = desk::Dial<'d, Pool<Q>, I>;
    type Pace = Self;
    const BESIDE: bool = true;
}

impl<Q: crate::Request<crate::H2>, H, I, T> io::Pace for Lane<'_, Q, H, I, T> {
    const READ: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = Q::SEND;
    const SHUT: Option<timer::Span> = None;
}

impl<'d, Q: crate::Request<crate::H2>, H, I, T: layer::Client> layer::Secure<'d, T::Side>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, Pool<Q>, T, I>,
{
    const PIECE: usize = sark_h2::Client::<Own<'d, Q>>::RX;

    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, Q: crate::Request<crate::H2>, H, I, T: layer::Client> desk::Carry<'d, Pool<Q>>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, Pool<Q>, T, I>,
{
    fn blame(cause: io::Cause<&crate::Fault>) -> crate::Miss {
        cause.into()
    }
}

/// a request hears what has come for it
fn hear<'d, Q: crate::Request<crate::H2>>(
    event: sark_h2::Event<'_, '_, Own<'d, Q>>,
    desk: &mut desk::Desk<'d, Pool<Q>>,
) {
    match event {
        sark_h2::Event::Head((_, gather), status, lines) => gather.head(status, lines),
        sark_h2::Event::Part((_, gather), part) => gather.part(part),
        sark_h2::Event::End((tag, gather)) => match gather.whole() {
            Ok((info, text)) => tag.whole(desk, text, info),
            Err(why) => tag.lose(desk, crate::Miss::Open(why)),
        },
        sark_h2::Event::Cut((tag, gather), why) => {
            use sark_h2::Cut;
            let why = match why {
                Cut::Never(code) => {
                    return tag.fail(desk, crate::Miss::Unsent(crate::Fault::Reset(code)));
                }
                Cut::Reset(code) => crate::Fault::Reset(code),
                Cut::Long => crate::Fault::Limit(gather.limit),
                Cut::Wrong(why) => why.into(),
            };
            tag.lose(desk, crate::Miss::Open(why));
        }
    }
}

impl<'d, Q: crate::Request<crate::H2>, H, I, T: layer::Client> io::Protocol<'d>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, Pool<Q>, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, Pool<Q>>;
    type Work = ();
    type Load = reply::Owed;
    type Error = crate::Fault;
    /// one piece in use, one in transit
    const RX: usize = 2 * sark_h2::Client::<Own<'d, Q>>::RX;
    const TX: usize = sark_h2::Client::<Own<'d, Q>>::TX;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut H, _: &mut Self::Hold, from: io::Origin<'_>) -> Self {
        use crate::Wire as _;
        let own = &host.desk().own;
        Self {
            origin: own.origin.clone(),
            talk: sark_h2::Client::default(),
            rows: Box::default(),
            is_alien: own.origin.tls && from.alpn != Some(crate::H2::ALPN),
            is_met: false,
            is_used: false,
            rest: timer::Due::NONE,
            due: timer::Due::NONE,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: peer,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Fault> {
        if self.is_alien {
            return Err(crate::Fault::Alpn);
        }
        if let Err(step) = self.talk.begin(&mut peer.out) {
            return Ok(step.into());
        }
        let desk = host.desk();
        let code = match self.run(hold, desk, peer)? {
            Ok(pause) => return Ok(pause),
            Err(code) => code,
        };
        // it speaks no HTTP/2 that we know: it hears why, and nobody has an answer
        for (tag, _) in self.talk.drain() {
            use sark::Refusal;
            tag.lose(desk, crate::Miss::Open(Refusal::Bad.into()));
        }
        Ok(Self::bye(peer, code))
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        if self.due.is_none() {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(())
        }
    }
}

impl<'d, Q: crate::Request<crate::H2>, H, I, T> Lane<'d, Q, H, I, T> {
    /// says why, and ends
    fn bye<'w>(
        peer: &mut io::Io<'w, 'd, impl io::Out<'w, reply::Owed>>,
        code: sark_h2::Code,
    ) -> io::Pause {
        let _sent = peer.out.space().put(&sark_h2::Client::<()>::bye(code));
        io::Step::Close.into()
    }

    /// who has left gives his request up; the others go on
    fn left<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        hold: &mut desk::Lane<'d, Pool<Q>>,
        desk: &mut desk::Desk<'d, Pool<Q>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> Result<(), io::Step> {
        const RESET: usize = 13;
        while peer.out.space().spare() >= RESET {
            let Some(number) = hold.gone(desk) else {
                return Ok(());
            };
            let mine = self
                .talk
                .each()
                .find(|(_stream, (tag, _gather))| tag.number() == number);
            let Some(stream) = mine.map(|(stream, _own)| stream) else {
                continue;
            };
            if let Ok(Some((tag, _))) = self.talk.give(stream, &mut peer.out.space()) {
                tag.fail(desk, crate::Miss::Open(LOST));
            }
        }
        Err(peer.out.tide().full())
    }

    fn run<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        hold: &mut desk::Lane<'d, Pool<Q>>,
        desk: &mut desk::Desk<'d, Pool<Q>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> Result<Result<io::Pause, sark_h2::Code>, crate::Fault> {
        self.due = timer::Due::NONE;
        if let Err(step) = self.left(hold, desk, peer) {
            return Ok(Ok(step.into()));
        }
        loop {
            match self.talk.hear(peer, &mut self.rows) {
                Ok(Ok(event)) => {
                    self.is_used |= matches!(event, sark_h2::Event::End(_));
                    hear(event, desk);
                }
                Ok(Err(io::Step::Read)) => break,
                Ok(Err(step)) => return Ok(Ok(step.into())),
                Err(code) => return Ok(Err(code)),
            }
        }
        if self.talk.is_met() && !self.is_met {
            self.is_met = true;
            hold.clean(desk);
        }
        if peer.seen.ended {
            return if self.talk.is_empty() {
                Ok(Ok(io::Step::Close.into()))
            } else {
                Err(LOST)
            };
        }
        if self.talk.is_shut() {
            if self.talk.is_empty() {
                return Ok(Ok(io::Step::Close.into()));
            }
            // one that has never said a word was not reached, and is not dialled again at once
            if self.is_met {
                hold.last(desk);
            }
        }
        let asked = self.ask(hold, desk, peer)?;
        let pause = self.rest(hold, desk, peer);
        Ok(Ok(match asked {
            Err(step) if pause.step != io::Step::Close => step.into(),
            _ => pause,
        }))
    }

    /// the questions that wait, as many as may go out now
    fn ask<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        hold: &mut desk::Lane<'d, Pool<Q>>,
        desk: &mut desk::Desk<'d, Pool<Q>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> Result<Result<(), io::Step>, crate::Fault> {
        use dope_manifold::desk::Next;
        while self.talk.is_free()
            && let Some(Next::Query(pull)) = hold.pull(desk, peer.seen.wake())
        {
            use crate::{Wrong, h2::Out};
            use dope_manifold::io::Tide;
            use sark::Verb;
            let query = pull.ask().query;
            let whole = query.write(Out {
                block: self.talk.block(peer.out.space()),
                base: &self.origin.far,
            });
            let whole = match whole {
                Ok(whole) => whole,
                // it goes with the next page
                Err(Wrong::Space) if peer.out.tide() == Tide::Busy => {
                    return Ok(Err(io::Step::Room));
                }
                Err(why) => {
                    pull.refuse(why.into());
                    continue;
                }
            };
            query.sent(self.is_used);
            let limit = query.limit();
            let gather = h2::Gather::new(limit, whole.gzip);
            let is_bare = whole.verb == Verb::Head;
            let load = match whole.load.cloned() {
                Some(load) => Some(load.owe(&peer.seen)?),
                None => None,
            };
            let (tag, _) = pull.mark(usize::MAX);
            let own = (tag, gather);
            self.talk.asked(own, load, (limit, is_bare), peer.seen.now);
        }
        Ok(Ok(()))
    }

    /// what goes out of the bodies, and when the next turn is due
    fn rest<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        hold: &desk::Lane<'d, Pool<Q>>,
        desk: &mut desk::Desk<'d, Pool<Q>>,
        peer: &mut io::Io<'w, 'd, O>,
    ) -> io::Pause {
        let pause = self.talk.goes(peer);
        if pause.step != io::Step::Rest {
            self.rest = timer::Due::NONE;
            self.due = pause.due;
            return pause;
        }
        let now = peer.seen.now;
        if self.rest.is_none() {
            self.rest = now.after(desk.own.idle);
        } else if self.rest.is_past(now) {
            if !Q::WARM || hold.quit(desk).is_ok() {
                return Self::bye(peer, sark_h2::Code::Done);
            }
            self.rest = now.after(timer::Span::ms(1_000));
        }
        self.due = self.rest;
        io::Step::Rest.by(self.due)
    }
}
