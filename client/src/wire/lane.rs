use crate::wire::{self, read};
use dope::timer;
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use o3::data::bytes;
use sark::reply;
use std::{marker, ops, rc};

pub struct Lane<'d, Q: crate::Request, H, I, T> {
    origin: rc::Rc<crate::Origin>,
    asked: Option<(desk::Tag<'d, crate::Pool<Q>>, wire::read::Read)>,
    load: Option<bytes::Rest<reply::Owed>>,
    /// it has answered before
    is_used: bool,
    due: timer::Due,
    host: marker::PhantomData<fn(Q, &mut H, I, T)>,
}

impl<'d, Q: crate::Request, H, I, T> Lane<'d, Q, H, I, T> {
    fn go<'w>(&mut self, out: &mut impl io::Out<'w, reply::Owed>) -> io::Pause {
        if let Some(rest) = &mut self.load {
            use dope_manifold::io::Text;
            if let Err(step) = out.send(Text::Load(rest)) {
                return step.into();
            }
            self.load = None;
        }
        io::Step::Read.into()
    }
}

impl<'d, Q: crate::Request, H, I, T: layer::Client> conn::Kind<'d> for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, crate::Pool<Q>, T, I>,
{
    type Protocol = T::Wire<'d, crate::Pool<Q>, Self>;
    type Intake = conn::Own<64>;
    type Door = desk::Dial<'d, crate::Pool<Q>, I>;
    type Pace = Self;
    const BESIDE: bool = true;
}

impl<Q: crate::Request, H, I, T> io::Pace for Lane<'_, Q, H, I, T> {
    const READ: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = Q::SEND;
    const SHUT: Option<timer::Span> = None;
}

impl<'d, Q: crate::Request, H, I, T: layer::Client> layer::Secure<'d, T::Side>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, crate::Pool<Q>, T, I>,
{
    const PIECE: usize = read::WINDOW;

    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, Q: crate::Request, H, I, T: layer::Client> desk::Carry<'d, crate::Pool<Q>>
    for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, crate::Pool<Q>, T, I>,
{
    fn blame(cause: io::Cause<&crate::Fault>) -> crate::Miss {
        cause.into()
    }
}

impl<'d, Q: crate::Request, H, I, T: layer::Client> io::Protocol<'d> for Lane<'d, Q, H, I, T>
where
    H: layer::Lend<'d, crate::Pool<Q>, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, crate::Pool<Q>>;
    type Work = ();
    type Load = reply::Owed;
    type Error = crate::Fault;
    /// one piece in use, one in transit
    const RX: usize = 2 * read::WINDOW;
    const TX: usize = read::WINDOW;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut H, hold: &mut Self::Hold, _: io::Origin<'_>) -> Self {
        let desk = host.desk();
        hold.clean(desk);
        Self {
            origin: desk.own.origin.clone(),
            asked: None,
            load: None,
            is_used: false,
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
        use dope_manifold::desk::Next;
        let desk = host.desk();
        let ended = peer.seen.ended;
        let now = peer.seen.now;
        let idle = desk.own.idle;
        if let Some((tag, read)) = &mut self.asked {
            use dope_manifold::io::Tide;
            let order = tag.open(desk);
            let then = if order.is_left() {
                None
            } else {
                use crate::wire::read::Then;
                match read.feed(order, &mut peer.input, ended, idle)? {
                    Then::More if ended => {
                        use dope_manifold::desk::Miss;
                        return Err(crate::Fault::Link(Miss::Lost));
                    }
                    Then::More => return Ok(self.go(&mut peer.out)),
                    Then::Whole { info, kept, idle } => {
                        if let Some((tag, _)) = self.asked.take() {
                            match kept {
                                Some(bytes) => tag.whole(desk, bytes, info),
                                None => tag.done(desk, info),
                            }
                        }
                        idle
                    }
                }
            };
            if self.load.is_some() || peer.out.tide() != Tide::Clear {
                return Err(crate::Fault::Cut);
            }
            let Some(wait) = then else {
                return Ok(io::Step::Close.into());
            };
            self.is_used = true;
            self.due = now.after(wait);
        }
        if ended || !peer.input.is_empty() {
            return Ok(io::Step::Close.into());
        }
        if self.due.is_none() {
            self.due = now.after(idle);
        } else if self.due.is_past(now) {
            if !Q::WARM || hold.quit(desk).is_ok() {
                return Ok(io::Step::Close.into());
            }
            self.due = now.after(timer::Span::ms(1_000));
        }
        while let Some(Next::Query(pull)) = hold.pull(desk, peer.seen.wake()) {
            let query = pull.ask().query;
            use crate::Out;
            let whole = match query.write(Out::new(peer.out.space(), &self.origin)) {
                Ok(whole) => whole,
                Err(why) => {
                    pull.refuse(why.into());
                    continue;
                }
            };
            query.sent(self.is_used);
            let read = wire::read::Read::new(whole.verb, query.limit(), whole.gzip);
            self.due = timer::Due::NONE;
            self.load = match whole.load.cloned() {
                Some(load) => Some(load.owe(&peer.seen)?.into()),
                None => None,
            };
            self.asked = Some((pull.mark(usize::MAX).0, read));
            return Ok(self.go(&mut peer.out));
        }
        Ok(io::Step::Rest.by(self.due))
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        if self.due.is_none() {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(())
        }
    }
}
