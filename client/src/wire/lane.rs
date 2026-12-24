use crate::wire::{self, read};
use dope::timer;
use dope_manifold::{conn, desk, io};
use o3::data::bytes;
use sark::reply;
use std::{marker, ops, rc};

pub struct Lane<'d, Q: crate::Request, H, I> {
    origin: rc::Rc<crate::Origin>,
    asked: Option<(desk::Tag<'d, crate::Pool<Q>>, wire::read::Read)>,
    load: Option<bytes::Rest<reply::Load>>,
    /// it has answered before
    is_used: bool,
    due: timer::Due,
    host: marker::PhantomData<fn(Q, &mut H, I)>,
}

impl<'d, Q: crate::Request, H, I> Lane<'d, Q, H, I> {
    fn go<P: io::Io<'d, Peer = (), Load = reply::Load>>(&mut self, mut io: P) -> io::Answer<P> {
        if let Some(rest) = &mut self.load {
            if let Err(stall) = io.carry((), rest) {
                return io.again(stall);
            }
            self.load = None;
        }
        io.read()
    }
}

impl<'d, Q: crate::Request, H: desk::Lend<'d, crate::Pool<Q>, I>, I> conn::Kind<'d>
    for Lane<'d, Q, H, I>
{
    type Protocol = dope_tls::Wire<'d, dope_tls::Client, Self>;
    type Intake = conn::Own<64>;
    type Door = desk::Dial<'d, crate::Pool<Q>, I>;
    type Pace = Self;
    const BESIDE: bool = true;
}

impl<Q: crate::Request, H, I> io::Pace for Lane<'_, Q, H, I> {
    const READ: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = Q::SEND;
    const SHUT: Option<timer::Span> = None;
}

impl<'d, Q: crate::Request, H: desk::Lend<'d, crate::Pool<Q>, I>, I>
    dope_tls::Secure<'d, dope_tls::Client> for Lane<'d, Q, H, I>
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<dope_tls::Client> {
        host.desk().own.tls.clone()
    }
}

impl<'d, Q: crate::Request, H: desk::Lend<'d, crate::Pool<Q>, I>, I> desk::Carry<'d, crate::Pool<Q>>
    for Lane<'d, Q, H, I>
{
    fn blame(cause: io::Cause<&crate::Fault>) -> crate::Miss {
        use sark::Refusal;
        match cause {
            io::Cause::Native(code) => dope_manifold::desk::Miss::Refused(code).into(),
            io::Cause::Late => crate::Miss::Unsent(crate::Fault::Late),
            io::Cause::Protocol(why) => crate::Miss::Unsent(*why),
            io::Cause::Full => crate::Miss::Unsent(Refusal::Head.into()),
            _ => dope_manifold::desk::Miss::Lost.into(),
        }
    }
}

impl<'d, Q: crate::Request, H: desk::Lend<'d, crate::Pool<Q>, I>, I> io::Protocol<'d>
    for Lane<'d, Q, H, I>
{
    type Host = H;
    type Hold = desk::Lane<'d, crate::Pool<Q>>;
    type Work = ();
    type Load = reply::Load;
    type Error = crate::Fault;
    const RX: usize = read::WINDOW;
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

    fn turn<P: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        io::Turn {
            hold, host, mut io, ..
        }: io::Turn<'_, 'd, Self, P>,
    ) -> Result<io::Answer<P>, crate::Fault> {
        use dope_manifold::desk::Next;
        let desk = host.desk();
        let ended = io.is_ended();
        let now = io.now();
        let idle = desk.own.idle;
        if let Some((tag, read)) = &mut self.asked {
            let order = tag.open(desk);
            let then = if order.is_left() {
                None
            } else {
                use crate::wire::read::Then;
                match read.feed(order, io.input(), ended, idle)? {
                    Then::More if ended => {
                        return Err(crate::Fault::Link(dope_manifold::desk::Miss::Lost));
                    }
                    Then::More => return Ok(self.go(io)),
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
            if self.load.is_some() || !io.space().is_sent() {
                return Err(crate::Fault::Cut);
            }
            let Some(wait) = then else {
                return Ok(io.close());
            };
            self.is_used = true;
            self.due = now.after(wait);
        }
        if ended || !io.input().is_empty() {
            return Ok(io.close());
        }
        if self.due.is_none() {
            self.due = now.after(idle);
        } else if self.due.is_past(now) {
            if !Q::WARM || hold.quit(desk).is_ok() {
                return Ok(io.close());
            }
            self.due = now.after(timer::Span::ms(1_000));
        }
        while let Some(Next::Query(pull)) = hold.pull(desk, io.wake()) {
            let query = pull.ask().query;
            use crate::Out;
            let whole = match query.write(Out::new(io.space(), &self.origin)) {
                Ok(whole) => whole,
                Err(why) => {
                    pull.refuse(why.into());
                    continue;
                }
            };
            query.sent(self.is_used);
            let read = wire::read::Read::new(whole.verb, query.limit(), whole.gzip);
            self.due = timer::Due::NONE;
            self.load = whole.load.cloned().map(Into::into);
            self.asked = Some((pull.mark(usize::MAX).0, read));
            return Ok(self.go(io));
        }
        Ok(io.rest().by(self.due))
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        if self.due.is_none() {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(())
        }
    }
}
