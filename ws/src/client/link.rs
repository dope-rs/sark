use crate::client::{self, Law as _};
use dope::{timer, wake};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
    keep,
};
use std::{marker, ops};

pub struct Link<'d, H, I> {
    live: Option<Live<'d>>,
    host: marker::PhantomData<fn(&mut H, I)>,
}

struct Live<'d> {
    at: client::At,
    wake: wake::Wake<'d>,
    due: timer::Due,
    socket: client::Socket,
}

impl<'d, H: client::Hear<'d, I>, I> conn::Kind<'d> for Link<'d, H, I> {
    type Protocol = <H::Tls as layer::Client>::Wire<'d, client::Pool<H::Law>, Self>;
    type Intake = conn::Own<{ desk::LANES }>;
    type Door = desk::Dial<'d, client::Pool<H::Law>, I>;
    type Pace = client::Pool<H::Law>;
    const BESIDE: bool = true;
}

/// the settings of one connection of `H`
type Side<'d, H, I> = <<H as client::Hear<'d, I>>::Tls as layer::Client>::Side;

impl<'d, H: client::Hear<'d, I>, I> layer::Secure<'d, Side<'d, H, I>> for Link<'d, H, I> {
    fn tls(host: &mut H, hold: &mut Self::Hold, _: u8) -> Option<Side<'d, H, I>> {
        let at = client::At::new(host.desk(), hold)?;
        host.tls(at)
    }
}

impl<'d, H: client::Hear<'d, I>, I> desk::Carry<'d, client::Pool<H::Law>> for Link<'d, H, I> {
    fn blame(cause: io::Cause<&client::Over>) -> client::Over {
        use dope_manifold::desk::Miss;
        match cause {
            io::Cause::Protocol(why) => *why,
            io::Cause::Native(code) => Miss::Refused(code).into(),
            io::Cause::Late => client::Fault::Late.into(),
            io::Cause::Full => {
                use crate::ask::Wrong;
                Wrong::Space.into()
            }
            io::Cause::Peer | io::Cause::Layer => Miss::Lost.into(),
            io::Cause::Done | io::Cause::Spare => client::Over::Closed(None),
        }
    }
}

impl<'d, H: client::Hear<'d, I>, I> io::Protocol<'d> for Link<'d, H, I> {
    type Host = H;
    type Hold = desk::Lane<'d, client::Pool<H::Law>>;
    type Work = keep::Table<(), 1>;
    type Error = client::Over;
    type Load = &'d [u8];
    const RX: usize = {
        use crate::frame::SHORT;
        assert!(H::Law::RX >= SHORT as usize && H::Law::RX <= u32::MAX as usize - 32768);
        H::Law::RX
    };
    const TX: usize = {
        use crate::frame::PONG;
        assert!(
            H::Law::TX >= PONG,
            "a pong of 125 bytes fits into the window"
        );
        H::Law::TX
    };
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, _: io::Origin<'_>) -> Self {
        Self {
            live: None,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            hold,
            work,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, client::Over> {
        use dope_manifold::io::Step;
        let now = wire.seen.now;
        let work = work.keep();
        let Some(live) = &mut self.live else {
            use crate::client::Ask;
            let desk = host.desk();
            let due = now.after(H::Law::ANSWER);
            let place = client::At::new(desk, hold).zip(work.open(desk, due));
            let (at, member) = place.ok_or(client::Fault::Number)?;
            let (socket, key) =
                client::Socket::new(desk.own.keys.fork(), H::Law::MOST, Self::RX as u32);
            self.live = Some(Live {
                at,
                wake: member.wake(wire.seen.wake()),
                due,
                socket,
            });
            host.ask(at, Ask::new(wire.out.space(), key))?.end()?;
            return Ok(Step::Read.by(due));
        };
        let mut is_rung = false;
        if live.socket.is_open() {
            is_rung = live.due.is_past(now);
            if is_rung {
                live.due = timer::Due::NONE;
            }
            is_rung |= work.ready().is_some();
        }
        loop {
            use crate::client::Flow;
            let flow = if is_rung {
                let say = &mut live.socket.say(wire.out.space());
                host.call(live.at, now, live.wake, say)
            } else if host.is_busy() {
                return Ok(Step::Spent.by(live.due));
            } else {
                use crate::client::News;
                let mut space = wire.out.space();
                let news = match live.socket.hear(&mut wire.input, &mut space, &wire.seen) {
                    Ok(news) => news,
                    Err(stop) => return stop.pause(&mut wire.out, live.due),
                };
                if matches!(news, News::Open) {
                    hold.clean(host.desk());
                    live.due = timer::Due::NONE;
                }
                let say = &mut live.socket.say(space);
                host.hear(live.at, now, live.wake, news, say)
            };
            match flow {
                Flow::Go(due) => live.due = due,
                Flow::Renew if hold.quit(host.desk()).is_ok() => return Ok(Step::Close.into()),
                Flow::Renew => {}
                Flow::Close(code) => live.socket.close(code),
            }
            use std::mem::take;
            if !take(&mut is_rung) && wire.units.spend().is_err() {
                return Ok(Step::Spent.by(live.due));
            }
        }
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_some() && self.live.as_ref().is_some_and(|live| live.socket.is_open()) {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn end(self, host: &mut H, cause: io::Cause<client::Over>) {
        use dope_manifold::desk::Carry;
        if let Some(live) = self.live {
            let why = live.socket.over();
            let why = why.unwrap_or_else(|| Self::blame(cause.as_ref()));
            host.over(live.at, why);
        }
    }
}
