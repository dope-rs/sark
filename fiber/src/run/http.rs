use crate::run;
use dope_manifold::{
    io::{self, layer},
    keep,
};
use dope_sys::socket::addr;
use sark::reply;
use std::{convert, ops};

type One<S> = sark_h1::Server<S, run::Limits<S>>;
type Two<S> = sark_h2::Server<S, run::Limits<S>>;

pub enum Http<S> {
    New(u8, Option<addr::Internet>),
    One(One<S>),
    Two(Box<Two<S>>),
}

const fn most(one: usize, two: usize) -> usize {
    if one > two { one } else { two }
}

/// what the TLS of a server has set for one connection
type Side<'d, S> = <<S as run::Server>::Tls as layer::Server>::Side<'d>;

impl<'d, S: run::Server> layer::Secure<'d, Side<'d, S>> for Http<S> {
    const PIECE: usize = {
        use dope_manifold::io::Protocol as _;
        most(One::<S>::RX, Two::<S>::RX)
    };

    fn tls(host: &mut Self::Host, (): &mut (), door: u8) -> Option<Side<'d, S>> {
        host.app.port(door)?.tls.clone()
    }
}

impl<S> Http<S> {
    /// the first bytes say which of the two it is, and that one has the turn
    #[cold]
    fn begin<'w, 'd, O: io::Out<'w, reply::Owed>>(
        &mut self,
        from: io::Origin<'_>,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, convert::Infallible>
    where
        S: run::Server,
    {
        use dope_manifold::io::{Protocol as _, Step};
        use sark_h2::Preface;
        use std::task::Poll;
        let is_empty = turn.io.input.is_empty();
        *self = match Preface::take(&mut turn.io.input) {
            Poll::Ready(None) => Self::One(One::open(turn.host, turn.hold, from)),
            Poll::Ready(met) => Self::Two(Box::new(Two::start(from, met))),
            Poll::Pending if turn.io.seen.ended => return Ok(Step::Close.into()),
            Poll::Pending if is_empty => return Ok(Step::Rest.into()),
            Poll::Pending => return Ok(Step::Read.into()),
        };
        self.turn(turn)
    }
}

impl<'d, S: run::Server> io::Protocol<'d> for Http<S> {
    type Host = sark::Host<crate::Host<'d, S>>;
    type Hold = ();
    type Work = (
        <One<S> as io::Protocol<'d>>::Work,
        keep::Lazy<<Two<S> as io::Protocol<'d>>::Work>,
    );
    type Load = reply::Owed;
    type Error = convert::Infallible;

    /// one piece in use, one in transit
    const RX: usize = 2 * <Self as layer::Secure<'d, Side<'d, S>>>::PIECE;
    const TX: usize = most(One::<S>::TX, Two::<S>::TX);
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(host: &mut Self::Host, hold: &mut (), from: io::Origin<'_>) -> Self {
        let is_told = from.alpn == Some(b"h2");
        if is_told || host.app.port(from.door).is_some_and(|port| port.is_two) {
            Self::Two(Box::new(Two::open(host, hold, from)))
        } else if from.alpn.is_some() {
            Self::One(One::open(host, hold, from))
        } else {
            Self::New(from.door, from.peer)
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, convert::Infallible> {
        match self {
            Self::One(http) => http.turn(io::Turn {
                hold: turn.hold,
                work: turn.work.one(),
                host: turn.host,
                io: turn.io,
            }),
            Self::Two(http) => {
                use dope_manifold::keep::Work;
                http.turn(io::Turn {
                    hold: turn.hold,
                    work: Work::Kept(turn.work.keep().1.lend(turn.host)),
                    host: turn.host,
                    io: turn.io,
                })
            }
            Self::New(door, peer) => {
                let from = io::Origin {
                    door: *door,
                    peer: *peer,
                    alpn: None,
                    leaf: None,
                };
                self.begin(from, turn)
            }
        }
    }

    fn is_duplex(&self) -> bool {
        match self {
            Self::New(..) => false,
            Self::One(http) => http.is_duplex(),
            Self::Two(http) => http.is_duplex(),
        }
    }

    fn lost(
        &mut self,
        hold: &mut (),
        work: &mut Self::Work,
        host: &mut Self::Host,
    ) -> ops::ControlFlow<()> {
        match self {
            Self::New(..) => ops::ControlFlow::Break(()),
            Self::One(http) => http.lost(hold, &mut work.0, host),
            Self::Two(http) => match work.1.get() {
                Some(two) => http.lost(hold, two, host),
                None => ops::ControlFlow::Break(()),
            },
        }
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        match self {
            Self::New(..) => ops::ControlFlow::Break(()),
            Self::One(http) => http.late(work.map(|(one, _two)| one)),
            Self::Two(http) => http.late(work.and_then(|(_one, two)| two.get())),
        }
    }
}
