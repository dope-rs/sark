use crate::common;
use dope::{native, timer};
use dope_manifold::{io, keep, post, worker};
use dope_quic::{app, codec, endpoint, stream};
use dope_sys::socket::addr;
use dope_test::http3;
use std::{net, ops, path};

type Slot = keep::Slot<keep::Plain<()>, stream::Flow>;
type Client<'d> = endpoint::Endpoint<'d, Link, 128, 64>;
type Kinds<'d> = post::Posts<'d, Client<'d>, worker::Zero, 1024>;

struct Host {
    stock: keep::Stock<Slot>,
    talks: Vec<common::Talk>,
    is_over: bool,
}

impl worker::Host for Host {
    type Log = ();
}

impl keep::Lent<Slot> for Host {
    fn stock(&mut self) -> &mut keep::Stock<Slot> {
        &mut self.stock
    }
}

#[derive(Default)]
struct Link {
    is_open: bool,
    ids: Vec<stream::Id>,
}

impl<'d> io::Protocol<'d> for Link {
    type Host = Host;
    type Work = keep::Plain<()>;
    type Hold = app::Hold;
    type Load = &'d [u8];
    type Error = codec::Varint;
    const RX: usize = 16384;
    const TX: usize = 16384;
    const FIRST: bool = false;
    const DUPLEX: bool = true;

    fn open(_: &mut Host, _: &mut app::Hold, _: io::Origin<'_>) -> Self {
        Self::default()
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            hold,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        let count = wire.input.bytes().len();
        let bytes = wire.input.take(count).expect("all of it");
        if hold.id.dir() == stream::Dir::Uni {
            use dope_quic::stream::Side;
            if hold.id.side() == Side::Client {
                assert!(wire.out.space().put(&[0, 4, 0]).is_ok());
            }
            return Ok(io::Step::Rest.into());
        }
        let talk = &mut host.talks[hold.id.index() as usize];
        talk.said.extend_from_slice(bytes);
        if talk.is_cut {
            const CANCELLED: u16 = 0x10c;
            hold.stop(CANCELLED.into());
            talk.end = Some(Err(CANCELLED.into()));
            return Ok(io::Step::Close.into());
        }
        if talk.at < talk.wire.len() {
            use dope_manifold::io::Text;
            let text = Text::Bytes(&talk.wire, &mut talk.at);
            if let Err(step) = wire.out.send(text) {
                return Ok(step.into());
            }
            wire.out.fin();
        }
        if !wire.seen.ended {
            return Ok(io::Step::Read.into());
        }
        talk.end = Some(Ok(()));
        Ok(io::Step::Close.into())
    }
}

impl<'d> app::App<'d> for Link {
    type Path = addr::Internet;
    type Pace = io::Public;
    const STREAMS: [u16; 2] = [0, 8];
    const DATA: [u32; 2] = [1 << 20, 4 << 20];
    const DATAGRAM: u16 = 0;
    const MTU: u16 = 1452;

    fn run<I: post::Post<'d>>(
        &mut self,
        host: &mut Host,
        conn: &mut app::Conn<'_, 'd, Self, I>,
    ) -> Result<timer::Due, io::Step> {
        if !self.is_open {
            conn.open(host, stream::Dir::Uni).expect("control");
            self.is_open = true;
        }
        while self.ids.len() < host.talks.len()
            && let Some(id) = conn.open(host, stream::Dir::Bi)
        {
            self.ids.push(id);
        }
        for (id, talk) in self.ids.iter().zip(&host.talks) {
            if talk.is_cut && talk.end.is_none() {
                conn.call(*id);
            }
        }
        if host.is_over {
            conn.close(256u16.into());
        }
        Ok(conn.now().after(timer::Span::ms(2)))
    }

    fn reset(
        &mut self,
        host: &mut Host,
        _: timer::Tick,
        id: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        host.talks[id.index() as usize].end = Some(Err(code.get()));
        Ok(())
    }

    /// a server that reads no more: this client lets go of its answer too
    fn stop(
        &mut self,
        host: &mut Host,
        _: timer::Tick,
        id: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        host.talks[id.index() as usize].end = Some(Err(code.get()));
        Ok(())
    }

    fn code(_: io::Cause<&Self::Error>) -> codec::Varint {
        256u16.into()
    }

    fn closed(
        _: Option<Self>,
        host: &mut Host,
        _: &app::Hold,
        end: app::Closed<Self::Error>,
    ) -> ops::ControlFlow<()> {
        assert!(host.is_over, "{end:?}");
        ops::ControlFlow::Break(())
    }
}

struct Stock(post::Rooms<1024>);

impl dope_test::Stock for Stock {
    type Bed<'d> = post::Bed<'d, worker::Zero>;
}

/// one connection of HTTP/3 to a server, turned by its test
pub struct Far<'r, 'd>(worker::Worker<'r, 'd, Kinds<'d>>);

impl<'r, 'd> Far<'r, 'd> {
    /// dials `door`, that of one worker if he is named, for as long as the test runs
    pub fn open<T>(
        door: net::SocketAddr,
        cert: &path::Path,
        worker: Option<endpoint::Worker>,
        test: impl FnOnce(Far<'_, '_>) -> T,
    ) -> T {
        use dope_sys::ring::{Depth, Plan};
        use dope_test::Stock as _;
        use std::num::{NonZeroU8, NonZeroU32};
        let plan = Plan {
            entries: Depth::fixed::<4096>(),
            returns: Depth::fixed::<16384>(),
            files: NonZeroU32::new(4).expect("files"),
        };
        let sends = NonZeroU8::new(128).expect("sends");
        let rooms = post::Rooms::new::<Client>(4096, sends).expect("rooms");
        Stock(rooms).open::<native::Engine, _>(&plan, |site| {
            test(Far::new(site, Self::dial(door, cert, worker)))
        })
    }

    fn dial<'x>(
        door: net::SocketAddr,
        cert: &path::Path,
        worker: Option<endpoint::Worker>,
    ) -> endpoint::Plan<'x, addr::Internet> {
        use dope::random::Seed;
        use dope_manifold::desk::Retry;
        use dope_quic::endpoint::{Dial, Target};
        use dope_tls::Trust;
        let roots = Trust::roots(Some(cert)).expect("the certificate");
        let target = Target {
            path: addr::Internet::from(&door),
            name: door.ip().into(),
            worker,
        };
        endpoint::Plan {
            seed: Seed::new().expect("seed"),
            worker: endpoint::Worker::ONE,
            serve: None,
            dial: Some(Dial {
                tls: dope_tls::Client::config(roots, &[b"h3"], None).expect("config"),
                targets: vec![target],
                retry: Retry::new(timer::Span::ms(20), timer::Span::ms(5_000)),
            }),
            purse: None,
        }
    }

    fn new(
        site: dope_test::Site<'r, 'd, Stock, native::Engine>,
        plan: endpoint::Plan<'d, addr::Internet>,
    ) -> Self {
        use dope::datagram::Quic;
        use std::{num::NonZeroU16, os::fd::AsFd as _};
        let count = NonZeroU16::MIN;
        let bind = Quic { count, ahead: 0 }.bind(([127, 0, 0, 1], 0).into());
        let (sockets, _) = bind.expect("a port");
        let slot = site.ring.files(1).expect("files").at(0);
        site.ring
            .install(slot, sockets[0].as_fd())
            .expect("install");
        let client = Client::new(plan).expect("endpoint");
        let mut host = Host {
            stock: keep::Stock::new(256),
            talks: Vec::new(),
            is_over: false,
        };
        let Stock(rooms) = site.store;
        let kinds = rooms.mount(site.bed, site.ring, slot, client, &mut host);
        site.bell.wake(0).wake();
        Self(worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("mount"),
            host,
        })
    }

    /// `wire` on a stream of its own, whose number comes back
    pub fn ask(&mut self, wire: Vec<u8>) -> usize {
        let talks = &mut self.0.host.talks;
        talks.push(common::Talk {
            wire,
            ..common::Talk::default()
        });
        talks.len() - 1
    }

    /// nobody wants this one any more
    pub fn cut(&mut self, at: usize) {
        self.0.host.talks[at].is_cut = true;
    }

    /// all of them end with their connection
    pub const fn close(&mut self) {
        self.0.host.is_over = true;
    }

    /// one pass, and a millisecond of rest at most
    pub fn turn(&mut self) {
        use dope_manifold::chore::Idle;
        let now = self.0.ring.now();
        let mut idle = Idle::NEW;
        let ops::ControlFlow::Continue(due) = self.0.step(now, &mut idle).expect("step");
        self.0
            .ring
            .enter(now, due.min(now.until(timer::Span::ms(1))));
    }

    /// turns until this one is over
    pub fn end(&mut self, at: usize) -> &common::Talk {
        use std::time::Instant;
        let begun = Instant::now();
        while self.0.host.talks[at].end.is_none() {
            use crate::common::LATE;
            assert!(begun.elapsed() < LATE, "{at} stands");
            self.turn();
        }
        &self.0.host.talks[at]
    }

    /// what it was answered
    pub fn answer(&mut self, at: usize) -> http3::Answer {
        let talk = self.end(at);
        assert_eq!(talk.end, Some(Ok(())));
        http3::Answer::read(&talk.said).expect("an answer")
    }
}
