use dope::{limit, queue, random, timer, wake};
use dope_manifold::{conn, io, keep, post, worker};
use dope_quic::{app, codec, endpoint, stream};
use dope_sys::socket::addr;
use o3::proof::region;
use sark::{head, reply, request};
use std::{borrow, cell, num, ops};

mod form;
mod hold;
mod log;
pub(crate) mod sip;
pub(crate) use hold::Hold;
pub(crate) use log::Log;
type Http = sark_h3::Server<Site, io::Public>;
type Slot<W> = keep::Slot<W, stream::Flow>;
type Task = keep::Plain<Kept>;
type Work = (keep::Plain<Option<sark_h3::Talk<head::Reads>>>, Task);
type Server<'d> = endpoint::Endpoint<'d, Http, { sark_h3::STREAMS + 1 }, 2>;
type Client<'d> = endpoint::Endpoint<'d, Peer, 100, 1>;
type First<'d> = post::Posts<'d, Server<'d>, worker::Zero, 64>;
type Next<'d> = worker::After<worker::Zero, First<'d>>;

/// what the guests of a play may fill
const PURSE: limit::Purse = limit::Purse {
    house: dope_test::HOUSE,
    line: num::NonZeroU32::MIN,
    tails: 0,
    windows: 0,
    pool: 64 << 20,
    workers: num::NonZeroU32::MIN,
};

/// `content-type: application/json`, a row of the static table
pub(crate) const JSON: &[u8] = b"\xee";

thread_local! {
    static ROUTES: cell::Cell<u32> = const { cell::Cell::new(0) };
}

struct Host<'d> {
    server: keep::Stock<Slot<Work>>,
    client: keep::Stock<Slot<()>>,
    wake: Option<wake::Wake<'d>>,
    parts: Vec<Part>,
    /// when each stream was begun
    since: Vec<(u64, timer::Tick)>,
    /// whose answers are not read, and until when
    deaf: (&'static [u64], timer::Due),
    log: Log,
}

/// what a stream has still to say, and whether it ends with it
struct Part {
    id: stream::Id,
    bytes: Vec<u8>,
    gone: usize,
    fin: bool,
}

impl keep::Lent<Slot<Work>> for Host<'_> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<Work>> {
        &mut self.server
    }
}

impl keep::Lent<Slot<()>> for Host<'_> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<()>> {
        &mut self.client
    }
}

impl worker::Host for Host<'_> {
    type Log = ();
}

/// what a page has between two turns
#[derive(Default)]
struct Kept {
    sip: sip::Sip,
    hold: Option<Hold>,
    drips: form::Drips,
}

struct Site;

const MEDIA: Option<request::Media> = Some(request::Media::Json);

#[derive(Clone, Copy)]
struct Page<'a, const READ: bool, const FLOW: bool>(&'a [u8]);

impl<'d> sark::App<'d> for Site {
    type Host = Host<'d>;
    type Work = Task;
    type Held = head::Reads;
    type Around = ();
    const PATHS: &'static head::Paths = &{
        use sark::{head::Path, request::Keys};
        const READS: bool = Keys::of::<Site, Both>().is_some();
        head::Paths::new(&[Path::new(0, "/both", READS)])
    };

    fn route<V: sark::Visit<'d, Self>>(
        verb: sark::Verb,
        path: head::Found<'_>,
        visit: V,
    ) -> V::Out {
        ROUTES.set(ROUTES.get() + 1);
        let path = path.text();
        match path {
            b"/flow" | b"/four" => visit.page(Page::<true, true>(path)),
            b"/skip" => visit.page(Page::<false, false>(path)),
            b"/miss" => visit.miss(sark::Refusal::Missing),
            b"/pile" => visit.page(Pile::<{ 4 << 20 }, false>),
            b"/heap" => visit.page(Pile::<{ 8 << 20 }, false>),
            b"/echo" => visit.page(Pile::<{ 8 << 20 }, true>),
            b"/any" => visit.page(Pile::<{ usize::MAX }, false>),
            b"/both" => visit.page(Both),
            b"/seen" => visit.page(Seen),
            [b'/', b'a', b's', b'/', digits @ ..] => visit.page(Told(digits)),
            [b'/', b's', b'i', b'p', b'/', rest @ ..] => {
                visit.page(sip::Sip::read(rest).expect("numbers"))
            }
            [b'/', b'f', b'o', b'r', b'm', b'/', rest @ ..] => {
                use crate::common::form::Form;
                visit.page(Form::read(rest).expect("numbers"))
            }
            [b'/', b'f', b'i', b'l', b'e', b'/', size @ ..] => {
                use crate::common::form::File;
                let size = str::from_utf8(size).expect("figures").parse();
                visit.page(File(size.expect("a number")))
            }
            [b'/', b'd', b'r', b'i', b'p', b'/', sizes @ ..] => {
                use crate::common::form::Drip;
                visit.page(Drip(sizes))
            }
            [b'/', b'h', b'o', b'l', b'd', b'/', rest @ ..] => {
                visit.page(hold::Page::read(rest).expect("numbers"))
            }
            _ if verb == sark::Verb::Connect => visit.miss(sark::Refusal::Missing),
            _ => visit.page(Page::<true, false>(path)),
        }
    }

    fn whole<V: sark::Again<'d, Self>>(held: Self::Held, _: V) -> V::Out {
        match held {}
    }

    fn is_out(_: &mut Host<'d>, keep::Plain(kept): &mut Task) -> bool {
        kept.hold.is_some()
    }

    fn poll<C: reply::Carrier>(
        _: &mut Host<'d>,
        seat: sark::Seat<'_, 'd, Task>,
        out: reply::Out<'_, C>,
    ) -> ops::ControlFlow<Option<timer::Due>, reply::Sent> {
        let hold = seat.work.0.hold.expect("a page that waits");
        hold.turn(seat.seen.now, out)
    }

    fn flow<'w, O: io::Out<'w, reply::Owed>, P: reply::Plan>(
        _: &mut Host<'d>,
        keep::Plain(kept): &mut Task,
        wire: &mut io::Io<'w, 'd, O>,
        pen: reply::Pen<'_, P>,
    ) -> ops::ControlFlow<io::Pause, reply::Sent> {
        use sark::Response as _;
        if !kept.sip.is_blank() {
            return kept.sip.turn(wire, pen);
        }
        if !kept.drips.is_blank() {
            return kept.drips.turn(wire, pen);
        }
        let word = match wire.input.take(4) {
            Some(word) => String::from_utf8_lossy(word).into_owned(),
            None if wire.seen.ended => "short".into(),
            None => return ops::ControlFlow::Break(io::Step::Read.into()),
        };
        ops::ControlFlow::Continue(word.send(reply::Out::new(pen, wire.out.space())))
    }
}

impl<'d, const READ: bool, const FLOW: bool> sark::Page<'d, Site> for Page<'_, READ, FLOW> {
    const ROUTE: &'static str = "/";
    const SHAPE: sark::Shape = sark::Shape {
        body: if READ { MEDIA } else { None },
        most: 12,
        reads: FLOW,
        ..sark::Shape::BLANK
    };
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn refuse<C: reply::Carrier>(
        _: &mut Host<'d>,
        request: &request::Request<'_>,
        refusal: sark::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        use sark::Response as _;
        if request.head.target.path == b"/own" {
            "own".send(out)
        } else {
            refusal.send(out)
        }
    }

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        host: &mut Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, Task>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::{
            Response as _,
            reply::{BLANK, Load},
        };
        host.log.calls += 1;
        assert_eq!(self.0, req.head.target.path);
        assert!(req.link.is_none(), "it does not write by itself");
        if self.0 == b"/four" {
            return ops::ControlFlow::Break(sark::Wait::NONE);
        }
        ops::ControlFlow::Continue(match self.0 {
            b"/x" => req.body.send(out),
            b"/ws" => sark::Refusal::Upgrade.send(out),
            b"/big" => out.load(&BLANK, Load::Fixed(&[42; 50000])),
            _ => "ok".send(out),
        })
    }
}

#[derive(sark::Query)]
struct Number {
    n: Option<u32>,
}

#[derive(sark::Headers)]
struct Line<'a> {
    x: Option<borrow::Cow<'a, str>>,
}

/// a number of the query, read out of its code, beside a line that is only lent
#[derive(Clone, Copy)]
struct Both;

impl<'d> sark::Page<'d, Site> for Both {
    const ROUTE: &'static str = "/both";
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const WAITS: bool = false;

    type Held = <(Number, Line<'static>) as head::Fields<'static>>::Held;
    type Asks<'a> = (Number, Line<'a>);

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, Task>>>,
        req: &request::Request<'a>,
        (number, line): <Self::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::{Response as _, request::Argument as _};
        let number = Number::take(req, number).map(|number| number.n);
        let line = Line::take(req, line).map(|line| line.x);
        let said = format!("{:?} {:?}", number.ok(), line.ok());
        ops::ControlFlow::Continue(said.send(out))
    }
}

/// its head as it sees it, with all lines
#[derive(Clone, Copy)]
struct Seen;

impl<'d> sark::Page<'d, Site> for Seen {
    const ROUTE: &'static str = "/seen";
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const WAITS: bool = false;

    type Held = <head::Lines<'static> as head::Fields<'static>>::Held;
    type Asks<'a> = head::Lines<'a>;

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, Task>>>,
        req: &request::Request<'a>,
        _: <Self::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::Response as _;
        ops::ControlFlow::Continue(format!("{:?}", req.head).send(out))
    }
}

/// a page that answers with the status its path names
#[derive(Clone, Copy)]
struct Told<'a>(&'a [u8]);

impl<'d> sark::Page<'d, Site> for Told<'_> {
    const ROUTE: &'static str = "/as/{status}";
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, Task>>>,
        _: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::Status;
        let code = str::from_utf8(self.0).expect("figures").parse();
        let status = Status::from_u16(code.expect("figures")).expect("status");
        ops::ControlFlow::Continue(out.status(status).blank())
    }
}

/// says how long its body was, or gives it back
#[derive(Clone, Copy)]
struct Pile<const MOST: usize, const ECHO: bool>;

impl<'d, const MOST: usize, const ECHO: bool> sark::Page<'d, Site> for Pile<MOST, ECHO> {
    const ROUTE: &'static str = "/pile";
    const SHAPE: sark::Shape = sark::Shape {
        body: MEDIA,
        most: MOST,
        ..sark::Shape::BLANK
    };
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Host<'d>,
        _: impl Into<Option<sark::Seat<'w, 'd, Task>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::Response as _;
        ops::ControlFlow::Continue(if ECHO {
            req.body.send(out)
        } else {
            req.body.len().to_string().send(out)
        })
    }
}

struct Peer {
    open: [u64; 2],
}

/// he waits for ever
struct Calm;

impl io::Pace for Calm {
    const IDLE: timer::Span = timer::Span::ms(86_400_000);
    const READ: timer::Span = Self::IDLE;
    const WAIT: timer::Span = Self::IDLE;
    const SEND: timer::Span = Self::IDLE;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 256;
}

impl<'d> io::Protocol<'d> for Peer {
    type Host = sark::Host<Host<'d>>;
    type Work = ();
    type Hold = app::Hold;
    type Error = codec::Varint;
    type Load = &'d [u8];
    const RX: usize = 32768;
    const TX: usize = 32768;
    const FIRST: bool = false;
    const DUPLEX: bool = true;

    fn open(_: &mut Self::Host, _: &mut app::Hold, _: io::Origin<'_>) -> Self {
        Self { open: [0; 2] }
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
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
        use dope_quic::stream::Dir;
        let host = &mut host.app;
        let id = hold.id;
        let mut full = None;
        if let Some(at) = host.parts.iter().position(|part| part.id == id) {
            use dope_manifold::io::Text;
            let part = &mut host.parts[at];
            let is_cut = part.bytes.is_empty() && !part.fin;
            let text = Text::Bytes(&part.bytes, &mut part.gone);
            full = wire.out.send(text).err();
            if full.is_none() {
                if part.fin {
                    wire.out.fin();
                }
                host.parts.remove(at);
            }
            if is_cut {
                hold.reset(42u8.into());
                return Ok(io::Step::Close.into());
            }
        }
        let (deaf, until) = host.deaf;
        if deaf.contains(&id.into()) && !until.is_past(wire.seen.now) {
            return Ok(match full {
                Some(step) => step.into(),
                None => io::Step::Wait.by(until),
            });
        }
        let count = wire.input.bytes().len();
        let data = wire.input.take(count).expect("input");
        if id.dir() == Dir::Uni {
            host.log.control.extend_from_slice(data);
        } else {
            let replies = &mut host.log.replies;
            let at = id.index() as usize;
            if replies.len() <= at {
                replies.resize_with(at + 1, Vec::new);
            }
            replies[at].extend_from_slice(data);
        }
        if wire.seen.ended {
            let (id, now) = (id.into(), wire.seen.now);
            let since = host.since.iter().find(|since| since.0 == id);
            let took = since.map_or(0, |since| now.since(since.1).get());
            host.log.ended.push((id, took));
            return Ok(io::Step::Wait.into());
        }
        Ok(full.unwrap_or(io::Step::Read).into())
    }
}

impl<'d> app::App<'d> for Peer {
    type Path = addr::Internet;
    type Pace = Calm;
    const STREAMS: [u16; 2] = [0, 8];
    const DATA: [u32; 2] = [65536, 262144];
    const DATAGRAM: u16 = 0;
    const MTU: u16 = 1452;

    fn run<I: post::Post<'d>>(
        &mut self,
        host: &mut Self::Host,
        conn: &mut app::Conn<'_, 'd, Self, I>,
    ) -> Result<timer::Due, io::Step> {
        host.app.wake = Some(conn.wake());
        let ids: Vec<_> = host.app.parts.iter().map(|part| part.id).collect();
        for id in ids {
            let next = &mut self.open[id.dir() as usize];
            if id.index() == *next {
                assert_eq!(conn.open(host, id.dir()), Some(id));
                *next += 1;
            } else {
                conn.call(id);
            }
        }
        Ok(timer::Due::NONE)
    }

    fn code(_: io::Cause<&codec::Varint>) -> codec::Varint {
        0x100u16.into()
    }

    fn reset(
        &mut self,
        host: &mut Self::Host,
        _: timer::Tick,
        id: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        host.app.log.resets.push((id.into(), code.get()));
        Ok(())
    }

    fn stop(
        &mut self,
        host: &mut Self::Host,
        _: timer::Tick,
        id: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        host.app.log.stops.push((id.into(), code.get()));
        Ok(())
    }

    fn closed(
        _: Option<Self>,
        host: &mut Self::Host,
        _: &app::Hold,
        end: app::Closed<Self::Error>,
    ) -> ops::ControlFlow<()> {
        let is_said = matches!(end, app::Closed::Peer { app: true, .. });
        let log = &host.app.log;
        let routes = ROUTES.get();
        assert!(
            is_said,
            "{end:?}, {routes} asked, {:?} {:?}",
            log.resets, log.ended
        );
        if let app::Closed::Peer { code, .. } = end {
            host.app.log.closed = Some(code.get());
        }
        ops::ControlFlow::Break(())
    }
}

struct Run {
    net: dope_test::play::Net,
    rounds: Vec<Vec<(u16, Vec<u8>, bool)>>,
    /// how long after a round the next one comes; none: when all of the last one has gone
    pace: Option<u64>,
    deaf: &'static [u64],
}

/// a step is a stream, its bytes and whether they are its last; no bytes that are not its last reset it
pub(crate) type Said<'a> = (u16, &'a [u8], bool);

/// a HEADERS frame of a request
pub(crate) fn ask(verb: &str, path: &str, fields: &[u8]) -> Vec<u8> {
    use dope_test::http3::Frame;
    let verbs = ["CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "POST"];
    let row = verbs.iter().position(|known| *known == verb);
    Frame::head(15 + row.expect("verb") as u8, path, fields)
}

/// each step when all of the one before it has gone
pub(crate) fn play(steps: &[Said<'_>]) -> Log {
    let rounds: Vec<_> = steps.chunks(1).collect();
    run(&rounds, (None, &[]), PURSE.pool)
}

/// the steps of a round at once, the next round when nothing moves any more
pub(crate) fn crowd(rounds: &[&[Said<'_>]]) -> Log {
    run(rounds, (Some(0), &[]), PURSE.pool)
}

/// the same over a server that has so much to lend
pub(crate) fn poor(pool: u64, rounds: &[&[Said<'_>]]) -> Log {
    run(rounds, (Some(0), &[]), pool)
}

/// as `crowd`, with so many milliseconds behind each round
pub(crate) fn paced(pace: u64, rounds: &[&[Said<'_>]]) -> Log {
    run(rounds, (Some(pace), &[]), PURSE.pool)
}

/// all steps at once, and the answers of these streams are not read for twenty seconds
pub(crate) fn deaf(streams: &'static [u64], steps: &[Said<'_>]) -> Log {
    run(&[steps], (Some(25_000), streams), PURSE.pool)
}

fn run(rounds: &[&[Said<'_>]], (pace, deaf): (Option<u64>, &'static [u64]), pool: u64) -> Log {
    use dope_sys::ring::{Depth, Plan};
    let sends = const {
        use std::num::NonZeroU8;
        NonZeroU8::new(32).expect("sends")
    };
    let mut store = (
        post::Rooms::new::<Server>(64, sends).expect("server"),
        post::Rooms::new::<Client>(64, sends).expect("client"),
        wake::Bell::new().expect("bell"),
        conn::Purse::new(
            limit::Purse { pool, ..PURSE },
            &random::Seed::from_bytes([7; 16]),
        ),
    );
    let plan = Plan {
        entries: Depth::fixed::<32>(),
        returns: Depth::fixed::<256>(),
        files: num::NonZeroU32::new(4).expect("files"),
    };
    let run = Run {
        net: dope_test::play::Net::new(),
        rounds: rounds
            .iter()
            .map(|steps| {
                let steps = steps.iter();
                let steps = steps.map(|&(id, bytes, fin)| (id, bytes.to_vec(), fin));
                steps.collect()
            })
            .collect(),
        pace,
        deaf,
    };
    queue::Ring::<dope_test::play::Engine>::mount(&plan, &mut store, run).expect("mount")
}

impl queue::Start<dope_test::play::Engine> for Run {
    type Store = (post::Rooms<64>, post::Rooms<64>, wake::Bell, conn::Purse);
    type Bed<'d> = (post::Bed<'d, worker::Zero>, post::Bed<'d, Next<'d>>);
    type Out = Log;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, dope_test::play::Engine>,
        _: region::Sprout<'d, ()>,
        (one, two, bell, purse): &'d mut Self::Store,
        (a, b): &'d mut Self::Bed<'d>,
    ) -> Log
    where
        Self: 'd,
    {
        use dope::wake::At;
        use dope_manifold::{chore::Idle, desk::Retry, worker::Wide};
        use dope_quic::endpoint::{Dial, Plan, Reset, Serve, Target};
        use dope_test::Cert;
        use dope_tls::{
            Trust,
            rustls::{
                self, ServerConfig,
                pki_types::{self, pem::PemObject as _},
            },
        };
        use sark::press::Press;
        use std::net::{Ipv4Addr, SocketAddr};
        let cert = pki_types::CertificateDer::from_pem_slice(Cert::TEXT.as_bytes()).expect("cert");
        let key = pki_types::PrivateKeyDer::from_pem_slice(Cert::KEY.as_bytes()).expect("key");
        let mut tls = ServerConfig::builder_with_provider(dope_tls::Server::provider().into())
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key)
            .expect("key");
        tls.alpn_protocols.push(b"h3".to_vec());
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).expect("cert");
        let ends =
            [1, 2].map(|port| addr::Internet::from(&SocketAddr::from(([127, 0, 0, 1], port))));
        let base = Plan {
            seed: random::Seed::from_bytes([1; 16]),
            worker: endpoint::Worker::ONE,
            serve: Some(Serve {
                tls: tls.into(),
                reset: Reset::new(b"test", "localhost").expect("reset"),
            }),
            dial: None,
            purse: Some(purse),
        };
        let server = Server::new(base).expect("server");
        let client = Client::new(Plan {
            seed: random::Seed::from_bytes([2; 16]),
            worker: endpoint::Worker::ONE,
            serve: None,
            dial: Some(Dial {
                tls: dope_tls::Client::config(Trust::Full(roots.into()), &[b"h3"], None)
                    .expect("tls"),
                targets: vec![Target {
                    path: ends[0],
                    name: Ipv4Addr::LOCALHOST.into(),
                    worker: None,
                }],
                retry: Retry::new(timer::Span::ms(200), timer::Span::ms(5000)),
            }),
            purse: None,
        })
        .expect("client");
        let mut now = dope_test::Clock::tick(0);
        let mut host = sark::Host::new(
            Host {
                server: keep::Stock::new(128),
                client: keep::Stock::new(100),
                wake: None,
                parts: Vec::new(),
                since: Vec::new(),
                deaf: (self.deaf, now.after(timer::Span::ms(20_000))),
                log: Log::default(),
            },
            Press::new(1).expect("press"),
            sark::Clock::new(now),
            1 << 20,
        );
        let slots = ring.files(2).expect("slots");
        let server = one
            .mount(a, ring, slots.at(0), server, &mut host)
            .expect("post");
        let client = two
            .mount(b, ring, slots.at(1), client, &mut host)
            .expect("post");
        let mut both = worker::Worker {
            ring,
            bell,
            kinds: (server, client),
            host,
        };
        bell.wake(0).wake();
        bell.wake(At::FIRST.after(First::BELLS)).wake();
        ROUTES.set(0);
        let net = self.net;
        let mut rounds = self.rounds.into_iter();
        let mut idle = Idle::NEW;
        let most = if self.pace.is_some() { 1 << 20 } else { 1024 };
        let mut next = now;
        for _ in 0..most {
            both.ring.enter(now, timer::Due::PAST);
            let ops::ControlFlow::Continue(due) = both.step(now, &mut idle).expect("step");
            both.ring.enter(now, timer::Due::PAST);
            let rest = due.rest(now);
            let mut busy = rest == timer::Span::ZERO;
            for from in 0..2 {
                use dope_test::play::What;
                while net.at(from + 1).is_flying(What::Packets) {
                    for (_, bytes) in net.mail(from + 1).batch(0, None).packets {
                        net.mail(2 - from).packet(Some(ends[from as usize]), &bytes);
                        busy = true;
                    }
                }
            }
            let host = &mut both.host.app;
            if host.log.closed.is_some() {
                break;
            }
            if !busy {
                now = dope_test::Clock::end(now, timer::Span::ms(1));
                let Some(wake) = host.wake else { continue };
                if self.pace.is_none() && !host.parts.is_empty() {
                    continue;
                }
                if now < next {
                    let left = next.since(now).get().min(rest.get());
                    now = dope_test::Clock::end(now, timer::Span::ms(left));
                    continue;
                }
                let is_over = |id| {
                    let is_cut = host.log.resets.iter().any(|reset| reset.0 == id);
                    is_cut || host.log.ended.iter().any(|end| end.0 == id)
                };
                let mut open = rounds.by_ref().map(|mut steps| {
                    steps.retain(|step| !is_over(step.0.into()));
                    steps
                });
                if let Some(steps) = open.find(|steps| !steps.is_empty()) {
                    for (id, bytes, fin) in steps {
                        host.since.push((id.into(), now));
                        host.parts.push(Part {
                            id: codec::Varint::from(id).into(),
                            bytes,
                            gone: 0,
                            fin,
                        });
                    }
                    next = dope_test::Clock::end(now, timer::Span::ms(self.pace.unwrap_or(0)));
                    wake.wake();
                } else if rest.get() > if self.pace.is_some() { 5000 } else { 50 } {
                    break;
                } else if self.pace.is_some() {
                    now = dope_test::Clock::end(now, rest);
                }
            }
        }
        let mut log = both.host.app.log;
        log.routes = ROUTES.get();
        log
    }
}
