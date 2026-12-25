use dope::{queue, timer, wake};
use dope_manifold::{conn, io, keep, worker};
use dope_test::alloc;
use o3::proof::region;
use sark::{Response as _, files, head, reply, request};
use std::{net, ops, rc};

pub mod fields;
pub mod table;

pub struct Hand {
    stock: keep::Stock<keep::Slot<keep::Plain<Job>, sark_h2::Talk<Hand>>>,
    span: Option<alloc::Span>,
    /// what `/pour?drip` reads in one turn, and what all of them have read
    drip: usize,
    read: usize,
}

impl Hand {
    pub fn host(now: timer::Tick) -> sark::Host<Self> {
        use sark::{Clock, Spare, press::Press};
        let app = Self {
            stock: keep::Stock::new(8),
            span: None,
            drip: 0,
            read: 0,
        };
        let press = Press::new(1).expect("press");
        sark::Host::new(app, press, Clock::new(now), Spare::ROOM)
    }
}

impl worker::Host for Hand {
    type Log = ();
}

impl keep::Lent<keep::Slot<keep::Plain<Job>, sark_h2::Talk<Hand>>> for Hand {
    fn stock(&mut self) -> &mut keep::Stock<keep::Slot<keep::Plain<Job>, sark_h2::Talk<Hand>>> {
        &mut self.stock
    }
}

/// how an answer in pieces ends: as it should, in an error, or with lines behind its body
#[derive(Clone, Copy)]
pub enum End {
    Well,
    Lost,
    Told,
}

#[derive(Default)]
pub enum Job {
    #[default]
    Wait,
    Ready,
    Flow(rc::Rc<sark::Link>, End),
    Send(End),
    Late(rc::Rc<sark::Link>, usize),
    Disk,
    Never,
    /// so much of a text when that moment is past, behind so many fields
    Doze(sark::Due, usize, usize),
    /// answers at that moment, whoever has left
    Will(sark::Due),
    Body(rc::Rc<head::Kept>),
    /// does it read by drops, and how much has it read
    Pour(bool, usize),
}

#[derive(Clone, Copy)]
struct Page<const BODY: bool, const FLOW: bool, const WAIT: bool>;

impl<'d, const BODY: bool, const FLOW: bool, const WAIT: bool> sark::Page<'d, Hand>
    for Page<BODY, FLOW, WAIT>
{
    const ROUTE: &'static str = "test";
    const WAITS: bool = WAIT;

    type Held = head::Own<()>;
    type Asks<'a> = ();
    const SHAPE: sark::Shape = sark::Shape {
        body: if BODY {
            Some(request::Media::Any)
        } else {
            None
        },
        most: 128 << 10,
        reads: FLOW,
        writes: FLOW,
        ..sark::Shape::BLANK
    };

    fn refuse<C: reply::Carrier>(
        _: &mut Hand,
        request: &request::Request<'_>,
        refusal: sark::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        out.status(refusal.status()).write(request.head.target.path)
    }

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        hand: &mut Hand,
        seat: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::Text;
        let path = req.head.target.path;
        if path == b"/wake" {
            return resume(seat, req, out);
        }
        let size = std::str::from_utf8(req.head.target.query).unwrap_or_default();
        let size: usize = size.parse().unwrap_or_default();
        if let Some(link) = req.link {
            seat.into().expect("flow").work.0 = match path {
                b"/late" => Job::Late(link.clone(), 1),
                b"/long" => Job::Late(link.clone(), 1500),
                b"/lost" => Job::Flow(link.clone(), End::Lost),
                b"/told" => Job::Flow(link.clone(), End::Told),
                _ => Job::Flow(link.clone(), End::Well),
            };
            return ops::ControlFlow::Break(sark::Wait::NONE);
        }
        ops::ControlFlow::Continue(match path {
            b"/drip" => {
                hand.drip = size;
                out.write(hand.read.to_string().as_str())
            }
            b"/meter" => {
                let span = hand.span.replace(alloc::Span::begin());
                let bytes = span.map_or(0, |s| s.finish().bytes);
                out.write(bytes.to_be_bytes().as_slice())
            }
            b"/echo" => req.body.send(out),
            b"/wait" => {
                let seat = seat.into().expect("wait");
                seat.work.0 = Job::Ready;
                seat.seen.wake().wake();
                return ops::ControlFlow::Break(sark::Wait::NONE);
            }
            b"/never" => {
                seat.into().expect("never").work.0 = Job::Never;
                return ops::ControlFlow::Break(sark::Wait::NONE);
            }
            b"/doze" | b"/nod" => {
                let seat = seat.into().expect("doze");
                let due = seat.seen.now.after(timer::Span::ms(10));
                let fields = if path == b"/nod" { 1500 } else { 0 };
                seat.work.0 = Job::Doze(due, size, fields);
                return ops::ControlFlow::Break(sark::Wait { due, kept: None });
            }
            b"/will" => {
                let seat = seat.into().expect("will");
                let due = seat.seen.now.after(timer::Span::ms(10));
                seat.work.0 = Job::Will(due);
                return ops::ControlFlow::Break(sark::Wait { due, kept: None });
            }
            b"/disk" => {
                use dope::file::path::Relative;
                use sark::files::{Body, Far, Form, Tag};
                use std::fs::File;
                seat.into().expect("disk").work.0 = Job::Disk;
                let [root, null] =
                    ["/dev", "/dev/null"].map(|path| File::open(path).expect("open"));
                let name = Relative::parse(b"null").expect("a name").into();
                let far = Far::new(rc::Rc::new(root.into()), name, 5);
                let _held = far.share(rc::Rc::new(null.into()));
                let form = Form {
                    tag: Tag::stamp([0; 4]),
                    body: Body::Far(far),
                };
                let file = rc::Rc::new(files::Asset::new("null", 0, form, [None, None]));
                file.send(out.with(fields::Fields(20)))
            }
            b"/big" => vec![12u8; 100_000].send(out),
            b"/list" => out.json(&vec![u32::MAX; size]),
            b"/bare" => {
                let status = match size {
                    204 => sark::Status::NO_CONTENT,
                    _ => sark::Status::NOT_MODIFIED,
                };
                out.status(status).write("a body")
            }
            b"/break" => {
                use fields::Broken;
                let status = sark::Status::from_u16(size as u16).expect("a status");
                out.json(&Broken(status))
            }
            b"/fill" => vec![7u8; size].send(out),
            b"/tail" => out.trailers(fields::Done).write(vec![7u8; size].as_slice()),
            b"/term" => out.trailers(fields::Fields(size)).write("done"),
            b"/toll" => {
                let lines = (fields::Done, fields::Fields(size));
                out.trailers(lines).write("done")
            }
            b"/text" => (fields::Fields(1), Text(1234567u32)).send(out),
            b"/spill" => (fields::Fields(1500), "tail").send(out),
            b"/done" => out.trailers(fields::Done).write("done"),
            _ => "ok".send(out),
        })
    }
}

/// answers what `/echo` and `/wake` answer, and has no use for its head
#[derive(Clone, Copy)]
struct Keep<const WAIT: bool>;

impl<'d, const WAIT: bool> sark::Page<'d, Hand> for Keep<WAIT> {
    const SHAPE: sark::Shape = <Page<true, false, false> as sark::Page<'d, Hand>>::SHAPE;
    const ROUTE: &'static str = "test";
    const WAITS: bool = WAIT;
    const HOLDS: bool = true;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn hold(self, held: Self::Held) -> Option<(bool, Self::Held)> {
        Some((WAIT, held))
    }

    fn refuse<C: reply::Carrier>(
        _: &mut Hand,
        _: &request::Request<'_>,
        refusal: sark::Refusal,
        out: reply::Out<'_, C>,
    ) -> reply::Sent {
        let path = if WAIT { b"/wake" } else { b"/echo" };
        out.status(refusal.status()).write(path.as_slice())
    }

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Hand,
        seat: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        if WAIT {
            return resume(seat, req, out);
        }
        ops::ControlFlow::Continue(req.body.send(out))
    }
}

fn resume<'w, 'd: 'w, C: reply::Carrier>(
    seat: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
    req: &request::Request<'_>,
    out: reply::Out<'_, C>,
) -> ops::ControlFlow<sark::Wait, reply::Sent> {
    let seat = seat.into().expect("a row");
    match req.keep(seat.seen) {
        Ok(kept) => seat.work.0 = Job::Body(kept),
        Err(refusal) => return ops::ControlFlow::Continue(refusal.send(out)),
    }
    seat.seen.wake().wake();
    ops::ControlFlow::Break(sark::Wait::NONE)
}

/// reads its body as it comes and says at the end how much it was, with `?drip` by drops of what `/drip` said last
#[derive(Clone, Copy)]
struct Pour;

impl<'d> sark::Page<'d, Hand> for Pour {
    const SHAPE: sark::Shape = sark::Shape {
        body: Some(request::Media::Any),
        most: 64 << 20,
        reads: true,
        ..sark::Shape::BLANK
    };
    const ROUTE: &'static str = "pour";
    const WAITS: bool = true;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Hand,
        seat: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
        req: &request::Request<'a>,
        (): (),
        _: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        let is_slow = req.head.target.query == b"drip";
        seat.into().expect("a row").work.0 = Job::Pour(is_slow, 0);
        ops::ControlFlow::Break(sark::Wait::NONE)
    }
}

/// a file of so many letters, and packed one of half as many
#[derive(Clone, Copy)]
struct Packs;

impl<'d> sark::Page<'d, Hand> for Packs {
    const SHAPE: sark::Shape = sark::Shape {
        terms: true,
        ..sark::Shape::BLANK
    };
    const ROUTE: &'static str = "file";
    const WAITS: bool = false;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Hand,
        _: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        use sark::reply::Store;
        let size = std::str::from_utf8(req.head.target.query).unwrap_or_default();
        let size: usize = size.parse().unwrap_or_default();
        let form = |letter, size| Store::new(size).shelve(vec![letter; size]).into();
        let packed = [None, Some(form(b'b', size / 2))];
        let file = files::Asset::new("a.css", 1_700_000_000, form(b'a', size), packed);
        ops::ControlFlow::Continue(rc::Rc::new(file).send(out))
    }
}

#[derive(Clone, Copy)]
struct Lines;

impl<'d> sark::Page<'d, Hand> for Lines {
    const SHAPE: sark::Shape = sark::Shape::BLANK;
    const ROUTE: &'static str = "lines";
    const WAITS: bool = false;
    type Held = head::Reads;
    type Asks<'a> = head::Lines<'a>;

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        _: &mut Hand,
        _: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
        req: &request::Request<'a>,
        (): (),
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        let head = req.head;
        let text = [
            head.verb.as_str().as_bytes(),
            head.target.path,
            head.target.query,
            head.host.expect("authority").get(),
            head.lines.as_bytes(),
        ]
        .join(&b'\n');
        ops::ControlFlow::Continue(text.send(out))
    }
}

impl<'d> sark::App<'d> for Hand {
    const PATHS: &'static head::Paths = &head::Paths::new(&[
        head::Path::new(0, "/a.B/C", true),
        head::Path::new(1, "/benchmark.BenchmarkService/GetSum", false),
    ]);
    type Work = keep::Plain<Job>;
    type Host = Self;
    type Held = (bool, head::Own<()>);
    type Around = ();

    fn route<V: sark::Visit<'d, Self>>(_: sark::Verb, path: head::Found<'_>, visit: V) -> V::Out {
        match path.text() {
            b"/lines"
            | b"/sample/path"
            | b"/a.B/C"
            | b"/a.B/D"
            | b"/benchmark.BenchmarkService/GetSum"
            | b"/benchmark.BenchmarkService/GetSun" => visit.page(Lines),
            b"/meter" | b"/drip" => visit.page(Page::<false, false, false>),
            b"/pour" => visit.page(Pour),
            b"/echo" => visit.page(Page::<true, false, false>),
            b"/wake" => visit.page(Page::<true, false, true>),
            b"/keep" => visit.page(Keep::<false>),
            b"/stay" => visit.page(Keep::<true>),
            b"/wait" | b"/never" | b"/disk" | b"/doze" | b"/nod" | b"/will" => {
                visit.page(Page::<false, false, true>)
            }
            b"/flow" | b"/lost" | b"/told" | b"/late" | b"/long" => {
                visit.page(Page::<false, true, true>)
            }
            b"/ok" | b"/big" | b"/fill" | b"/text" | b"/spill" | b"/done" | b"/tail" | b"/term"
            | b"/toll" | b"/list" | b"/bare" | b"/break" => visit.page(Page::<false, false, false>),
            b"/file" => visit.page(Packs),
            _ => visit.miss(sark::Refusal::Missing),
        }
    }

    fn whole<V: sark::Again<'d, Self>>((waits, held): Self::Held, visit: V) -> V::Out {
        if waits {
            visit.page(Keep::<true>, held)
        } else {
            visit.page(Keep::<false>, held)
        }
    }

    fn is_out(_: &mut Self::Host, work: &mut Self::Work) -> bool {
        matches!(work.0, Job::Will(_))
    }

    fn poll<C: reply::Carrier>(
        _: &mut Self::Host,
        seat: sark::Seat<'_, 'd, Self::Work>,
        out: reply::Out<'_, C>,
    ) -> ops::ControlFlow<Option<sark::Due>, reply::Sent> {
        ops::ControlFlow::Continue(match &seat.work.0 {
            Job::Ready => "awake".send(out),
            Job::Doze(due, size, fields) if due.is_past(seat.seen.now) => {
                (fields::Fields(*fields), vec![7u8; *size]).send(out)
            }
            Job::Will(due) if due.is_past(seat.seen.now) => out.json(&[u32::MAX; 3]),
            Job::Doze(due, ..) | Job::Will(due) => return ops::ControlFlow::Break(Some(*due)),
            Job::Body(kept) => {
                use sark::request::Body;
                Body::from(kept).send(out)
            }
            _ => return ops::ControlFlow::Break(Some(sark::Due::NONE)),
        })
    }

    fn flow<'w, O: io::Out<'w, reply::Owed>, P: reply::Plan>(
        hand: &mut Self::Host,
        job: &mut Self::Work,
        wire: &mut io::Io<'w, 'd, O>,
        pen: reply::Pen<'_, P>,
    ) -> ops::ControlFlow<sark::Pause, reply::Sent> {
        use dope_manifold::io::Step;
        use sark::reply::BLANK;
        let mut due = sark::Due::NONE;
        let step = match &mut job.0 {
            Job::Pour(is_slow, read) => {
                let most = if *is_slow { hand.drip } else { usize::MAX };
                let size = wire.input.bytes().len().min(most);
                assert!(wire.input.take(size).is_some());
                *read += size;
                hand.read += size;
                if !wire.input.is_empty() {
                    due = wire.seen.now.after(timer::Span::ms(2));
                    Step::Wait
                } else if wire.seen.ended {
                    let out = reply::Out::new(pen, wire.out.space());
                    return ops::ControlFlow::Continue(out.write(read.to_string().as_str()));
                } else {
                    Step::Read
                }
            }
            Job::Flow(link, end) => {
                link.open(&BLANK, &());
                job.0 = Job::Send(*end);
                Step::Wait
            }
            Job::Late(link, count) => {
                if wire.input.take(65536).is_some() {
                    link.open(&BLANK, &fields::Fields(*count));
                    job.0 = Job::Send(End::Well);
                    Step::Wait
                } else {
                    Step::Read
                }
            }
            Job::Disk => {
                if wire.out.space().put(b"12345").is_err() {
                    wire.out.tide().full()
                } else {
                    let out = reply::Out::new(pen, wire.out.space());
                    return ops::ControlFlow::Continue(out.blank());
                }
            }
            Job::Wait | Job::Ready | Job::Never | Job::Doze(..) | Job::Will(_) | Job::Body(_) => {
                Step::Wait
            }
            Job::Send(end) => {
                assert!(pen.carrier.is_open());
                let n = wire.input.bytes().len().min(wire.out.space().spare());
                if !wire.input.is_empty() && n == 0 {
                    match wire.out.space().put(b"x") {
                        Err(_full) => wire.out.tide().full(),
                        Ok(()) => Step::Close,
                    }
                } else {
                    let read = wire.input.take(n).expect("read");
                    assert!(wire.out.space().put(read).is_ok());
                    if !wire.input.is_empty() {
                        Step::Room
                    } else if wire.seen.ended {
                        let out = reply::Out::new(pen, wire.out.space());
                        return ops::ControlFlow::Continue(match end {
                            End::Well => out.blank(),
                            End::Lost => out.status(sark::Status::BAD_REQUEST).blank(),
                            End::Told => out.trailers(fields::Done).blank(),
                        });
                    } else {
                        Step::Read
                    }
                }
            }
        };
        ops::ControlFlow::Break(sark::Pause { step, due })
    }
}

struct Site<const N: u32>(net::TcpListener);

impl<const N: u32> io::Pace for Site<N> {
    const READ: timer::Span = timer::Span::ms(3000);
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 16;
}

impl<'d, const N: u32> conn::Kind<'d> for Site<N> {
    type Protocol = sark_h2::Server<Hand, Self>;
    type Intake = conn::Pick<N, 16>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

impl<const N: u32> queue::Start for Site<N> {
    type Store = (conn::Rooms, wake::Bell, conn::Purse);
    type Bed<'d> = conn::Bed<'d, Self, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (rooms, bell, purse): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd as _;
        let slot = ring.files(1).expect("door").at(0);
        ring.install(slot, self.0.as_fd()).expect("install");
        let mut host = Hand::host(ring.now());
        let door = conn::Listen::new([(slot, 1)], (), purse);
        let kinds = rooms.mount(bed, ring, door, &mut host).expect("mount");
        Worker {
            ring,
            bell,
            kinds,
            host,
        }
        .run();
    }
}

/// what the place of one stream costs
pub const PLACE: u64 = keep::Slot::<keep::Plain<Job>, sark_h2::Talk<Hand>>::SIZE as u64;

pub(crate) fn serve<const N: u32>() -> net::SocketAddr {
    lends::<N>(1 << 30)
}

/// a server whose worker has so many bytes to lend
pub(crate) fn lends<const N: u32>(pool: u64) -> net::SocketAddr {
    use dope_test::Server;
    use std::thread::spawn;
    let door = Server::door();
    let address = door.local_addr().expect("address");
    spawn(move || {
        use dope::{
            limit::{Need, Purse},
            random::Seed,
        };
        use dope_sys::ring::{Depth, Plan};
        use std::num::NonZeroU32;
        let rows = NonZeroU32::new(N).expect("rows");
        let need = Need {
            rest: [2 << 10; 2],
            work: 0,
            window: 16 << 10,
        };
        // the closes of all programs on this machine count against `tails`
        let cut = Purse {
            pool,
            tails: 1 << 16,
            ..Purse::cut(1 << 30, NonZeroU32::MIN, rows, need)
        };
        let mut store = (
            conn::Rooms::new::<Site<N>>(rows).expect("rooms"),
            wake::Bell::new().expect("bell"),
            conn::Purse::new(cut, &Seed::from_bytes([7; 16])),
        );
        let plan = Plan {
            entries: Depth::fixed::<256>(),
            returns: Depth::fixed::<512>(),
            files: NonZeroU32::new(N + 6).expect("files"),
        };
        queue::Ring::mount(&plan, &mut store, Site::<N>(door)).expect("ring");
    });
    address
}

pub const OK: &[u8] = b"\x82\x86\x01\x01a\x04\x03/ok";
pub const ECHO: &[u8] = b"\x83\x86\x01\x01a\x04\x05/echo";
pub const KEEP: &[u8] = b"\x83\x86\x01\x01a\x04\x05/keep";
pub const NEVER: &[u8] = b"\x82\x86\x01\x01a\x04\x06/never";
