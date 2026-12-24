use dope::{queue, timer, wake};
use dope_manifold::{conn, io, keep, worker};
use dope_test::alloc;
use o3::proof::region;
use sark::{Response as _, head, reply, request};
use std::{net, num, ops, rc, sync, sync::atomic};

pub mod fields;

pub struct Hand {
    stock: keep::Stock<keep::Slot<keep::Plain<Job>, sark_h2::Talk<Hand>>>,
    span: Option<alloc::Span>,
    /// what `/pour?drip` reads in one turn, and what all of them have read
    drip: usize,
    read: usize,
}

impl Hand {
    /// for a connection that may have so many streams beside its first
    pub fn host(more: u32, now: timer::Tick) -> sark::Host<Self> {
        use sark::{Clock, press::Press};
        let app = Self {
            stock: keep::Stock::new(more),
            span: None,
            drip: 0,
            read: 0,
        };
        sark::Host::new(app, Press::new(1).expect("press"), Clock::new(now))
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

#[derive(Default)]
pub enum Job {
    #[default]
    Wait,
    Ready,
    Flow(rc::Rc<sark::Link>, bool),
    Send(bool),
    Late(rc::Rc<sark::Link>, usize),
    Disk,
    Never,
    /// so much of a text when that moment is past, behind so many fields
    Doze(sark::Due, usize, usize),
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
        flows: FLOW,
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
        use fields::Done;
        use sark::Text;
        use std::str::from_utf8;
        let path = req.head.target.path;
        if path == b"/wake" {
            return resume(seat, req);
        }
        let size = from_utf8(req.head.target.query).unwrap_or_default();
        let size: usize = size.parse().unwrap_or_default();
        if let Some(link) = req.link {
            seat.into().expect("flow").work.0 = match path {
                b"/late" => Job::Late(link.clone(), 1),
                b"/long" => Job::Late(link.clone(), 1500),
                _ => Job::Flow(link.clone(), path == b"/lost"),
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
                seat.wake.wake();
                return ops::ControlFlow::Break(sark::Wait::NONE);
            }
            b"/never" => {
                seat.into().expect("never").work.0 = Job::Never;
                return ops::ControlFlow::Break(sark::Wait::NONE);
            }
            b"/doze" | b"/nod" => {
                let seat = seat.into().expect("doze");
                let due = seat.now.after(timer::Span::ms(10));
                let fields = if path == b"/nod" { 1500 } else { 0 };
                seat.work.0 = Job::Doze(due, size, fields);
                return ops::ControlFlow::Break(sark::Wait { due, kept: None });
            }
            b"/disk" => {
                use dope::file::How;
                use sark::files::{Asset, Body, Far, Form, Tag};
                use std::fs::File;
                seat.into().expect("disk").work.0 = Job::Disk;
                let [root, null] =
                    ["/dev", "/dev/null"].map(|path| File::open(path).expect("open"));
                let far = Far::new(rc::Rc::new(root.into()), c"null".into(), How::READ, 5);
                let _held = far.share(null.into());
                let form = Form {
                    tag: Tag::stamp([0; 4]),
                    body: Body::Far(far),
                };
                let file = rc::Rc::new(Asset::new("null", 0, form, [None, None]));
                file.send(out.with(fields::Fields(20)))
            }
            b"/big" => vec![12u8; 100_000].send(out),
            b"/fill" => vec![7u8; size].send(out),
            b"/tail" => out.trailers(Done).write(vec![7u8; size].as_slice()),
            b"/term" => out.trailers(fields::Fields(size)).write("done"),
            b"/text" => (fields::Fields(1), Text(1234567u32)).send(out),
            b"/spill" => (fields::Fields(1500), "tail").send(out),
            b"/done" => out.trailers(Done).write("done"),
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
            return resume(seat, req);
        }
        ops::ControlFlow::Continue(req.body.send(out))
    }
}

fn resume<'w, 'd: 'w>(
    seat: impl Into<Option<sark::Seat<'w, 'd, keep::Plain<Job>>>>,
    req: &request::Request<'_>,
) -> ops::ControlFlow<sark::Wait, reply::Sent> {
    let seat = seat.into().expect("a row");
    seat.work.0 = Job::Body(req.keep().expect("a body"));
    seat.wake.wake();
    ops::ControlFlow::Break(sark::Wait::NONE)
}

/// reads its body as it comes and says at the end how much it was, with `?drip` by drops of what `/drip` said last
#[derive(Clone, Copy)]
struct Pour;

impl<'d> sark::Page<'d, Hand> for Pour {
    const SHAPE: sark::Shape = sark::Shape {
        body: Some(request::Media::Any),
        most: 64 << 20,
        flows: true,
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
            b"/wait" | b"/never" | b"/disk" | b"/doze" | b"/nod" => {
                visit.page(Page::<false, false, true>)
            }
            b"/flow" | b"/lost" | b"/late" | b"/long" => visit.page(Page::<false, true, true>),
            b"/ok" | b"/big" | b"/fill" | b"/text" | b"/spill" | b"/done" | b"/tail" | b"/term" => {
                visit.page(Page::<false, false, false>)
            }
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

    fn poll<'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        _: &mut Self::Host,
        job: &mut Self::Work,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<Option<sark::Due>, reply::Sent> {
        let now = io.now();
        let out = reply::Out::new(pen, io.space());
        ops::ControlFlow::Continue(match &job.0 {
            Job::Ready => "awake".send(out),
            Job::Doze(due, size, fields) if due.is_past(now) => {
                (fields::Fields(*fields), vec![7u8; *size]).send(out)
            }
            Job::Doze(due, ..) => return ops::ControlFlow::Break(Some(*due)),
            Job::Body(kept) => {
                use sark::request::Body;
                Body::from(kept).send(out)
            }
            _ => return ops::ControlFlow::Break(Some(sark::Due::NONE)),
        })
    }

    fn flow<'p, I: io::Io<'d, Peer = ()>, P: reply::Plan>(
        hand: &mut Self::Host,
        job: &mut Self::Work,
        io: &mut I,
        pen: reply::Pen<'p, P>,
    ) -> ops::ControlFlow<sark::Pause, reply::Sent> {
        use dope_manifold::io::Step;
        use sark::reply::BLANK;
        let mut due = sark::Due::NONE;
        let step = match &mut job.0 {
            Job::Pour(is_slow, read) => {
                let mut input = io.input();
                let most = if *is_slow { hand.drip } else { usize::MAX };
                let size = input.bytes().len().min(most);
                assert!(input.take(size).is_some());
                let is_left = !input.is_empty();
                *read += size;
                hand.read += size;
                if is_left {
                    due = io.now().after(timer::Span::ms(2));
                    Step::Wait
                } else if io.is_ended() {
                    let out = reply::Out::new(pen, io.space());
                    return ops::ControlFlow::Continue(out.write(read.to_string().as_str()));
                } else {
                    Step::Read
                }
            }
            Job::Flow(link, lost) => {
                link.open(&BLANK, &());
                job.0 = Job::Send(*lost);
                Step::Wait
            }
            Job::Late(link, count) => {
                let mut input = io.input();
                if input.take(65536).is_some() {
                    link.open(&BLANK, &fields::Fields(*count));
                    job.0 = Job::Send(false);
                    Step::Wait
                } else {
                    Step::Read
                }
            }
            Job::Disk => {
                let mut space = io.space();
                if let Err(stall) = space.put(b"12345") {
                    Step::Again(stall.why())
                } else {
                    let out = reply::Out::new(pen, &mut space);
                    return ops::ControlFlow::Continue(out.blank());
                }
            }
            Job::Wait | Job::Ready | Job::Never | Job::Doze(..) | Job::Body(_) => Step::Wait,
            Job::Send(lost) => {
                assert!(pen.carrier.is_open());
                let (mut input, mut space) = io.split(());
                let n = input.bytes().len().min(space.left());
                if !input.is_empty() && n == 0 {
                    match space.put(b"x") {
                        Err(full) => Step::Again(full.why()),
                        Ok(_) => Step::Close,
                    }
                } else {
                    assert!(space.put(input.take(n).expect("read")).is_ok());
                    if !input.is_empty() {
                        use dope_manifold::io::Why;
                        Step::Again(Why::Room)
                    } else if io.is_ended() {
                        use sark::Status;
                        let status = if *lost {
                            Status::BAD_REQUEST
                        } else {
                            Status::OK
                        };
                        let sent = reply::Out::new(pen, io.space()).status(status).blank();
                        return ops::ControlFlow::Continue(sent);
                    } else {
                        Step::Read
                    }
                }
            }
        };
        ops::ControlFlow::Break(sark::Pause { step, due })
    }
}

/// counts how often the memory is looked at; there is plenty of it, and a look is due every MiB
#[derive(Clone, Default)]
pub struct Watch(sync::Arc<atomic::AtomicU32>);

impl Watch {
    const LEFT: u64 = 1 << 44;
    const SHARE: num::NonZeroU32 = num::NonZeroU32::new(1 << 23).expect("a number");

    pub fn looks(&self) -> u32 {
        self.0.load(atomic::Ordering::Relaxed)
    }
}

impl conn::Limit for Watch {
    type Permit = ();

    fn left(&mut self) -> Option<u64> {
        self.0.fetch_add(1, atomic::Ordering::Relaxed);
        Some(Self::LEFT)
    }

    fn come(&mut self, _: &io::Origin<'_>) -> Option<Self::Permit> {
        Some(())
    }
}

struct Site<const N: u32>(net::TcpListener, u32, Watch);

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
    type Door = conn::Listen<'d, Watch, 1>;
    const BESIDE: bool = false;
}

impl<const N: u32> queue::Start for Site<N> {
    type Store = (conn::Rooms, wake::Bell);
    type Bed<'d> = conn::Bed<'d, Self, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (rooms, bell): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd as _;
        let slot = ring.files(1).expect("door").at(0);
        ring.install(slot, self.0.as_fd()).expect("install");
        let mut host = Hand::host(self.1, ring.now());
        let door = conn::Listen::new([(slot, 1)], self.2, Watch::SHARE);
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

pub(crate) fn serve<const N: u32>(more: u32) -> net::SocketAddr {
    watched::<N>(more, Watch::default())
}

pub(crate) fn watched<const N: u32>(more: u32, watch: Watch) -> net::SocketAddr {
    use std::thread::spawn;
    let door = net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
    let address = door.local_addr().expect("address");
    spawn(move || {
        use dope_sys::ring::{Depth, Plan};
        let rows = num::NonZeroU32::new(N).expect("rows");
        let mut store = (
            conn::Rooms::new::<Site<N>>(rows).expect("rooms"),
            wake::Bell::new().expect("bell"),
        );
        let plan = Plan {
            entries: Depth::fixed::<256>(),
            returns: Depth::fixed::<512>(),
            files: num::NonZeroU32::new(N + 6).expect("files"),
        };
        queue::Ring::mount(&plan, &mut store, Site::<N>(door, more, watch)).expect("ring");
    });
    address
}

pub const OK: &[u8] = b"\x82\x86\x01\x01a\x04\x03/ok";
pub const ECHO: &[u8] = b"\x83\x86\x01\x01a\x04\x05/echo";
pub const KEEP: &[u8] = b"\x83\x86\x01\x01a\x04\x05/keep";
pub const NEVER: &[u8] = b"\x82\x86\x01\x01a\x04\x06/never";
