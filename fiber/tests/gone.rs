//! what a page has begun to write is written to its end, whoever leaves

pub mod common;

use dope::timer;
use dope_fiber::file::{self, wires};
use dope_test::http2;
use sark_fiber::{run, ws};
use std::{
    borrow, cell, fs,
    io::{self, Write as _},
    net, path, sync, thread,
};

/// all that the server takes at once
const PEERS: u32 = 104;

struct Inputs {
    door: net::SocketAddr,
    root: path::PathBuf,
}

/// its pages have all the time that a test takes, those with a limit stand in `limit`
struct Calm;

impl run::Policy for Calm {
    type Base = run::Public;
    const TIMEOUT: timer::Span = timer::Span::NEVER;
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = Calm, workers = 1, peers = PEERS,
         h3 = inputs.door, h1 = inputs.door,
         tls = dope_tls::Rustls, cert = inputs.root.join("cert"), key = inputs.root.join("key"))]
struct Site {
    #[state(value = common::Pipe::news(&inputs.root)?)]
    news: fs::File,
    #[state(value = cell::Cell::new(0))]
    asked: cell::Cell<u32>,
    #[state(value = cell::Cell::new(0))]
    live: cell::Cell<u32>,
    #[resource(from = inputs.root)]
    one: file::Dir,
    #[resource(from = inputs.root)]
    two: file::Dir,
    #[resource(from = inputs.root)]
    three: file::Dir,
    #[resource(from = inputs.root)]
    four: file::Dir,
    #[resource]
    wires: wires::Wires<2>,
}

impl Site {
    /// a write that waits, for `name` is a pipe; counted once it is asked
    #[dope_fiber::fiber]
    async fn change(&self, dir: &file::Dir, name: &str) -> sark::Result<()> {
        let mut out = dir.append(name).await?;
        self.asked.update(|count| count + 1);
        out.send(b"x").await?;
        Ok(())
    }

    /// a read that waits
    #[dope_fiber::fiber]
    async fn hear(&self) -> sark::Result<()> {
        let mut news = self.wires.come(self.news.try_clone()?).await;
        self.asked.update(|count| count + 1);
        news.read().await?;
        Ok(())
    }

    /// says that the page went on behind it
    #[dope_fiber::fiber]
    async fn mark(&self, name: &str) -> sark::Result<()> {
        self.two.edit(&format!("{name}.done")).await?;
        Ok(())
    }
}

type Name<'a> = borrow::Cow<'a, str>;

#[sark::routes]
impl Site {
    #[get("/count")]
    fn count(&self) -> String {
        format!("{} {}", self.asked.get(), self.live.get())
    }

    #[post("/change/:name")]
    async fn write(&self, name: Name<'_>) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        self.change(&self.one, &name).await?;
        self.mark(&name).await
    }

    #[post("/look/:name")]
    async fn look(&self, name: Name<'_>) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        self.change(&self.one, &name).await?;
        self.hear().await?;
        self.mark(&name).await
    }

    #[get("/peek")]
    async fn peek(&self) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        self.hear().await
    }

    /// as many at once as there are streams
    #[post("/hold/:name")]
    async fn hold(&self, name: Name<'_>) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        let dirs = [&self.one, &self.two, &self.three, &self.four];
        let dir = dirs[self.live.get() as usize % dirs.len()];
        self.change(dir, &name).await
    }

    #[get("/rest")]
    async fn rest(&self) {
        let _live = dope_test::Live::new(&self.live);
        dope_fiber::time::sleep(timer::Span::NEVER).await;
    }

    #[post("/list/:name")]
    async fn list(&self, name: Name<'_>, mut out: sark_fiber::Stream) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        self.change(&self.one, &name).await?;
        self.mark(&name).await?;
        out.send("done").await?;
        dope_fiber::time::sleep(timer::Span::NEVER).await;
        Ok(())
    }

    #[get("/talk/:name")]
    async fn talk(&self, name: Name<'_>, ws: ws::Upgrade) -> sark::Result<()> {
        let _live = dope_test::Live::new(&self.live);
        let (peer, mut inbox) = ws.open().await?;
        while inbox.receive().await?.is_some() {
            self.change(&self.one, &name).await?;
            self.mark(&name).await?;
            peer.send("done").await?;
        }
        Ok(())
    }
}

struct Home {
    door: common::Door,
    root: path::PathBuf,
}

static SITE: sync::LazyLock<Home> = sync::LazyLock::new(|| {
    use dope_test::Cert;
    let root = common::Door::home("gone").expect("folder");
    Cert::new(&root).expect("certificate");
    let own = root.clone();
    let door = common::Door::open(|door| Site::run(Inputs { door, root: own }));
    Home { door, root }
});

static ONE: sync::Mutex<()> = sync::Mutex::new(());

/// one test at a time, for the pages are counted: how many asked since it began, how many live
struct Watch {
    peer: net::TcpStream,
    base: u32,
    _turn: sync::MutexGuard<'static, ()>,
}

impl Watch {
    fn new() -> io::Result<Self> {
        use std::sync::PoisonError;
        let mut watch = Self {
            _turn: ONE.lock().unwrap_or_else(PoisonError::into_inner),
            peer: SITE.door.dial()?,
            base: 0,
        };
        let [asked, live] = watch.count();
        assert_eq!(live, 0, "a page of the test before");
        watch.base = asked;
        Ok(watch)
    }

    fn count(&mut self) -> [u32; 2] {
        use dope_test::http::Answer;
        let answer = Answer::ask(&mut self.peer, "GET /count", "").expect("count");
        let text = String::from_utf8(answer.body).expect("text");
        let (asked, live) = text.split_once(' ').expect("two numbers");
        let [asked, live] = [asked, live].map(|n| n.parse::<u32>().expect("number"));
        [asked - self.base, live]
    }

    #[track_caller]
    fn until(&mut self, want: [u32; 2]) {
        let start = std::time::Instant::now();
        while self.count() != want {
            let is_late = start.elapsed() > common::LATE;
            assert!(!is_late, "{:?} and not {want:?}", self.count());
            thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// what has heard that its peer left has said so by now
    #[track_caller]
    fn stays(&mut self, want: [u32; 2], why: &str) {
        self.count();
        assert_eq!(self.count(), want, "{why}");
    }
}

/// a pipe that keeps the page `name` in its write
fn pipe(name: &str) -> io::Result<common::Pipe> {
    common::Pipe::new(SITE.root.join(name))
}

/// has the page gone on behind its write
fn is_done(pipe: &common::Pipe) -> bool {
    let path = pipe.0.with_extension("done");
    let start = std::time::Instant::now();
    while !path.exists() {
        if start.elapsed() > common::LATE {
            return false;
        }
        thread::sleep(std::time::Duration::from_millis(2));
    }
    true
}

/// behind a question whose answer lies unread, so that the peer's end is a reset
fn ask(line: &str) -> io::Result<net::TcpStream> {
    let mut peer = SITE.door.dial()?;
    write!(
        peer,
        "GET /count HTTP/1.1\r\nHost: a\r\n\r\n{line} HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n"
    )?;
    Ok(peer)
}

fn cut(peer: net::TcpStream) {
    assert_eq!(peer.peek(&mut [0]).expect("unread"), 1);
}

fn post(id: u32, path: &str) -> Vec<u8> {
    http2::Peer::head(id, 3, path, b"", true)
}

#[test]
fn write() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("write")?;
    let peer = ask("POST /change/write")?;
    watch.until([1, 1]);
    cut(peer);
    watch.stays([1, 1], "a write that is out is dropped");
    held.free()?;
    assert!(is_done(&held), "what follows the write is dropped");
    watch.until([1, 0]);
    Ok(())
}

#[test]
fn rest() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let peer = ask("GET /rest")?;
    watch.until([0, 1]);
    cut(peer);
    watch.stays([0, 0], "who only waits goes on");
    Ok(())
}

/// the disk does 32 things at a time, what stands in its line has not begun
#[test]
fn line() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let (held, _next) = (pipe("first")?, pipe("second")?);
    let all = [(); 32].map(|()| ask("POST /change/first"));
    watch.until([32, 32]);
    let next = ask("POST /change/second")?;
    watch.until([32, 33]);
    cut(next);
    watch.stays([32, 32], "a write in line goes on");
    held.free()?;
    assert!(is_done(&held));
    watch.until([32, 0]);
    assert!(all.iter().all(Result::is_ok));
    Ok(())
}

#[test]
fn reset() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("reset")?;
    let mut two = http2::Peer::dial(SITE.door.0)?;
    two.0.write_all(&post(1, "/change/reset"))?;
    watch.until([1, 1]);
    two.reset(1)?;
    two.ping()?;
    watch.stays([1, 1], "a reset stream drops its write");
    held.free()?;
    assert!(is_done(&held), "what follows is dropped with its stream");
    watch.until([1, 0]);
    two.get(3, "/count")?;
    assert_eq!(http2::Peer::status(&two.take(1, 4, 3)?)?, 200);
    Ok(())
}

#[test]
fn some() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("some")?;
    let mut two = http2::Peer::dial(SITE.door.0)?;
    two.get(1, "/rest")?;
    two.0.write_all(&post(3, "/change/some"))?;
    two.get(5, "/count")?;
    watch.until([1, 2]);
    cut(two.0);
    watch.stays([1, 1], "one of two goes on");
    held.free()?;
    assert!(
        is_done(&held),
        "what follows is dropped with its connection"
    );
    watch.until([1, 0]);
    Ok(())
}

#[test]
fn leaves() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("leaves")?;
    let mut two = http2::Peer::dial(SITE.door.0)?;
    two.0.write_all(&post(1, "/change/leaves"))?;
    watch.until([1, 1]);
    drop(two);
    watch.stays([1, 1], "a peer that leaves drops its write");
    held.free()?;
    assert!(
        is_done(&held),
        "what follows is dropped when the peer leaves"
    );
    watch.until([1, 0]);
    Ok(())
}

#[test]
fn list() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("list")?;
    let peer = ask("POST /list/list")?;
    watch.until([1, 1]);
    cut(peer);
    held.free()?;
    assert!(is_done(&held), "what follows is dropped with its stream");
    // a word to nobody holds no place
    watch.until([1, 0]);
    Ok(())
}

#[test]
fn socket() -> io::Result<()> {
    use dope_test::ws::{Frame, KEY, LINK, VERSION};
    let mut watch = Watch::new()?;
    let held = pipe("socket")?;
    let mut peer = SITE.door.dial()?;
    let lines = [LINK, VERSION, KEY].concat();
    write!(peer, "GET /talk/socket HTTP/1.1\r\nHost: a\r\n{lines}\r\n")?;
    watch.until([0, 1]);
    peer.write_all(&Frame::wire(0x81, b"a", Some([0; 4])))?;
    watch.until([1, 1]);
    cut(peer);
    watch.stays([1, 1], "a message drops its write");
    held.free()?;
    assert!(is_done(&held), "what follows is dropped with its socket");
    watch.until([1, 0]);
    Ok(())
}

#[test]
fn look() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let held = pipe("look")?;
    let peer = ask("POST /look/look")?;
    watch.until([1, 1]);
    held.free()?;
    watch.until([2, 1]);
    cut(peer);
    watch.stays([2, 1], "a read behind a write is dropped");
    fs::write(SITE.root.join("news"), "a")?;
    assert!(
        is_done(&held),
        "what follows a write that is done is dropped"
    );
    watch.until([2, 0]);
    Ok(())
}

#[test]
fn peek() -> io::Result<()> {
    let mut watch = Watch::new()?;
    let peer = ask("GET /peek")?;
    watch.until([1, 1]);
    cut(peer);
    watch.stays([1, 0], "who only reads goes on");
    Ok(())
}

/// streams that were left take the places of others until their writes are done
#[test]
fn streams() -> io::Result<()> {
    const REFUSED: [u8; 4] = 7u32.to_be_bytes();
    let mut watch = Watch::new()?;
    let held = pipe("streams")?;
    let mut two = http2::Peer::dial(SITE.door.0)?;
    let ids = (0..100).map(|n| 2 * n + 1);
    for id in ids.clone() {
        two.0.write_all(&post(id, "/hold/streams"))?;
    }
    watch.until([100, 100]);
    for id in ids {
        two.reset(id)?;
    }
    two.ping()?;
    watch.stays([100, 100], "a reset stream drops its write");
    two.0.write_all(&post(201, "/hold/streams"))?;
    assert_eq!(two.take(3, 0, 201)?, REFUSED);
    held.free()?;
    watch.until([100, 0]);
    two.get(203, "/count")?;
    assert_eq!(http2::Peer::status(&two.take(1, 4, 203)?)?, 200);
    Ok(())
}

/// connections that were left do so too; in a full house one that has rested for a second goes for the next
#[test]
fn places() -> io::Result<()> {
    use std::io::Read as _;
    let mut watch = Watch::new()?;
    let held = pipe("places")?;
    for left in 1..PEERS {
        let peer = ask("POST /hold/places")?;
        watch.until([left, left]);
        cut(peer);
    }
    watch.stays([PEERS - 1; 2], "a page that was left lost its place");
    thread::sleep(std::time::Duration::from_millis(1_100));
    let _last = ask("POST /hold/places")?;
    assert_eq!(watch.peer.read(&mut [0])?, 0, "who has rested goes first");
    held.free()?;
    watch.peer = SITE.door.dial()?;
    watch.until([PEERS, 0]);
    Ok(())
}

/// a connection of HTTP/3, and what is counted beside it
fn far(test: impl FnOnce(common::Far<'_, '_>, Watch) -> io::Result<()>) -> io::Result<()> {
    let watch = Watch::new()?;
    let cert = SITE.root.join("cert");
    common::Far::open(SITE.door.0, &cert, None, |far| test(far, watch))
}

impl Watch {
    /// the same with a peer that has to be turned meanwhile
    #[track_caller]
    fn turns(&mut self, far: &mut common::Far<'_, '_>, want: [u32; 2]) {
        let start = std::time::Instant::now();
        while self.count() != want {
            let is_late = start.elapsed() > common::LATE;
            assert!(!is_late, "{:?} and not {want:?}", self.count());
            far.turn();
        }
    }

    #[track_caller]
    fn holds(&mut self, far: &mut common::Far<'_, '_>, want: [u32; 2]) {
        let start = std::time::Instant::now();
        while start.elapsed() < std::time::Duration::from_millis(60) {
            far.turn();
            assert_eq!(self.count(), want);
        }
    }
}

fn head(verb: u8, path: &str) -> Vec<u8> {
    use dope_test::http3::Frame;
    Frame::head(verb, path, b"")
}

const GET: u8 = 17;
const POST: u8 = 20;

#[test]
fn far_reset() -> io::Result<()> {
    far(|mut far, mut watch| {
        let held = pipe("far")?;
        let at = far.ask(head(POST, "/change/far"));
        watch.turns(&mut far, [1, 1]);
        far.cut(at);
        watch.holds(&mut far, [1, 1]);
        held.free()?;
        watch.turns(&mut far, [1, 0]);
        assert!(is_done(&held), "what follows is dropped with its stream");
        let at = far.ask(head(GET, "/rest"));
        watch.turns(&mut far, [1, 1]);
        far.cut(at);
        watch.turns(&mut far, [1, 0]);
        Ok(())
    })
}

/// a hundred at a time: who was left behind keeps the place of the next
#[test]
fn far_many() -> io::Result<()> {
    far(|mut far, mut watch| {
        let held = pipe("farmany")?;
        let all = [(); 130].map(|()| far.ask(head(POST, "/hold/farmany")));
        watch.turns(&mut far, [100, 100]);
        for at in &all[..100] {
            far.cut(*at);
        }
        watch.holds(&mut far, [100, 100]);
        held.free()?;
        for at in &all[100..] {
            assert_eq!(far.end(*at).end, Some(Ok(())));
        }
        watch.turns(&mut far, [130, 0]);
        Ok(())
    })
}

#[test]
fn far_close() -> io::Result<()> {
    far(|mut far, mut watch| {
        let held = pipe("farclose")?;
        far.ask(head(POST, "/change/farclose"));
        watch.turns(&mut far, [1, 1]);
        far.close();
        watch.holds(&mut far, [1, 1]);
        held.free()?;
        watch.turns(&mut far, [1, 0]);
        assert!(
            is_done(&held),
            "what follows is dropped with its connection"
        );
        Ok(())
    })
}
