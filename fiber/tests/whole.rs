//! who has a whole body, and who reads it, whatever else a page takes, over every wire

pub mod common;

use dope::timer;
use dope_fiber::time;
use dope_test::{http, http2};
use fiber::run;
use sark::request;
use std::{
    io::{self, Write as _},
    net, path, sync,
};

/// longer than all windows together that a peer has at first
const LONG: usize = 300_000;
/// too much for one way through a wire
const FAR: usize = 100_000;
/// a file that does not go out at once
const FILE: usize = 3 << 20;
/// how much of a body its peer sends at once
const STEP: usize = 7000;

struct Inputs {
    door: net::SocketAddr,
    dir: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, workers = 1, h3 = inputs.door, h1 = inputs.door,
         tls = dope_tls::Rustls, cert = inputs.dir.join("cert"), key = inputs.dir.join("key"))]
struct Site {
    #[resource(from = inputs.dir)]
    files: fiber::Folder,
}

#[derive(sark::Decode)]
struct Row {
    id: u32,
}

#[sark::routes]
impl Site {
    /// whoever has no key is refused without his body
    #[sark::layer]
    async fn known(#[header("x-key")] key: Option<u32>) -> sark::Result<()> {
        time::sleep(timer::Span::ms(1)).await;
        key.map(|_key| ()).ok_or(sark::error!(401))
    }

    #[sark::layer]
    async fn signed(body: request::Body<'_>) -> sark::Result<usize> {
        Ok(body.len())
    }

    #[post("/bytes", limit = LONG)]
    async fn bytes(body: request::Body<'_>, mut out: fiber::Stream) -> sark::Result<()> {
        out.send("all: ").await?;
        out.send(body).await
    }

    #[post("/text", limit = LONG)]
    async fn text(#[body] text: String, mut out: fiber::Stream) -> sark::Result<()> {
        out.send("all: ").await?;
        out.send(text).await
    }

    #[post("/rows", limit = LONG)]
    async fn rows(#[json] rows: Vec<Row>, mut out: fiber::Events) -> sark::Result<()> {
        for row in rows {
            out.send(row.id).await?;
        }
        Ok(())
    }

    #[post("/form")]
    async fn form(
        #[form] name: String,
        #[form] count: u32,
        mut out: fiber::Stream,
    ) -> sark::Result<()> {
        out.send(format!("{name} {count}")).await
    }

    /// behind a layer that wants nothing of the body
    #[post("/kept", limit = LONG)]
    #[layer(Self::known)]
    async fn kept(#[body] text: String, mut out: fiber::Stream) -> sark::Result<()> {
        out.send("all: ").await?;
        out.send(text).await
    }

    /// behind a layer that has read all of it
    #[post("/signed", limit = LONG)]
    #[layer(Self::signed)]
    async fn sum(size: usize, body: request::Body<'_>, mut out: fiber::Stream) -> sark::Result<()> {
        out.send(format!("{size}: ")).await?;
        out.send(body).await
    }

    /// nobody takes the body, and the answer goes out in pieces
    #[post("/none")]
    async fn none(&self, mut out: fiber::Stream) -> sark::Result<()> {
        self.files.open("big.txt").await?;
        out.send("no").await?;
        self.files.open("big.txt").await?;
        out.send("ne").await
    }

    /// woken by its work
    #[post("/late")]
    async fn late(&self) -> sark::Result<&'static str> {
        self.files.open("big.txt").await?;
        Ok("late")
    }

    /// woken by its own clock, which is no limit of the wire
    #[post("/nap")]
    async fn nap() -> &'static str {
        time::sleep(timer::Span::ms(1)).await;
        "nap"
    }

    #[post("/file")]
    async fn file(&self) -> sark::Result<fiber::File> {
        self.files.open("big.txt").await
    }
}

struct Home {
    door: common::Door,
    dir: path::PathBuf,
}

static SITE: sync::LazyLock<Home> = sync::LazyLock::new(|| {
    use dope_test::Cert;
    use std::fs::write;
    let dir = common::Door::home("whole").expect("folder");
    Cert::new(&dir).expect("certificate");
    write(dir.join("big.txt"), vec![b'f'; FILE]).expect("file");
    let own = dir.clone();
    let door = common::Door::open(|door| Site::run(Inputs { door, dir: own }));
    Home { door, dir }
});

type Said = (u16, Vec<u8>);

struct Ask {
    path: &'static str,
    media: &'static str,
    has_key: bool,
    body: Vec<u8>,
}

impl Ask {
    fn new(path: &'static str, media: &'static str, body: &[u8]) -> Self {
        Self {
            path,
            media,
            has_key: false,
            body: body.to_vec(),
        }
    }

    fn fields(&self, field: impl Fn(&str, &str) -> Vec<u8>) -> Vec<u8> {
        let mut fields = field("content-type", self.media);
        if self.has_key {
            fields.extend(field("x-key", "7"));
        }
        fields
    }
}

/// `far`: so much of a body comes at the most to pages that take none
fn asks(far: usize) -> Vec<(Ask, Said)> {
    const TEXT: &str = "text/plain";
    const JSON: &str = "application/json";
    let mut asks = Vec::new();
    for size in [0, 5, 20_000, LONG] {
        let text = "t".repeat(size).into_bytes();
        let all = [b"all: ", &text[..]].concat();
        let sum = [format!("{size}: ").as_bytes(), &text].concat();
        let known = Ask {
            has_key: true,
            ..Ask::new("/kept", TEXT, &text)
        };
        asks.extend([
            (Ask::new("/bytes", TEXT, &text), (200, all.clone())),
            (Ask::new("/text", TEXT, &text), (200, all.clone())),
            (Ask::new("/signed", TEXT, &text), (200, sum)),
            (known, (200, all)),
        ]);
    }
    for size in [0, 5, far] {
        let text = vec![b't'; size];
        asks.push((Ask::new("/none", TEXT, &text), (200, b"none".to_vec())));
        asks.push((Ask::new("/late", TEXT, &text), (200, b"late".to_vec())));
        asks.push((Ask::new("/nap", TEXT, &text), (200, b"nap".to_vec())));
        asks.push((Ask::new("/file", TEXT, &text), (200, vec![b'f'; FILE])));
        asks.push((Ask::new("/kept", TEXT, &text), (401, Vec::new())));
    }
    for count in [1, 5000] {
        let rows: Vec<_> = (0..count).map(|id| format!("{{\"id\":{id}}}")).collect();
        let said: String = (0..count).map(|id| format!("data: {id}\n\n")).collect();
        let rows = format!("[{}]", rows.join(","));
        asks.push((Ask::new("/rows", JSON, rows.as_bytes()), (200, said.into())));
    }
    let large = vec![b't'; LONG + 1];
    let form = "application/x-www-form-urlencoded";
    asks.extend([
        (Ask::new("/bytes", TEXT, &large), (413, Vec::new())),
        (
            Ask::new("/rows", JSON, b"[{\"id\":-1}]"),
            (422, b"invalid id".to_vec()),
        ),
        (
            Ask::new("/rows", JSON, b"[{\"id\":1"),
            (400, b"invalid body".to_vec()),
        ),
        (
            Ask::new("/form", form, b"name=kim&count=3"),
            (200, b"kim 3".to_vec()),
        ),
    ]);
    asks
}

/// asks for every page over one wire, with a body that is there at once and one that comes in pieces
fn check(far: usize, mut tell: impl FnMut(&Ask, usize) -> io::Result<Said>) {
    let mut wrong = Vec::new();
    for step in [usize::MAX, STEP] {
        for (ask, want) in asks(far) {
            let said = tell(&ask, step);
            if said.as_ref().ok() != Some(&want) {
                let size = ask.body.len();
                let said = said.map(|(status, body)| (status, body.len()));
                wrong.push(format!("{} {size} by {step}: {said:?}", ask.path));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// one line of a head of HTTP/1.1
fn line(name: &str, value: &str) -> Vec<u8> {
    format!("{name}: {value}\r\n").into_bytes()
}

fn head(ask: &Ask, more: &[u8]) -> Vec<u8> {
    let line = format!("POST {} HTTP/1.1\r\nHost: a\r\n", ask.path);
    [line.as_bytes(), &ask.fields(self::line), more, b"\r\n"].concat()
}

#[test]
fn one() {
    check(FAR, |ask, step| {
        let mut peer = SITE.door.dial()?;
        let (more, body) = if step == STEP {
            let body = http::Answer::chunks(&ask.body, step);
            (line("transfer-encoding", "chunked"), body)
        } else {
            let size = ask.body.len().to_string();
            (line("content-length", &size), ask.body.clone())
        };
        peer.write_all(&[head(ask, &more), body].concat()).ok();
        let answer = http::Answer::read(&mut peer, false)?;
        if ask.body.len() < LONG {
            let form = "Content-Type: application/x-www-form-urlencoded\r\n";
            let next = http::Answer::send(&mut peer, "POST /form", form, b"name=kim&count=3")?;
            next.check(200, b"kim 3");
        }
        Ok((answer.status, answer.body))
    });
}

/// nobody is told to send a body before it is clear that he may
#[test]
fn urged() -> io::Result<()> {
    let urge = line("expect", "100-continue");
    for (path, has_key, status) in [
        ("/bytes", false, 200),
        ("/kept", true, 200),
        ("/kept", false, 401),
    ] {
        let ask = Ask {
            has_key,
            ..Ask::new(path, "text/plain", b"later")
        };
        let mut peer = SITE.door.dial()?;
        peer.write_all(&head(
            &ask,
            &[line("content-length", "5"), urge.clone()].concat(),
        ))?;
        if status == 200 {
            use dope_test::http::Head;
            let word = Head::read(&mut peer)?;
            assert_eq!(word.0, "HTTP/1.1 100 Continue\r\n\r\n", "{path}");
            peer.write_all(&ask.body)?;
        }
        let says: &[u8] = if status == 200 { b"all: later" } else { b"" };
        http::Answer::read(&mut peer, false)?.check(status, says);
    }
    Ok(())
}

/// sends a body as far as the windows of its peer go, and reads until its stream is over
fn told(peer: &mut http2::Peer, id: u32, ask: &Ask, step: usize) -> io::Result<Said> {
    const HEAD: u8 = 1;
    const RESET: u8 = 3;
    const PING: u8 = 6;
    const WINDOW: u8 = 8;
    // what the settings of the server give every stream
    const GRANT: usize = 65_536;
    let head = http2::Peer::head(id, 3, ask.path, &ask.fields(http2::Peer::field), false);
    peer.0.write_all(&head)?;
    let mut is_held = step == STEP;
    if is_held {
        peer.send(PING, 0, 0, &[0; 8])?;
    }
    let mut left = Some(&ask.body[..]);
    let mut credit = GRANT;
    let (mut status, mut says) = (0, Vec::new());
    loop {
        while !is_held
            && let Some(body) = left
            && (credit != 0 || body.is_empty())
        {
            let (part, rest) = body.split_at(body.len().min(step).min(16_384).min(credit));
            credit -= part.len();
            peer.send(0, u8::from(rest.is_empty()), id, part)?;
            left = (!rest.is_empty()).then_some(rest);
        }
        let frame = peer.read()?;
        is_held &= frame.kind != PING;
        if frame.id != id {
            continue;
        }
        match frame.kind {
            0 => says.extend(&frame.body),
            HEAD => status = http2::Peer::status(&frame.body)?,
            RESET => {
                let text = format!("{status}, then reset {:?}", frame.body);
                return Err(io::Error::other(text));
            }
            WINDOW => {
                let more = frame.body.as_slice().try_into().expect("a window");
                credit += u32::from_be_bytes(more) as usize;
            }
            _ => {}
        }
        if frame.kind <= HEAD && frame.bits & 1 != 0 {
            return Ok((status, says));
        }
    }
}

#[test]
fn two() -> io::Result<()> {
    let wide = 0x4000_0000u32.to_be_bytes();
    let mut peer = http2::Peer::dial(SITE.door.0)?;
    peer.send(4, 0, 0, &[&[0, 4], &wide[..]].concat())?;
    peer.send(8, 0, 0, &wide)?;
    let mut next = 1;
    check(FAR, |ask, step| {
        let id = next;
        next += 2;
        told(&mut peer, id, ask, step)
    });
    Ok(())
}

fn wire(ask: &Ask, step: usize) -> Vec<u8> {
    use dope_test::http3::Frame;
    const POST: u8 = 20;
    let mut wire = Frame::head(POST, ask.path, &ask.fields(Frame::field));
    for part in ask.body.chunks(step) {
        wire.extend(Frame::wire(0, part));
    }
    wire
}

#[test]
fn three() {
    use crate::common::Far;
    Far::open(SITE.door.0, &SITE.dir.join("cert"), None, |mut far| {
        check(1000, |ask, step| {
            use dope_test::http3::Answer;
            let at = far.ask(wire(ask, step));
            let talk = far.end(at);
            if talk.end != Some(Ok(())) {
                return Err(io::Error::other(format!("{:?}", talk.end)));
            }
            let answer = Answer::read(&talk.said)?;
            Ok((answer.status, answer.parts.concat()))
        });
        for path in ["/none", "/late", "/nap", "/file"] {
            const DONE: u64 = 0x100;
            let ask = Ask::new(path, "text/plain", &[b't'; FAR]);
            let at = far.ask(wire(&ask, STEP));
            assert_eq!(far.end(at).end, Some(Err(DONE)), "{path} reads none of it");
        }
    });
}
