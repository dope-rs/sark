use dope::timer;
use dope_fiber::time;
use dope_test::http2;
use sark::request;
use sark_fiber::{run, ws};
use std::{
    borrow, cell,
    io::{self, Write as _},
    net, sync,
};

pub mod common;

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h2c = *inputs, workers = 1,
         log = ::dope_test::Told)]
struct Site {
    #[state(value = cell::Cell::new(0))]
    live: cell::Cell<u32>,
}

#[derive(sark::Cookie)]
#[cookie("sid")]
struct Sid<'a>(borrow::Cow<'a, str>);

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "ok";

    #[route("/named", methods = [GET, POST])]
    async fn named(#[header("x-name")] name: borrow::Cow<'_, str>, sid: Sid<'_>) -> String {
        time::sleep(timer::Span::ms(1)).await;
        format!("{name} {}", sid.0)
    }

    /// keeps what it borrows, a part of its path and one of its query
    #[get("/hello/:name")]
    async fn hello(name: borrow::Cow<'_, str>, #[query] to: borrow::Cow<'_, str>) -> String {
        time::sleep(timer::Span::ms(1)).await;
        format!("{name} to {to}")
    }

    #[get("/hail/:name")]
    async fn hail(
        name: borrow::Cow<'_, str>,
        #[header("x-name")] by: borrow::Cow<'_, str>,
    ) -> String {
        time::sleep(timer::Span::ms(1)).await;
        format!("{by} hails {name}")
    }

    #[get("/kb")]
    const KB: request::Body<'static> = request::Body::new(&[b'x'; 1024]);

    #[get("/wait/:ms")]
    async fn wait(ms: u32) -> u32 {
        time::sleep(timer::Span::ms(ms.into())).await;
        ms
    }

    #[post("/sum", limit = 7)]
    fn sum(#[json] pair: [u16; 2]) -> u32 {
        pair.into_iter().map(u32::from).sum()
    }

    /// asks nothing of its head but values
    #[post("/scale", limit = 64)]
    fn scale(
        #[query] by: u32,
        #[header("x-more")] more: Option<u32>,
        #[json] list: Vec<u32>,
    ) -> Vec<u32> {
        let more = more.unwrap_or(0);
        list.into_iter().map(|n| n * by + more).collect()
    }

    #[post("/later", limit = 64)]
    async fn later(
        #[query] by: u32,
        #[header("x-more")] more: Option<u32>,
        #[json] list: Vec<u32>,
    ) -> Vec<u32> {
        time::sleep(timer::Span::ms(1)).await;
        let more = more.unwrap_or(0);
        list.into_iter().map(|n| n * by + more).collect()
    }

    /// borrows of its head
    #[post("/label", limit = 64)]
    fn label(
        #[query] by: u32,
        #[header("x-more")] more: Option<borrow::Cow<'_, str>>,
        #[json] list: Vec<u32>,
    ) -> Vec<u32> {
        let more = more.and_then(|more| more.parse().ok()).unwrap_or(0);
        list.into_iter().map(|n| n * by + more).collect()
    }

    #[post("/count", limit = 3_000_000)]
    async fn count(
        #[query(default = false)] stop: bool,
        mut body: sark_fiber::Upload,
    ) -> sark::Result<usize> {
        let mut size = 0;
        while let Some(part) = body.chunk().await? {
            size += part.len();
            if stop {
                break;
            }
        }
        Ok(size)
    }

    #[get("/list/:n")]
    async fn list(n: usize, mut out: sark_fiber::Stream) -> sark::Result<()> {
        for _ in 0..n {
            out.send("word").await?;
        }
        Ok(())
    }

    #[get("/tick")]
    async fn tick(mut out: sark_fiber::Events) -> sark::Result<()> {
        for n in 1..=3u32 {
            out.send(n).await?;
        }
        time::sleep(timer::Span::NEVER).await;
        Ok(())
    }

    #[get("/fail")]
    async fn fail() -> sark::Result<()> {
        use std::io::Error;
        time::sleep(timer::Span::ms(5)).await;
        Err(Error::other("stream failure").into())
    }

    #[get("/held")]
    async fn held(&self) {
        use dope_test::Live;
        let _held = Live::new(&self.live);
        time::sleep(timer::Span::NEVER).await;
    }

    #[get("/live")]
    fn live(&self) -> u32 {
        self.live.get()
    }

    /// what the log has heard since it was asked last
    #[get("/said")]
    fn said() -> String {
        use dope_test::Told;
        Told::said().concat()
    }

    #[get("/ws")]
    async fn socket(ws: ws::Upgrade) -> sark::Result<()> {
        ws.open().await?;
        Ok(())
    }
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

fn dial() -> io::Result<http2::Peer> {
    http2::Peer::dial(SITE.0)
}

fn asks(peer: &mut http2::Peer, id: u32, path: &str, body: &[u8]) -> io::Result<()> {
    peer.get(id, path)?;
    peer.answer(id, body)
}

#[test]
fn waits() -> io::Result<()> {
    let mut peer = dial()?;
    const FAR: u128 = 100_000;
    let times = [60, 45, FAR, 30, 15, 1];
    for base in [1, 201] {
        use std::{collections::BTreeMap, time::Instant};
        let mut jobs = BTreeMap::new();
        let mut batch = Vec::new();
        for (n, ms) in (0..100).zip(times.into_iter().cycle()) {
            let id = base + 2 * n;
            jobs.insert(id, ms);
            let path = format!("/wait/{ms}");
            batch.extend(http2::Peer::head(id, 2, &path, b"", true));
        }
        let start = Instant::now();
        peer.0.write_all(&batch)?;
        while jobs.values().any(|ms| *ms != FAR) {
            let part = peer.read()?;
            assert_eq!((part.kind, part.bits), (1, 4), "{part:?}");
            assert_eq!(http2::Peer::status(&part.body)?, 200);
            let ms = jobs.remove(&part.id).expect("once");
            assert!(start.elapsed().as_millis() >= ms, "{ms} too early");
            assert_eq!(peer.take(0, 1, part.id)?, ms.to_string().as_bytes());
        }
        for id in jobs.into_keys() {
            peer.reset(id)?;
        }
    }
    peer.ping()
}

#[test]
fn bodies() -> io::Result<()> {
    let mut peer = dial()?;
    let data = b"[12,30]";
    let json = http2::Peer::field("content-type", "application/json");
    for (id, step) in [(1, data.len()), (3, 1)] {
        let head = http2::Peer::head(id, 3, "/sum", &json, false);
        peer.0.write_all(&head)?;
        for (n, part) in data.chunks(step).enumerate() {
            peer.send(0, u8::from((n + 1) * step == data.len()), id, part)?;
        }
        peer.answer(id, b"42")?;
    }
    peer.0
        .write_all(&http2::Peer::head(11, 2, "/", b"", false))?;
    peer.send(0, 0, 11, b"some")?;
    peer.answer(11, b"ok")?;
    assert_eq!(peer.take(3, 0, 11)?, [0; 4]);
    asks(&mut peer, 13, "/", b"ok")
}

/// heads first, then the bodies: whole, in pieces, the last one first
#[test]
fn behind() -> io::Result<()> {
    let mut peer = dial()?;
    let mut first = 1;
    for path in ["/scale", "/later", "/label"] {
        let json = "application/json";
        let head = |id, query: &str, more: Option<&str>, media: &str| {
            let mut fields = http2::Peer::field("content-type", media);
            if let Some(more) = more {
                fields.extend(http2::Peer::field("x-more", more));
            }
            http2::Peer::head(id, 3, &format!("{path}{query}"), &fields, false)
        };
        let ids: Vec<u32> = (0..8).map(|n| first + 2 * n).collect();
        for (n, id) in ids.iter().enumerate() {
            let more = (n % 2 == 1).then_some("7");
            peer.0
                .write_all(&head(*id, &format!("?by={n}"), more, json))?;
        }
        for (n, id) in ids.iter().enumerate().rev() {
            let body = b"[1,20,300]";
            for (at, part) in body.chunks([10, 4, 1][n % 3]).enumerate() {
                let is_last = (at + 1) * [10, 4, 1][n % 3] >= body.len();
                peer.send(0, u8::from(is_last), *id, part)?;
            }
            let more = [0, 7][n % 2];
            let list = [1, 20, 300].map(|value| (value * n + more).to_string());
            peer.answer(*id, format!("[{}]", list.join(",")).as_bytes())?;
        }
        let id = first + 16;
        peer.0.write_all(&head(id, "?by=x", None, json))?;
        peer.send(0, 1, id, b"[1]")?;
        assert_eq!(http2::Peer::status(&peer.take(1, 4, id)?)?, 422);
        peer.take(0, 1, id)?;
        let id = first + 18;
        peer.0.write_all(&head(id, "?by=1", None, "text/plain"))?;
        assert_eq!(http2::Peer::status(&peer.take(1, 5, id)?)?, 415);
        assert_eq!(peer.take(3, 0, id)?, [0; 4]);
        let id = first + 20;
        peer.0.write_all(&head(id, "?by=1", None, json))?;
        peer.send(0, 0, id, &[b' '; 64])?;
        peer.send(0, 1, id, b"[1]")?;
        assert_eq!(http2::Peer::status(&peer.take(1, 5, id)?)?, 413);
        first += 22;
    }
    Ok(())
}

#[test]
fn named() -> io::Result<()> {
    let mut peer = dial()?;
    let name = http2::Peer::field("x-name", "abc");
    let fields = [name, http2::Peer::field("cookie", "sid=xyz")].concat();
    for (id, method) in [(1, 2), (3, 3)] {
        let head = http2::Peer::head(id, method, "/named", &fields, method == 2);
        peer.0.write_all(&head)?;
        if method == 3 {
            peer.send(0, 1, id, b"body")?;
        }
        peer.answer(id, b"abc xyz")?;
    }
    asks(&mut peer, 5, "/hello/ada?to=bob", b"ada to bob")?;
    asks(&mut peer, 7, "/hello/a%20b?to=x+y", b"a b to x y")?;
    let by = http2::Peer::field("x-name", "eve");
    let head = http2::Peer::head(9, 2, "/hail/ada", &by, true);
    peer.0.write_all(&head)?;
    peer.answer(9, b"eve hails ada")
}

#[test]
fn uploads() -> io::Result<()> {
    let mut peer = dial()?;
    for (id, path) in [(1, "/count"), (3, "/count"), (5, "/count?stop=true")] {
        peer.0
            .write_all(&http2::Peer::head(id, 3, path, b"", false))?;
    }
    peer.send(0, 0, 5, b"x")?;
    peer.answer(5, b"1")?;
    assert_eq!(peer.take(3, 0, 5)?, [0; 4]);
    let mut credit = [8 << 20, 65536, 65536];
    let mut left = [3_000_000; 2];
    let mut done = [false; 2];
    while done != [true; 2] {
        loop {
            let mut sent = false;
            for (at, id) in [1, 3].into_iter().enumerate() {
                let n = left[at].min(credit[0]).min(credit[at + 1]).min(16384);
                if n != 0 {
                    left[at] -= n;
                    credit[0] -= n;
                    credit[at + 1] -= n;
                    let bits = u8::from(left[at] == 0);
                    peer.send(0, bits, id, &[42; 16384][..n])?;
                    sent = true;
                }
            }
            if !sent {
                break;
            }
        }
        let part = peer.read()?;
        match (part.kind, part.bits, part.id) {
            (8, 0, id @ (0 | 1 | 3)) => {
                let more = u32::from_be_bytes(part.body.try_into().expect("window"));
                assert!(more > 0);
                credit[id.div_ceil(2) as usize] += more as usize;
            }
            (1, 4, id @ (1 | 3)) => {
                let at = (id / 2) as usize;
                assert!(http2::Peer::status(&part.body)? == 200 && !done[at]);
                assert_eq!(left[at], 0);
                assert_eq!(peer.take(0, 1, id)?, b"3000000");
                done[at] = true;
            }
            _ => panic!("upload {part:?}"),
        }
    }
    Ok(())
}

#[test]
fn output() -> io::Result<()> {
    let mut peer = dial()?;
    use std::{thread::sleep, time::Duration};
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.get(1, "/list/20000")?;
    assert_eq!(http2::Peer::status(&peer.take(1, 4, 1)?)?, 200);
    peer.get(3, "/wait/5")?;
    peer.send(8, 0, 3, &1u32.to_be_bytes())?;
    peer.answer(3, b"5")?;
    sleep(Duration::from_millis(200));
    peer.ping()?;
    let want = b"word".repeat(20_000);
    let mut n = 0;
    for end in (1000..=want.len()).step_by(1000) {
        for id in [0, 1] {
            peer.send(8, 0, id, &1000u32.to_be_bytes())?;
        }
        while n < end {
            let data = peer.take(0, 0, 1)?;
            assert!(!data.is_empty() && n + data.len() <= end);
            assert_eq!(data, want[n..n + data.len()]);
            n += data.len();
        }
    }
    assert!(peer.take(0, 1, 1)?.is_empty());
    peer.get(5, "/tick")?;
    peer.send(8, 0, 5, &1000u32.to_be_bytes())?;
    let head = peer.take(1, 4, 5)?;
    let media = b"text/event-stream";
    assert_eq!(http2::Peer::status(&head)?, 200);
    assert!(head.windows(media.len()).any(|part| part == media));
    let mut rest = b"data: 1\n\ndata: 2\n\ndata: 3\n\n".as_slice();
    while !rest.is_empty() {
        let part = peer.take(0, 0, 5)?;
        assert!(!part.is_empty());
        rest = rest.strip_prefix(part.as_slice()).expect("events");
    }
    peer.reset(5)?;
    peer.ping()
}

/// what was held is dropped with its stream, and with its connection
#[test]
fn guards() -> io::Result<()> {
    let mut peer = dial()?;
    for id in (1..100).step_by(2) {
        peer.get(id, "/held")?;
    }
    asks(&mut peer, 101, "/live", b"50")?;
    for id in (1..100).step_by(4) {
        peer.reset(id)?;
    }
    asks(&mut peer, 103, "/live", b"25")?;
    drop(peer);
    asks(&mut dial()?, 1, "/live", b"0")
}

#[test]
fn failure() -> io::Result<()> {
    let mut peer = dial()?;
    peer.get(1, "/")?;
    peer.get(3, "/fail")?;
    peer.get(5, "/")?;
    peer.answer(1, b"ok")?;
    peer.answer(5, b"ok")?;
    assert_eq!(http2::Peer::status(&peer.take(1, 5, 3)?)?, 500);
    peer.get(7, "/said")?;
    peer.take(1, 4, 7)?;
    let said = String::from_utf8(peer.take(0, 1, 7)?).expect("text");
    assert_eq!(said.matches("stream failure").count(), 1, "{said}");
    Ok(())
}

/// a WebSocket is asked for over HTTP/1 alone
#[test]
fn upgrade() -> io::Result<()> {
    let mut peer = dial()?;
    peer.get(1, "/ws")?;
    let head = peer.take(1, 5, 1)?;
    assert_eq!(http2::Peer::status(&head)?, 400);
    assert!(!head.windows(7).any(|name| name == b"upgrade"));
    asks(&mut peer, 3, "/", b"ok")
}
