use dope::timer;
use dope_fiber::time;
use dope_test::http;
use fiber::run;
use o3::data::bytes::write;
use sark::reply;
use std::{
    borrow,
    io::{self, Read as _, Write as _},
    net, sync,
};

pub mod common;

struct Quick;

impl run::Policy for Quick {
    type Base = run::Public;
    const READ: timer::Span = timer::Span::ms(500);
}

/// a piece, or half of one
struct Torn(bool);

impl reply::Body for Torn {
    const MEDIA: &'static reply::Media = &reply::PLAIN;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> sark::Result<()> {
        out.run((head, "a"));
        if self.0 {
            return Err(sark::Status::BAD_GATEWAY.cause("torn"));
        }
        Ok(())
    }
}

#[derive(sark::Encode)]
struct Row {
    id: u32,
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = Quick, h1 = *inputs, workers = 2)]
struct Site {
    #[state(value = fiber::Cache::new(1 << 16, std::time::Duration::from_secs(60)))]
    rows: fiber::Cache<u32, Row>,
}

impl Site {
    #[dope_fiber::fiber]
    async fn row(id: u32) -> sark::Result<Row> {
        Ok(Row { id })
    }
}

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "Hello world!";

    #[get("/late/:span")]
    async fn late(span: u32) -> u32 {
        time::sleep(timer::Span::ms(span.into())).await;
        span
    }

    #[get("/name/:name")]
    async fn name(name: borrow::Cow<'_, str>) -> String {
        time::sleep(timer::Span::ms(20)).await;
        name.into_owned()
    }

    #[get("/stream/:n")]
    async fn stream(n: usize, mut out: fiber::Stream) -> sark::Result<()> {
        for i in 0..n {
            out.send(format!("chunk {i}\n")).await?;
        }
        Ok(())
    }

    #[get("/broken")]
    async fn broken(mut out: fiber::Stream) -> sark::Result<()> {
        out.send("half").await?;
        time::sleep(timer::Span::ms(5)).await;
        Err(sark::Status::BAD_GATEWAY.into())
    }

    #[get("/torn/:at")]
    async fn torn(at: u8, mut out: fiber::Stream) -> sark::Result<()> {
        for n in 0..3 {
            let sent = out.send(Torn(n == at)).await;
            assert_eq!(sent.is_err(), n == at);
            if at == 0 {
                sent?;
            }
        }
        Ok(())
    }

    /// all that a body can be is a piece of one
    #[get("/kinds/:long")]
    async fn kinds(&self, long: usize, mut out: fiber::Stream) -> sark::Result<()> {
        use sark::{
            Text,
            json::{Document, Reader},
            request::Body,
        };
        let row = Row { id: 7 };
        let list: Document = Reader::parse(br#"[1,{"a":null}]"#)?;
        out.send(&row).await?;
        out.send(row).await?;
        let entry = self.rows.try_get_with(1, Self::row(8)).await?;
        out.send(entry).await?;
        out.send([1u8, 2]).await?;
        out.send([3u32, 4]).await?;
        out.send(vec![5u64]).await?;
        out.send(true).await?;
        out.send(1.5).await?;
        out.send(Text(("n", 6u8))).await?;
        out.send(borrow::Cow::Borrowed("cow")).await?;
        out.send(list.get("/1").expect("a place")).await?;
        out.send(list).await?;
        out.send(Body::new(b"\0\xff body")).await?;
        out.send("b".repeat(long)).await?;
        out.send(borrow::Cow::<str>::Owned("o".repeat(long)))
            .await?;
        out.send(vec![b'v'; long]).await
    }

    #[get("/events")]
    async fn events(mut events: fiber::Events) -> sark::Result<()> {
        events.send("one\ntwo").await?;
        time::sleep(timer::Span::ms(5)).await;
        events.send(vec![1, 2]).await?;
        assert!(events.send(Torn(true)).await.is_err());
        events.send("3").await
    }

    #[post("/upload", limit = 4 << 20)]
    async fn upload(#[query] pause: u32, mut upload: fiber::Upload) -> sark::Result<[u64; 2]> {
        let (mut size, mut sum) = (0, 0);
        while let Some(chunk) = upload.chunk().await? {
            size += chunk.len() as u64;
            sum += chunk.iter().copied().map(u64::from).sum::<u64>();
            if pause != 0 {
                time::sleep(timer::Span::ms(pause.into())).await;
            }
        }
        Ok([size, sum])
    }

    #[post("/early", limit = 100)]
    async fn early(mut upload: fiber::Upload, mut out: fiber::Stream) -> sark::Result<()> {
        out.send("first ").await?;
        while let Some(chunk) = upload.chunk().await? {
            let text = String::from_utf8_lossy(chunk).into_owned();
            out.send(text).await?;
        }
        Ok(())
    }

    #[post("/closed", limit = 4 << 20)]
    async fn closed(_upload: fiber::Upload) -> sark::Status {
        sark::Status::FORBIDDEN
    }
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

fn ask(peer: &mut net::TcpStream, path: &str) -> io::Result<()> {
    write!(peer, "GET {path} HTTP/1.1\r\nHost: a\r\n\r\n")
}

fn body(peer: &mut net::TcpStream) -> io::Result<String> {
    let answer = http::Answer::read(peer, false)?;
    assert_eq!(answer.status, 200, "{:?}", answer.head);
    Ok(String::from_utf8(answer.body).expect("text"))
}

fn chunked(peer: &mut net::TcpStream, path: &str) -> io::Result<http::Answer> {
    let answer = http::Answer::ask(peer, &format!("GET {path}"), "")?;
    assert_eq!(answer.head.field("transfer-encoding"), Some("chunked"));
    Ok(answer)
}

#[test]
fn kinds() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    for long in [0, 10, 5000, 100_000, 3_000_000] {
        let answer = chunked(&mut peer, &format!("/kinds/{long}"))?;
        assert_eq!(answer.head.field("content-type"), Some("application/json"));
        let mut want = br#"{"id":7}{"id":7}{"id":8}"#.to_vec();
        want.extend(b"\x01\x02[3,4][5]true1.5n6cow");
        want.extend(br#"{"a":null}[1,{"a":null}]"#);
        want.extend(b"\0\xff body");
        for letter in *b"bov" {
            want.extend(vec![letter; long]);
        }
        answer.check(200, &want);
    }
    Ok(())
}

#[test]
fn streams() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    for n in [1, 3, 5000] {
        let answer = chunked(&mut peer, &format!("/stream/{n}"))?;
        let media = answer.head.field("content-type");
        assert_eq!(media, Some("text/plain; charset=utf-8"));
        let want: String = (0..n).map(|i| format!("chunk {i}\n")).collect();
        answer.check(200, want.as_bytes());
    }
    http::Answer::ask(&mut peer, "GET /stream/0", "")?.check(204, b"");
    chunked(&mut peer, "/torn/1")?.check(200, b"aa");
    http::Answer::ask(&mut peer, "GET /torn/0", "")?.check(502, b"");
    let events = chunked(&mut peer, "/events")?;
    let media = events.head.field("content-type");
    assert_eq!(media, Some("text/event-stream"));
    assert_eq!(events.head.field("cache-control"), Some("no-cache"));
    events.check(200, b"data: one\ndata: two\n\ndata: [1,2]\n\ndata: 3\n\n");
    http::Answer::ask(&mut peer, "GET /", "")?.check(200, b"Hello world!");
    ask(&mut peer, "/broken")?;
    let mut text = String::new();
    peer.read_to_string(&mut text)?;
    assert!(text.ends_with("\r\n\r\n4\r\nhalf\r\n"), "{text}");
    let mut old = SITE.dial()?;
    write!(old, "GET /stream/2 HTTP/1.0\r\n\r\n")?;
    let answer = http::Answer::last(old)?;
    assert_eq!(answer.head.field("connection"), Some("close"));
    assert_eq!(answer.head.field("transfer-encoding"), None);
    answer.check(200, b"chunk 0\nchunk 1\n");
    let mut bare = SITE.dial()?;
    write!(
        bare,
        "HEAD /stream/2 HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"
    )?;
    http::Head::read(&mut bare)?;
    assert_eq!(bare.read(&mut [0])?, 0);
    Ok(())
}

/// who stands still in a request is told so
#[test]
fn stops() -> io::Result<()> {
    for (line, sent) in [
        ("POST /upload?pause=0", "Content-Length: 4000000\r\n\r\nabc"),
        (
            "POST /upload?pause=0",
            "Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n",
        ),
        ("GET /", ""),
    ] {
        use std::time::{Duration, Instant};
        let mut peer = SITE.dial()?;
        write!(peer, "{line} HTTP/1.1\r\nHost: a\r\n{sent}")?;
        let start = Instant::now();
        assert_eq!(http::Answer::last(peer)?.status, 408);
        assert!(start.elapsed() >= Duration::from_millis(400));
    }
    Ok(())
}

const CHUNKED: &str = "HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n";

#[test]
fn uploads() -> io::Result<()> {
    let bytes: Vec<u8> = (0..3_000_000u32).map(|n| (n % 251) as u8).collect();
    let mut peer = SITE.dial()?;
    for (size, pause) in [(0, 0), (1, 0), (100, 1), (100_000, 1), (3_000_000, 0)] {
        let bytes = &bytes[..size];
        let sum: u64 = bytes.iter().copied().map(u64::from).sum();
        let want = format!("[{size},{sum}]");
        let line = format!("POST /upload?pause={pause}");
        http::Answer::send(&mut peer, &line, "", bytes)?.check(200, want.as_bytes());
        write!(peer, "{line} {CHUNKED}")?;
        let wire = http::Answer::chunks(bytes, 30_011);
        peer.write_all(&wire[..wire.len() - 2])?;
        write!(peer, "Trailer: 1\r\n\r\nGET / HTTP/1.1\r\nHost: a\r\n\r\n")?;
        assert_eq!(body(&mut peer)?, want);
        assert_eq!(body(&mut peer)?, "Hello world!");
    }
    write!(
        peer,
        "POST /upload?pause=0 HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n"
    )?;
    let go = http::Head::read(&mut peer)?;
    assert_eq!(go.0, "HTTP/1.1 100 Continue\r\n\r\n");
    peer.write_all(b"\x01\x02")?;
    assert_eq!(body(&mut peer)?, "[2,3]");
    write!(
        peer,
        "POST /closed HTTP/1.1\r\nHost: a\r\nContent-Length: 1000\r\n\r\n"
    )?;
    http::Answer::read(&mut peer, false)?.check(403, b"");
    peer.write_all(&bytes[..1000])?;
    ask(&mut peer, "/")?;
    assert_eq!(body(&mut peer)?, "Hello world!");
    write!(peer, "POST /upload?pause=0 {CHUNKED}zz\r\n")?;
    assert_eq!(http::Answer::read(&mut peer, false)?.status, 400);
    let mut long = SITE.dial()?;
    write!(
        long,
        "POST /upload?pause=0 HTTP/1.1\r\nHost: a\r\nContent-Length: 5000000\r\n\r\n"
    )?;
    assert_eq!(http::Answer::read(&mut long, false)?.status, 413);
    Ok(())
}

/// what is asked with `Expect` and answered before the body
#[test]
fn asked() -> io::Result<()> {
    let head = "HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 6\r\n\r\n";
    let mut peer = SITE.dial()?;
    write!(peer, "POST /early {head}")?;
    let go = http::Head::read(&mut peer)?;
    assert_eq!(go.0, "HTTP/1.1 100 Continue\r\n\r\n");
    let front = http::Head::until(&mut peer, "first \r\n")?;
    assert!(front.starts_with("HTTP/1.1 200 "), "{front}");
    peer.write_all(b"second")?;
    let rest = http::Head::until(&mut peer, "\r\n0\r\n\r\n")?;
    assert_eq!(rest, "6\r\nsecond\r\n0\r\n\r\n");
    for path in ["POST /closed", "GET /stream/1"] {
        write!(peer, "{path} {head}")?;
        let answer = http::Answer::last(peer)?;
        assert_eq!(answer.head.field("connection"), Some("close"), "{path}");
        assert_ne!(answer.status, 100, "{path}");
        peer = SITE.dial()?;
    }
    Ok(())
}

/// three requests of each of 200 peers under way at once
#[test]
fn many() -> io::Result<()> {
    let peers = (0..200).map(|_| SITE.dial());
    let mut peers = peers.collect::<io::Result<Vec<_>>>()?;
    for peer in &mut peers {
        http::Answer::ask(peer, "GET /", "")?.check(200, b"Hello world!");
    }
    for (at, peer) in peers.iter_mut().enumerate() {
        ask(peer, &format!("/name/number%20{at}"))?;
        ask(peer, "/late/30")?;
        ask(peer, "/")?;
    }
    for (at, peer) in peers.iter_mut().enumerate() {
        assert_eq!(body(peer)?, format!("number {at}"));
        assert_eq!(body(peer)?, "30");
        assert_eq!(body(peer)?, "Hello world!");
    }
    Ok(())
}

/// a door of HTTP/1 knows HTTP/2 by its first bytes, however they come
#[test]
fn preface() -> io::Result<()> {
    use dope_test::http2::Peer;
    let mut peer = Peer(SITE.dial()?);
    for byte in Peer::PREFACE {
        peer.0.write_all(&[*byte])?;
    }
    peer.send(4, 0, 0, b"")?;
    for (kind, bits) in [(4, 0), (8, 0), (4, 1)] {
        peer.take(kind, bits, 0)?;
    }
    peer.get(1, "/")?;
    peer.answer(1, b"Hello world!")
}
