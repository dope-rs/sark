use dope_test::http;
use sark::request;
use sark_fiber::run;
use std::{
    io::{self, Read as _, Write as _},
    net, sync,
};

pub mod common;

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 1)]
struct Site;

struct Key(u32);

#[sark::routes]
impl Site {
    #[sark::layer]
    async fn known(#[header("x-key")] key: Option<u32>) -> sark::Result<Key> {
        use dope::timer::Span;
        use sark_fiber::time::sleep;
        sleep(Span::ms(2)).await;
        Ok(Key(key.ok_or(sark::Status::UNAUTHORIZED)?))
    }

    #[sark::layer]
    async fn signed(body: request::Body<'_>) -> sark::Result<usize> {
        match body.first() {
            Some(b'[') => Ok(body.len()),
            _ => Err(sark::Status::FORBIDDEN.into()),
        }
    }

    #[post("/sum/:id", limit = 100_000)]
    #[layer(Self::known)]
    async fn sum(
        key: Key,
        id: u32,
        #[query(default = 0)] plus: u32,
        #[json] list: Vec<u32>,
    ) -> u32 {
        key.0 + id + plus + list.iter().sum::<u32>()
    }

    #[post("/signed", limit = 100)]
    #[layer(Self::signed)]
    async fn both(size: usize, #[json] list: Vec<u32>) -> [usize; 2] {
        [size, list.len()]
    }

    #[get("/key")]
    #[layer(Self::known)]
    async fn key(key: Key) -> u32 {
        key.0
    }

    #[post("/upload", limit = 10)]
    #[layer(Self::known)]
    async fn upload(
        key: Key,
        mut upload: sark_fiber::Upload,
        mut out: sark_fiber::Stream,
    ) -> sark::Result<()> {
        let mut size = 0;
        while let Some(chunk) = upload.chunk().await? {
            size += chunk.len();
        }
        out.send(format!("{} {size}", key.0)).await
    }
}

fn ask(
    peer: &mut net::TcpStream,
    line: &str,
    fields: &str,
    body: &str,
) -> io::Result<http::Answer> {
    if body.is_empty() {
        return http::Answer::ask(peer, line, fields);
    }
    let fields = format!("Content-Type: application/json\r\n{fields}");
    http::Answer::send(peer, line, &fields, body.as_bytes())
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

const KEY: &str = "x-key: 7\r\n";

#[test]
fn order() -> io::Result<()> {
    let mut peer = SITE.dial()?;
    for (line, fields, body, status, text) in [
        ("POST /sum/1?plus=2", KEY, "[3,4]", 200, "17"),
        ("POST /sum/x?plus=y", "", "{", 401, ""),
        (
            "POST /sum/x?plus=y",
            "x-key: z\r\n",
            "{",
            422,
            "invalid x-key",
        ),
        ("POST /sum/x?plus=y", KEY, "{", 422, "invalid id"),
        ("POST /sum/1?plus=y", KEY, "{", 422, "invalid plus"),
        ("POST /sum/1", KEY, "{", 400, "invalid body"),
        ("POST /sum/1", KEY, "[\"a\"]", 422, "invalid body"),
        ("POST /signed", "", "[1,2,3]", 200, "[7,3]"),
        ("POST /signed", "", " [1]", 403, ""),
        ("GET /key", KEY, "", 200, "7"),
        ("GET /key", "", "", 401, ""),
    ] {
        ask(&mut peer, line, fields, body)?.check(status, text.as_bytes());
    }
    let long = format!("[{}1]", "1,".repeat(40_000));
    ask(&mut peer, "POST /sum/1", KEY, &long)?.check(200, b"40009");
    write!(
        peer,
        "POST /sum/1 HTTP/1.1\r\nHost: a\r\nx-key: 7\r\nContent-Type: application/json\r\n\
         Transfer-Encoding: chunked\r\n\r\n"
    )?;
    peer.write_all(&http::Answer::chunks(long.as_bytes(), 9_999))?;
    http::Answer::read(&mut peer, false)?.check(200, b"40009");
    let wide = "1".repeat(100_001);
    let answer = ask(&mut SITE.dial()?, "POST /sum/1", KEY, &wide)?;
    assert_eq!(answer.status, 413);
    Ok(())
}

#[test]
fn waits() -> io::Result<()> {
    use dope_test::http::Head;
    let head = "HTTP/1.1\r\nHost: a\r\nContent-Type: application/json\r\n\
                Content-Length: 5\r\nExpect: 100-continue\r\n";
    let mut peer = SITE.dial()?;
    write!(peer, "POST /sum/1 {head}\r\n")?;
    let answer = http::Answer::last(peer)?;
    answer.check(401, b"");
    assert_eq!(answer.head.field("connection"), Some("close"));
    let mut peer = SITE.dial()?;
    write!(peer, "POST /sum/1 {head}x-key: 7\r\n\r\n")?;
    let go = Head::read(&mut peer)?;
    assert_eq!(go.0, "HTTP/1.1 100 Continue\r\n\r\n");
    peer.write_all(b"[3,4]")?;
    http::Answer::read(&mut peer, false)?.check(200, b"15");
    write!(
        peer,
        "POST /upload HTTP/1.1\r\nHost: a\r\nx-key: 7\r\nContent-Length: 5\r\n\r\n12345"
    )?;
    let head = Head::read(&mut peer)?;
    assert_eq!(head.field("transfer-encoding"), Some("chunked"));
    let mut text = [0; 16];
    peer.read_exact(&mut text)?;
    assert_eq!(&text, b"0003\r\n7 5\r\n0\r\n\r\n");
    Ok(())
}

#[test]
fn two() -> io::Result<()> {
    use dope_test::http2::Peer;
    let mut peer = Peer::dial(SITE.0)?;
    let json = Peer::field("content-type", "application/json");
    let both = [&json[..], &Peer::field("x-key", "7")].concat();
    for (id, fields) in [(1, both), (3, json)] {
        let head = Peer::head(id, 3, "/sum/1", &fields, false);
        peer.0.write_all(&head)?;
    }
    let head = peer.take(1, 5, 3)?;
    assert_eq!(Peer::status(&head)?, 401);
    assert_eq!(peer.take(3, 0, 3)?, [0; 4]);
    peer.send(0, 1, 1, b"[3,4]")?;
    assert_eq!(Peer::status(&peer.take(1, 4, 1)?)?, 200);
    assert_eq!(peer.take(0, 1, 1)?, b"15");
    peer.get(5, "/key")?;
    assert_eq!(Peer::status(&peer.take(1, 5, 5)?)?, 401);
    Ok(())
}
