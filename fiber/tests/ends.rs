//! what a status, a verb and a page make of an answer, over each wire

pub mod common;

use fiber::{run, ws};
use std::{
    io::{self, Write as _},
    net, path, sync,
};

struct Inputs {
    door: net::SocketAddr,
    dir: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, workers = 1,
         h3 = inputs.door, h1 = inputs.door,
         tls = dope_tls::Rustls, cert = inputs.dir.join("cert"), key = inputs.dir.join("key"))]
struct Site;

/// a code that ends no request is answered with 418
fn status(code: u16) -> sark::Status {
    sark::Status::from_u16(code).unwrap_or(sark::Status::IM_A_TEAPOT)
}

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "ok";

    #[get("/bare/:code")]
    fn bare(code: u16) -> sark::Status {
        status(code)
    }

    #[get("/text/:code")]
    fn text(code: u16) -> (sark::Status, &'static str) {
        (status(code), "body")
    }

    #[get("/own/:code")]
    fn own(code: u16) -> (sark::Status, String) {
        (status(code), "body".into())
    }

    #[get("/made/:n", status = 201)]
    async fn made(n: u16) -> sark::Result<Option<String>> {
        match n {
            0 => Err(sark::error!(409)),
            1 => Ok(None),
            _ => Ok(Some("body".into())),
        }
    }

    #[get("/lent/:n", status = 203)]
    fn lent(n: u16) -> Option<&'static str> {
        (n != 0).then_some("body")
    }

    #[get("/taken", status = 202)]
    async fn taken() -> sark::Result<()> {
        Ok(())
    }

    #[get("/gone", status = 410)]
    const GONE: &str = "body";

    #[get("/none", status = 204)]
    fn none() {}

    #[get("/parts/:n")]
    async fn parts(n: u16, mut out: fiber::Stream) -> sark::Result<()> {
        for _ in 0..n {
            out.send("part").await?;
        }
        Ok(())
    }

    #[get("/ws")]
    async fn talk(ws: ws::Upgrade) -> sark::Result<()> {
        ws.open().await?;
        Ok(())
    }
}

struct Home {
    door: common::Door,
    dir: path::PathBuf,
}

static SITE: sync::LazyLock<Home> = sync::LazyLock::new(|| {
    use dope_test::Cert;
    let dir = common::Door::home("ends").expect("folder");
    Cert::new(&dir).expect("certificate");
    let own = dir.clone();
    let door = common::Door::open(|door| Site::run(Inputs { door, dir: own }));
    Home { door, dir }
});

/// what one wire said: the status, the bytes of its head, the body
type Said = (u16, Vec<u8>, Vec<u8>);

/// the next answer on the connection stands right behind it, unless the head ends that
fn one(line: &str, fields: &str) -> io::Result<Said> {
    use dope_test::http::Answer;
    let mut peer = SITE.door.dial()?;
    write!(
        peer,
        "{line} HTTP/1.1\r\nHost: a\r\n{fields}\r\nGET / HTTP/1.1\r\nHost: a\r\n\r\n"
    )?;
    let answer = Answer::read(&mut peer, line.starts_with("HEAD "))?;
    if answer.head.0.contains("\r\nconnection: close\r\n") {
        use std::io::Read as _;
        let mut rest = Vec::new();
        peer.read_to_end(&mut rest)?;
        assert!(rest.is_empty(), "{line}");
    } else {
        Answer::read(&mut peer, false)?.check(200, b"ok");
    }
    Ok((answer.status, answer.head.0.into(), answer.body))
}

/// a body that is not there costs no frame, the head is the end
fn two(line: &str) -> io::Result<Said> {
    use dope_test::http2::Peer;
    let mut peer = Peer::dial(SITE.door.0)?;
    let (verb, path) = line.split_once(' ').expect("a verb and a path");
    let block = [
        &[2, verb.len() as u8],
        verb.as_bytes(),
        &[0x86, 1, 1, b'a', 4, path.len() as u8],
        path.as_bytes(),
    ];
    peer.send(1, 5, 1, &block.concat())?;
    let head = peer.read()?;
    let (mut body, mut bits) = (Vec::new(), head.bits);
    while bits & 1 == 0 {
        let part = peer.read()?;
        assert_eq!((part.kind, part.id), (0, 1), "{line}");
        body.extend(part.body);
        bits = part.bits;
    }
    assert_eq!(body.is_empty(), head.bits & 1 == 1, "{line}");
    Ok((Peer::status(&head.body)?, head.body, body))
}

fn three(far: &mut common::Far<'_, '_>, line: &str) -> Said {
    use dope_test::http3::Frame;
    let (verb, path) = line.split_once(' ').expect("a verb and a path");
    let row = if verb == "HEAD" { 18 } else { 17 };
    let at = far.ask(Frame::head(row, path, b""));
    let answer = far.answer(at);
    let head = Frame::read(&mut &far.end(at).said[..]).expect("a head");
    assert!(answer.parts.iter().all(|part| !part.is_empty()), "{line}");
    (answer.status, head.body, answer.parts.concat())
}

fn has_line(head: &[u8], line: &[u8]) -> bool {
    head.windows(line.len()).any(|part| part == line)
}

fn each(mut check: impl FnMut(&str, [Said; 3]), lines: &[&str]) {
    let near = |line: &&str| [one(line, "").expect("HTTP/1"), two(line).expect("HTTP/2")];
    // the guest of HTTP/3 comes last: nobody turns him while the others are waited for
    let near: Vec<_> = lines.iter().map(near).collect();
    common::Far::open(SITE.door.0, &SITE.dir.join("cert"), None, |mut far| {
        for (line, [first, second]) in lines.iter().zip(near) {
            check(line, [first, second, three(&mut far, line)]);
        }
    });
}

#[test]
fn table() {
    let mut lines = Vec::new();
    for code in [200, 204, 205, 304, 404, 426] {
        for page in ["text", "own", "bare"] {
            lines.extend(["GET", "HEAD"].map(|verb| format!("{verb} /{page}/{code}")));
        }
    }
    let lines: Vec<_> = lines.iter().map(String::as_str).collect();
    each(
        |line, said| {
            use dope_test::http::Head;
            let (path, code) = line.rsplit_once('/').expect("a code");
            let code = code.parse().expect("a number");
            let has_text = !path.ends_with("/bare") && !matches!(code, 204 | 205 | 304);
            let body: &[u8] = if has_text && line.starts_with("GET ") {
                b"body"
            } else {
                b""
            };
            let size = match code {
                204 | 304 => None,
                _ if has_text => Some("4"),
                _ => Some("0"),
            };
            let [(_, first, _), (_, second, _), _] = &said;
            let first = Head(String::from_utf8_lossy(first).into());
            assert_eq!(first.field("content-length"), size, "{line}");
            assert_eq!(has_line(second, b"\x5c\x010"), size == Some("0"), "{line}");
            for (status, _, text) in &said {
                assert_eq!((*status, &text[..]), (code, body), "{line}");
            }
        },
        &lines,
    );
}

/// the status of a route is that of an answer that went well: an error has its own, and `None` is 404
#[test]
fn route() {
    let says = [
        ("GET /made/0", 409, ""),
        ("GET /made/1", 404, ""),
        ("GET /made/2", 201, "body"),
        ("GET /lent/0", 404, ""),
        ("GET /lent/1", 203, "body"),
        ("GET /taken", 202, ""),
        ("GET /gone", 410, "body"),
        ("GET /none", 204, ""),
    ];
    let mut wants = says.iter();
    each(
        |line, said| {
            let (_, code, body) = wants.next().expect("a line");
            for (status, _, text) in said {
                assert_eq!((status, &text[..]), (*code, body.as_bytes()), "{line}");
            }
        },
        &says.map(|says| says.0),
    );
}

/// who asks for the head alone gets it, and its page is let go
#[test]
fn parts() {
    each(
        |line, said| {
            let body = if line.starts_with("GET ") {
                b"part".repeat(3)
            } else {
                Vec::new()
            };
            for (status, _, text) in said {
                assert_eq!((status, &text), (200, &body), "{line}");
            }
        },
        &["GET /parts/3", "HEAD /parts/3", "HEAD /parts/60000"],
    );
}

/// what only says that an answer follows is none
#[test]
fn interim() {
    each(
        |line, said| {
            for (status, _, _) in said {
                assert_eq!(status, 418, "{line}");
            }
        },
        &["GET /bare/100", "GET /text/101", "HEAD /own/103"],
    );
}

/// only a wire that can change is asked to
#[test]
fn upgrade() -> io::Result<()> {
    each(
        |line, said| {
            let [(first, head, _), (second, two, _), (third, three, _)] = &said;
            assert_eq!([*first, *second, *third], [426, 400, 400], "{line}");
            for text in [
                &b"\r\nconnection: upgrade\r\n"[..],
                b"\r\nupgrade: websocket\r\n",
                b"\r\nsec-websocket-version: 13\r\n",
            ] {
                assert!(has_line(head, text), "{}", head.escape_ascii());
            }
            assert!(!has_line(two, b"websocket") && !has_line(three, b"websocket"));
        },
        &["GET /ws"],
    );
    let (status, head, _) = one("GET /ws", "Connection: close\r\n")?;
    assert_eq!(status, 426);
    for text in [
        &b"\r\nconnection: upgrade\r\n"[..],
        b"\r\nconnection: close\r\n",
    ] {
        assert!(has_line(&head, text), "{}", head.escape_ascii());
    }
    Ok(())
}
