pub mod common;

use dope::timer;
use dope_fiber::time;
use dope_test::http3;
use sark::files;
use sark_fiber::run;
use std::{borrow, cell, io, net, path, sync};

const FORM: &[u8] = b"--XX\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\none\r\n\
--XX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a\"\r\n\r\ntwo\r\n--X-\r\r\n--XX--\r\n";
const FILE: usize = 9 << 20;

struct Inputs {
    door: net::SocketAddr,
    dir: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, workers = 2, peers = 4096,
         h3 = inputs.door, h1 = inputs.door,
         tls = dope_tls::Rustls, cert = inputs.dir.join("cert"), key = inputs.dir.join("key"))]
struct Site {
    #[state(value = cell::Cell::new(0))]
    live: cell::Cell<u32>,
    #[resource(from = inputs.dir)]
    files: sark_fiber::Folder,
}

#[sark::routes]
impl Site {
    #[get("/")]
    const HOME: &str = "ok";

    #[get("/wait/:ms")]
    async fn wait(ms: u32) -> u32 {
        time::sleep(timer::Span::ms(ms.into())).await;
        ms
    }

    /// keeps what it borrows, a part of its path and one of its query
    #[get("/hello/:name")]
    async fn hello(name: borrow::Cow<'_, str>, #[query] to: borrow::Cow<'_, str>) -> String {
        time::sleep(timer::Span::ms(1)).await;
        format!("{name} to {to}")
    }

    #[post("/sum", limit = 7)]
    fn sum(#[json] pair: [u16; 2]) -> u32 {
        pair.into_iter().map(u32::from).sum()
    }

    #[post("/count", limit = 3_000_000)]
    async fn count(mut body: sark_fiber::Upload) -> sark::Result<usize> {
        let mut n = 0;
        while let Some(bytes) = body.chunk().await? {
            assert!(bytes.iter().all(|byte| *byte == 42));
            n += bytes.len();
        }
        Ok(n)
    }

    /// says of each part how long it is
    #[post("/parts", limit = 40)]
    async fn parts(mut body: sark_fiber::Upload, mut out: sark_fiber::Stream) -> sark::Result<()> {
        while let Some(bytes) = body.chunk().await? {
            let size = bytes.len();
            out.send(format!("{size};")).await?;
        }
        Ok(())
    }

    #[post("/form")]
    async fn form(mut form: sark_fiber::Multipart) -> sark::Result<String> {
        let mut said = String::new();
        while let Some(field) = form.next_field().await? {
            said += &format!("{}=", field.name());
            said += &field.text().await?;
        }
        Ok(said)
    }

    #[get("/list")]
    async fn list(mut out: sark_fiber::Stream) -> sark::Result<()> {
        for _ in 0..20000 {
            out.send("word").await?;
        }
        Ok(())
    }

    #[get("/tick")]
    async fn tick(mut out: sark_fiber::Events) -> sark::Result<()> {
        for n in 1..=3u32 {
            out.send(n).await?;
        }
        Ok(())
    }

    #[get("/file/*name")]
    async fn file(&self, name: files::Name) -> sark::Result<sark_fiber::File> {
        self.files.open(&name).await
    }

    #[get("/fail")]
    async fn fail() -> sark::Result<()> {
        Err(sark::Status::INTERNAL_SERVER_ERROR.cause("before"))
    }

    #[get("/late")]
    async fn late(mut out: sark_fiber::Stream) -> sark::Result<()> {
        out.send("first").await?;
        time::sleep(timer::Span::ms(5)).await;
        Err(sark::Status::INTERNAL_SERVER_ERROR.cause("after"))
    }

    #[get("/held")]
    async fn held(&self) {
        use dope_test::Live;
        let _held = Live::new(&self.live);
        time::sleep(timer::Span::NEVER).await;
    }

    #[get("/live/:want")]
    async fn live(&self, want: u32) -> u32 {
        for _ in 0..100 {
            if self.live.get() == want {
                break;
            }
            time::sleep(timer::Span::ms(5)).await;
        }
        self.live.get()
    }
}

struct Home {
    door: common::Door,
    dir: path::PathBuf,
}

static SITE: sync::LazyLock<Home> = sync::LazyLock::new(|| {
    use dope_test::Cert;
    use std::fs::write;
    let dir = common::Door::home("three").expect("folder");
    Cert::new(&dir).expect("certificate");
    write(dir.join("big.txt"), vec![b'X'; FILE]).expect("file");
    let own = dir.clone();
    let door = common::Door::open(|door| Site::run(Inputs { door, dir: own }));
    Home { door, dir }
});

/// a connection of its own
fn far(test: impl FnOnce(common::Far<'_, '_>)) {
    common::Far::open(SITE.door.0, &SITE.dir.join("cert"), None, test);
}

const GET: u8 = 17;
const POST: u8 = 20;

fn get(path: &str) -> Vec<u8> {
    http3::Frame::head(GET, path, b"")
}

fn post(path: &str, media: &str, parts: &[&[u8]]) -> Vec<u8> {
    let media = http3::Frame::field("content-type", media);
    let mut wire = http3::Frame::head(POST, path, &media);
    for part in parts {
        wire.extend(http3::Frame::wire(0, part));
    }
    wire
}

#[test]
fn pages() {
    far(|mut far| {
        for (path, want) in [
            ("/", &b"ok"[..]),
            ("/hello/ada?to=bob", b"ada to bob"),
            ("/wait/20", b"20"),
        ] {
            let at = far.ask(get(path));
            let answer = far.answer(at);
            assert_eq!(
                (answer.status, &answer.parts[..]),
                (200, &[want.to_vec()][..])
            );
        }
    });
}

/// a hundred pages wait on one connection
#[test]
fn many() {
    far(|mut far| {
        let first = far.ask(get("/"));
        far.end(first);
        let all = [(); 100].map(|()| far.ask(get("/wait/20")));
        for at in all {
            assert_eq!(far.answer(at).parts, [b"20"]);
        }
    });
}

#[test]
fn bodies() {
    far(|mut far| {
        let json = "application/json";
        let sum = far.ask(post("/sum", json, &[b"[12,", b"30]"]));
        let count = far.ask(post("/count", json, &[&vec![42; 3_000_000]]));
        assert_eq!(far.answer(sum).parts, [b"42"]);
        assert_eq!(far.answer(count).parts, [b"3000000"]);
    });
}

/// the pieces of a body that have come together are one part for its page
#[test]
fn parts() {
    far(|mut far| {
        let ten = http3::Frame::wire(0, b"abc").repeat(10);
        let more = [
            http3::Frame::wire(33, b"any"),
            http3::Frame::wire(0, b""),
            http3::Frame::wire(0, b"x"),
            http3::Frame::wire(1, &[0, 0]),
        ];
        let long = http3::Frame::wire(0, b"0123456789a");
        for (more, want, end) in [
            (vec![], b"30;", Ok(())),
            (more.concat(), b"31;", Ok(())),
            // what is too much is said when the page has had what stands in front of it
            (long, b"30;", Err(0x102)),
        ] {
            let head = post("/parts", "text/plain", &[]);
            let at = far.ask([head, ten.clone(), more].concat());
            let talk = far.end(at);
            assert_eq!(talk.end, Some(end));
            if end.is_ok() {
                assert_eq!(far.answer(at).parts, [want]);
            }
        }
    });
}

/// a form in pieces of any size, among frames that nobody knows, with a trailer
#[test]
fn forms() {
    far(|mut far| {
        let media = http3::Frame::field("content-type", "multipart/form-data; boundary=XX");
        for step in [1, 10, 19, 28, 37] {
            let mut wire = http3::Frame::head(POST, "/form", &media);
            for (at, piece) in FORM.chunks(step).enumerate() {
                wire.extend(http3::Frame::wire(0, piece));
                if at % 7 == 3 && piece.len() == step {
                    wire.extend(http3::Frame::wire(33, b"any"));
                    wire.extend(http3::Frame::wire(0, b""));
                }
            }
            wire.extend(http3::Frame::wire(1, &[0, 0]));
            let at = far.ask(wire);
            assert_eq!(far.answer(at).parts, [b"note=onefile=two\r\n--X-\r"]);
        }
    });
}

#[test]
fn streams() {
    far(|mut far| {
        let list = far.ask(get("/list"));
        let tick = far.ask(get("/tick"));
        let answer = far.answer(list);
        assert!(answer.parts.len() > 1 && answer.parts.concat() == b"word".repeat(20000));
        let said = far.answer(tick).parts.concat();
        assert_eq!(said, b"data: 1\n\ndata: 2\n\ndata: 3\n\n");
    });
}

#[test]
fn file() {
    far(|mut far| {
        let at = far.ask(get("/file/big.txt"));
        let answer = far.answer(at);
        assert!(answer.parts == [vec![b'X'; FILE]], "{}", answer.status);
    });
}

#[test]
fn fails() {
    far(|mut far| {
        let before = far.ask(get("/fail"));
        let after = far.ask(get("/late"));
        assert_eq!(far.answer(before).status, 500);
        assert_eq!(far.end(after).end, Some(Err(0x102)));
    });
}

/// what a page holds is dropped when nobody wants it any more
#[test]
fn held() {
    far(|mut far| {
        let held = far.ask(get("/held"));
        let one = far.ask(get("/live/1"));
        assert_eq!(far.answer(one).parts, [b"1"]);
        far.cut(held);
        let none = far.ask(get("/live/0"));
        assert_eq!(far.answer(none).parts, [b"0"]);
    });
}

/// each worker answers whoever dials him by his number, and over HTTP/1 beside it
#[test]
fn workers() -> io::Result<()> {
    use dope_test::http::Answer;
    let cert = SITE.dir.join("cert");
    for at in 0..2 {
        use dope_quic::endpoint::Worker;
        common::Far::open(SITE.door.0, &cert, Worker::new(at, 2), |mut far| {
            let at = far.ask(get("/"));
            assert_eq!(far.answer(at).parts, [b"ok"]);
        });
    }
    Answer::ask(&mut SITE.door.dial()?, "GET /", "")?.check(200, b"ok");
    Ok(())
}
