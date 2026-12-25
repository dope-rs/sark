use dope::timer;
use dope_test::http;
use sark::files;
use sark_fiber::run;
use std::{
    io::{self, Write as _},
    net, num, path, thread, time,
};

const APP: &str = "http://localhost:8081";

#[derive(clap::Parser)]
#[command(ignore_errors = true)]
struct Args {
    #[arg(long)]
    door: Option<net::SocketAddr>,
    #[arg(long)]
    other: Option<net::SocketAddr>,
    #[arg(long)]
    workers: Option<num::NonZeroUsize>,
    #[arg(long, default_value = ".")]
    root: path::PathBuf,
}

#[derive(sark::Server)]
#[server(inputs = Args, policy = run::Public, h1 = inputs.door.expect("door"), workers = 1, log = ::dope_test::Told)]
#[http(access = true, uncached = true, cors = APP, body = 8)]
struct Told {
    #[resource(from = inputs.root)]
    files: sark_fiber::Folder,
}

#[sark::routes]
impl Told {
    #[get("/")]
    const HOME: &str = "hello";

    #[get("/said")]
    fn said() -> String {
        dope_test::Told::said().join("\n")
    }

    #[post("/text")]
    fn text(#[body] body: String) -> String {
        body
    }

    #[get("/file/*name")]
    async fn file(&self, name: files::Name) -> sark::Result<sark_fiber::File> {
        self.files.open(&name).await
    }

    #[get("/late/:n")]
    async fn late(n: u32) -> sark::Result<u32> {
        sark_fiber::time::sleep(timer::Span::ms(20)).await;
        if n == 0 {
            use sark::Status;
            return Err(Status::BAD_GATEWAY.cause("no answer behind us"));
        }
        Ok(n)
    }

    #[get("/stream/:n")]
    async fn stream(n: usize, mut out: sark_fiber::Stream) -> sark::Result<()> {
        for i in 0..n {
            out.send(format!("chunk {i}\n")).await?;
            sark_fiber::time::sleep(timer::Span::ms(5)).await;
        }
        Ok(())
    }
}

#[derive(sark::Server)]
#[server(
    inputs = Args,
    policy = run::Public,
    listen = [
        sark::Listener::Http(inputs.door.expect("door")),
        sark::Listener::Http(inputs.other.expect("other")),
    ],
    workers = inputs.workers,
)]
#[http(worker_rate = run::Rate::new(20, time::Duration::from_mins(1)))]
struct Slow;

#[sark::routes]
impl Slow {
    #[get("/")]
    const HOME: &str = "hello";

    #[post("/text")]
    async fn text(#[body] body: String) -> String {
        body
    }
}

fn lines(peer: &mut net::TcpStream) -> io::Result<Vec<String>> {
    let said = http::Answer::ask(peer, "GET /said", "")?;
    let said = String::from_utf8(said.body).expect("text");
    let lines = said.lines().map(str::to_owned);
    Ok(lines.filter(|line| !line.contains(" /said ")).collect())
}

fn check(line: &str, id: &str, want: &str) {
    let mut words: Vec<&str> = line.split(' ').collect();
    let time = words.remove(6);
    assert!(time.len() >= 8 && time.parse::<f64>().is_ok(), "{line}");
    assert_eq!(words.join(" "), format!("info {id} {want}"));
}

fn marked(head: &http::Head) -> &str {
    assert_eq!(
        (
            head.field("cache-control"),
            head.field("access-control-allow-origin"),
        ),
        (Some("private, no-store"), Some(APP)),
        "{head:?}",
    );
    let id = head.field("x-request-id").expect("id");
    assert!(id.len() == 16 && id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    id
}

fn told(child: &dope_test::Server) -> io::Result<()> {
    let mut peer = child.dial()?;
    let mut seen = Vec::new();
    for (line, fields, want) in [
        ("GET /", "", "GET / 200 5 127.0.0.1"),
        ("GET /?a=1&b=%20", "", "GET /?a=1&b=%20 200 5 127.0.0.1"),
        ("HEAD /", "", "HEAD / 200 0 127.0.0.1"),
        ("GET /late/7", "", "GET /late/7 200 1 127.0.0.1"),
        ("GET /none", "", "GET /none 404 0 127.0.0.1"),
        ("PUT /text", "", "PUT /text 405 0 127.0.0.1"),
        ("GET /late/x", "", "GET /late/x 422 9 127.0.0.1"),
    ] {
        let head = http::Answer::ask(&mut peer, line, fields)?.head;
        let id = marked(&head).to_owned();
        assert!(!seen.contains(&id));
        assert_eq!(head.field("access-control-allow-methods"), None);
        let said = lines(&mut peer)?;
        assert_eq!(said.len(), 1, "{line}: {said:?}");
        check(&said[0], &id, want);
        seen.push(id);
    }
    let text = "content-type: text/plain\r\n";
    let answer = http::Answer::send(&mut peer, "POST /text", text, b"123456789")?;
    let said = lines(&mut peer)?;
    check(&said[0], marked(&answer.head), "POST /text 413 0 127.0.0.1");
    let answer = http::Answer::ask(&mut peer, "GET /late/0", "")?;
    answer.check(502, b"");
    let said = lines(&mut peer)?;
    assert_eq!(said.len(), 2);
    assert_eq!(
        said[0],
        "error GET /late/:n answered 502 Bad Gateway: no answer behind us"
    );
    check(
        &said[1],
        marked(&answer.head),
        "GET /late/0 502 0 127.0.0.1",
    );
    write!(
        peer,
        "GET / HTTP/1.1\r\nHost: a\r\n\r\nGET /late/8 HTTP/1.1\r\nHost: a\r\n\r\n"
    )?;
    let one = http::Answer::read(&mut peer, false)?;
    let two = http::Answer::read(&mut peer, false)?;
    let said = lines(&mut peer)?;
    check(&said[0], marked(&one.head), "GET / 200 5 127.0.0.1");
    check(&said[1], marked(&two.head), "GET /late/8 200 1 127.0.0.1");
    Ok(())
}

fn granted(child: &dope_test::Server) -> io::Result<()> {
    let mut peer = child.dial()?;
    let answer = http::Answer::ask(
        &mut peer,
        "OPTIONS /text",
        "origin: http://localhost:8081\r\naccess-control-request-method: POST\r\n\
         access-control-request-headers: content-type, x-user\r\n",
    )?;
    answer.check(204, b"");
    let head = &answer.head;
    let id = marked(head);
    assert_eq!(head.field("access-control-allow-methods"), Some("POST"));
    assert_eq!(
        head.field("access-control-allow-headers"),
        Some("content-type, x-user")
    );
    assert_eq!(head.field("access-control-max-age"), Some("86400"));
    check(&lines(&mut peer)?[0], id, "OPTIONS /text 204 0 127.0.0.1");
    http::Answer::ask(&mut peer, "OPTIONS /none", "")?.check(404, b"");
    lines(&mut peer)?;
    Ok(())
}

fn streams(child: &dope_test::Server) -> io::Result<()> {
    use std::time::Instant;
    let mut peer = child.dial()?;
    let answer = http::Answer::ask(&mut peer, "GET /stream/2", "")?;
    assert_eq!(answer.head.field("transfer-encoding"), Some("chunked"));
    let id = marked(&answer.head);
    check(&lines(&mut peer)?[0], id, "GET /stream/2 200 - 127.0.0.1");
    let mut other = child.dial()?;
    write!(other, "GET /stream/100000 HTTP/1.1\r\nHost: a\r\n\r\n")?;
    let head = http::Head::read(&mut other)?;
    let id = marked(&head);
    drop(other);
    let start = Instant::now();
    loop {
        let said = lines(&mut peer)?;
        if let [line] = &said[..] {
            let line = line.strip_suffix(" cancelled").expect("cancelled");
            check(line, id, "GET /stream/100000 200 - 127.0.0.1");
            return Ok(());
        }
        assert!(said.is_empty() && start.elapsed().as_secs() < 5, "{said:?}");
        thread::sleep(time::Duration::from_millis(10));
    }
}

/// one line for a large file, though its answer waits for the disk before its first word
fn large(child: &dope_test::Server) -> io::Result<()> {
    let mut peer = child.dial()?;
    for (line, fields, want) in [
        (
            "GET /file/large",
            "",
            "GET /file/large 200 2000000 127.0.0.1",
        ),
        ("HEAD /file/large", "", "HEAD /file/large 200 0 127.0.0.1"),
        (
            "GET /file/large",
            "range: bytes=0-6\r\n",
            "GET /file/large 206 7 127.0.0.1",
        ),
        ("GET /file/none", "", "GET /file/none 404 0 127.0.0.1"),
    ] {
        let head = http::Answer::ask(&mut peer, line, fields)?.head;
        let said = lines(&mut peer)?;
        assert_eq!(said.len(), 1, "{line}: {said:?}");
        check(&said[0], marked(&head), want);
    }
    Ok(())
}

fn two(child: &dope_test::Server) -> io::Result<()> {
    use dope_test::http2::Peer;
    let mut peer = Peer::open(child.dial()?)?;
    for (id, path) in [(1, "/"), (3, "/late/5"), (5, "/none"), (7, "/stream/1")] {
        peer.get(id, path)?;
        let block = loop {
            let frame = peer.read()?;
            if (frame.kind, frame.id) == (1, id) {
                break frame.body;
            }
        };
        for text in [
            &b"\x0cx-request-id\x10"[..],
            b"\x11private, no-store",
            b"\x15http://localhost:8081",
        ] {
            assert!(
                block.windows(text.len()).any(|part| part == text),
                "{}",
                block.escape_ascii()
            );
        }
    }
    Ok(())
}

fn dials(child: &dope_test::Server, count: usize) -> io::Result<Vec<net::TcpStream>> {
    (0..count).map(|_| child.dial()).collect()
}

fn paced(child: &dope_test::Server, other: net::SocketAddr) -> io::Result<()> {
    let mut peers = dials(child, 5)?;
    for peer in &mut peers {
        for line in ["GET /", "GET /none", "GET /", "PUT /text"] {
            assert_ne!(http::Answer::ask(peer, line, "")?.status, 429);
        }
    }
    for peer in &mut peers {
        let answer = http::Answer::ask(
            peer,
            "POST /text",
            "content-type: text/plain\r\ncontent-length: 1000000\r\nexpect: 100-continue\r\n",
        )?;
        answer.check(429, b"");
        let wait: u32 = answer
            .head
            .field("retry-after")
            .and_then(|wait| wait.parse().ok())
            .expect("seconds");
        assert!((1..=3).contains(&wait), "{wait}");
        assert_eq!(answer.head.field("x-request-id"), None);
        assert_eq!(answer.head.field("cache-control"), None);
    }
    let mut six = net::TcpStream::connect(other)?;
    http::Answer::ask(&mut six, "GET /", "")?.check(200, b"hello");
    thread::sleep(time::Duration::from_millis(3050));
    let mut peer = child.dial()?;
    http::Answer::ask(&mut peer, "GET /", "")?.check(200, b"hello");
    http::Answer::ask(&mut peer, "GET /", "")?.check(429, b"");
    Ok(())
}

/// two workers that count for themselves; both listen once the first peer has its answers
fn apart(child: &dope_test::Server) -> io::Result<()> {
    use dope::native::Host;
    use dope_sys::socket::Prepare as _;
    // one may take everybody in where the kernel spreads nobody
    let least = if Host::SPREADS { 40 } else { 20 };
    let mut count = 0;
    for crowd in [1, 24] {
        for mut peer in dials(child, crowd)? {
            while http::Answer::ask(&mut peer, "GET /", "")?.status == 200 {
                count += 1;
            }
        }
    }
    assert!((least..=44).contains(&count), "{count}");
    Ok(())
}

fn main() -> io::Result<()> {
    use dope_test::Dir;
    use std::{fs::File, net::TcpListener};
    let args: Args = clap::Parser::parse();
    if args.other.is_some() {
        Slow::run(args).expect("serve");
        return Ok(());
    }
    if args.door.is_some() {
        Told::run(args).expect("serve");
        return Ok(());
    }
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "around");
    File::create(dir.join("large"))?.set_len(2_000_000)?;
    let child = dope_test::Server::new(&["--root", &dir.display().to_string()])?;
    told(&child)?;
    granted(&child)?;
    streams(&child)?;
    large(&child)?;
    two(&child)?;
    let other = TcpListener::bind(("::1", 0))?.local_addr()?;
    let slow = |workers| {
        let other = other.to_string();
        dope_test::Server::new(&["--other", &other, "--workers", workers])
    };
    paced(&slow("1")?, other)?;
    apart(&slow("2")?)?;
    println!("around ok");
    Ok(())
}
