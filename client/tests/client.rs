mod common;

use common::signed;
use dope::native;
use dope_fiber::resource;
use dope_manifold::log;
use fiber::run;
use sark::press;
use std::{io, net, num, path};

#[derive(clap::Parser)]
struct Args {
    #[arg(long)]
    door: Option<net::SocketAddr>,
    #[arg(long)]
    role: Option<Role>,
    #[arg(long)]
    listen: Vec<sark::Listener>,
    #[command(flatten)]
    pair: Pair,
    #[command(flatten)]
    ways: Ways,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Role {
    Sign,
    Idle,
    Site,
    /// the same over TLS, for both versions of HTTP
    Twin,
    /// and for the third
    Near,
    Gate,
}

#[derive(clap::Args)]
struct Pair {
    #[arg(long, default_value = "none")]
    cert: path::PathBuf,
    #[arg(long, default_value = "none")]
    key: path::PathBuf,
}

#[derive(clap::Args)]
struct Ways {
    #[arg(long, default_value = "http://localhost")]
    left: client::Config,
    #[arg(long, default_value = "http://localhost")]
    right: client::Config,
}

#[derive(sark::Server)]
#[server(inputs = Args, listen = inputs.listen, workers = 1, peers = 8,
         tls = dope_tls::Rustls, cert = inputs.pair.cert, key = inputs.pair.key)]
struct Site;

#[sark::routes]
impl Site {
    #[get("/first/item")]
    const FIRST: &str = "order";

    #[get("/second/item")]
    fn second() -> String {
        "paid".repeat(2048)
    }

    #[get("/first/large")]
    fn large() -> String {
        "\0".repeat((16 << 20) + 1)
    }

    #[post("/first/echo", limit = 4 << 20)]
    fn echo(#[body] body: String) -> String {
        body
    }
}

/// asks over HTTP/2, so many at once on one connection
struct Many;

#[dope_fiber::fiber]
async fn echo(client: client::Client<client::H2>, size: usize) {
    let body: String = (0..size)
        .map(|at| char::from(b'a' + (at % 23) as u8))
        .collect();
    let answer = client.post("/echo").body(body.as_bytes()).await;
    let answer = answer.expect("an echo");
    assert_eq!(answer.attempts, 1);
    assert!(answer.body == body.as_bytes(), "{size} bytes");
}

#[dope_fiber::service]
impl Many {
    async fn serve(
        &mut self,
        client: resource::Over<client::Client<client::H2>, dope_tls::Rustls>,
    ) {
        for _ in 0..3 {
            use dope_fiber::several::Group;
            use std::pin::pin;
            let mut group = pin!(Group::<_, 16>::default());
            for at in 0..16 {
                let place = group.as_mut().vacant().expect("sixteen at once");
                place.insert(echo(*client, [1, 100, 5_000, 100_000, 1 << 20][at % 5]));
            }
            while let Some(()) = group.as_mut().next().await {}
        }
        let item = client.get("/item").await.expect("item");
        assert_eq!(
            (item.status, item.body),
            (sark::Status::OK, b"order".as_slice())
        );
        let head = client.head("/item").await.expect("head");
        assert_eq!((head.status, head.body), (sark::Status::OK, b"".as_slice()));
        assert_eq!(head.header("content-length"), Some("5"));
        let none = client.get("/none").await.expect("an answer");
        assert!(none.error_for_status().is_err());
        let bomb = client.get("/large").await.err().expect("bomb");
        assert_eq!(
            bomb.miss,
            client::Miss::Open(client::Fault::Gzip(press::Fault::Long))
        );
    }
}

/// asks where nobody speaks HTTP/2
struct Alien;

#[dope_fiber::service]
impl Alien {
    async fn serve(
        &mut self,
        client: resource::Over<client::Client<client::H2>, dope_tls::Rustls>,
    ) -> String {
        let error = client.get("/item").await.err();
        error.expect("no HTTP/2").to_string()
    }
}

#[derive(sark::Server)]
#[server(inputs = Args, policy = run::Public, h1 = inputs.door.expect("door"), workers = 1, peers = 8)]
struct Gate {
    #[resource(from = inputs.ways.left, join = 2)]
    left: client::Client,
    #[resource(from = inputs.ways.right)]
    right: resource::Over<client::Client, dope_tls::Rustls>,
}

#[sark::routes]
impl Gate {
    #[get("/")]
    async fn fetch(&self) -> sark::Result<String> {
        let mut text = self.left.get("/item").await?.text()?.to_owned();
        let right = self.right.get("/item").await?;
        assert_eq!(right.header("content-encoding"), None);
        assert_eq!(right.body.len(), 8192);
        text.push_str(&right.text()?[..4]);
        let error = self.left.get("/large").await.err().expect("bomb");
        assert_eq!(
            error.miss,
            client::Miss::Open(client::Fault::Gzip(press::Fault::Long))
        );
        Ok(text)
    }
}

fn servers() -> io::Result<()> {
    use dope_test::{Cert, Dir, http::Answer};
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "client");
    let Cert { cert, key } = Cert::new(&dir)?;
    let [cert, key] = [&cert.display().to_string(), &key.display().to_string()];
    let left = dope_test::Server::new(&["--role", "site"])?;
    let right = dope_test::Server::new(&["--role", "site", "--cert", cert, "--key", key])?;
    let first = format!("http://{}/first", left.addr);
    let second = format!("https://{}/second/", right.addr);
    let gate = [
        "--role", "gate", "--cert", cert, "--left", &first, "--right", &second,
    ];
    let gate = dope_test::Server::new(&gate)?;
    Answer::ask(&mut gate.dial()?, "GET /", "")?.check(200, b"orderpaid");
    two(&dir, (left.addr, right.addr))
}

/// the same pages over HTTP/2, in the clear and over TLS
fn two(dir: &path::Path, (plain, old): (net::SocketAddr, net::SocketAddr)) -> io::Result<()> {
    use dope_fiber::Service as _;
    let [cert, key] = ["cert", "key"].map(|name| dir.join(name).display().to_string());
    let twin = dope_test::Server::new(&["--role", "twin", "--cert", &cert, "--key", &key])?;
    let config = |origin: String| -> client::Config {
        let mut config: client::Config = origin.parse().expect("origin");
        config.ca = Some(cert.clone().into());
        config
    };
    for origin in [
        format!("http://{plain}/first"),
        format!("https://{}/first", twin.addr),
    ] {
        Many.run::<native::Engine, log::Stderr, 16>(&config(origin))
            .expect("over HTTP/2");
    }
    near(dir)?;
    let old = config(format!("https://{old}/first"));
    let why = Alien
        .run::<native::Engine, log::Stderr, 1>(&old)
        .expect("refused");
    assert!(why.contains("no application protocol in common"), "{why}");
    Ok(())
}

type Heard = Vec<Option<String>>;

const SECOND: std::time::Duration = std::time::Duration::from_millis(1_100);
/// five in a row, and one when a second is new
const ASKS: [&str; 7] = ["/none", "/item", "/item", "/item", "/item", "", "/item"];

/// a connection of HTTP/1.1 has one name: it hears of HTTP/3 once
struct Near;

#[dope_fiber::service]
impl Near {
    async fn serve(&mut self, client: resource::Over<client::Client, dope_tls::Rustls>) -> Heard {
        let mut heard = Vec::new();
        for path in ASKS {
            if path.is_empty() {
                dope_fiber::time::sleep(SECOND).await;
                continue;
            }
            let answer = client.get(path).await.expect("an answer");
            heard.push(answer.header("alt-svc").map(str::to_owned));
        }
        heard
    }
}

/// one of HTTP/2 may have several: it hears it beside the date
struct Nears;

#[dope_fiber::service]
impl Nears {
    async fn serve(
        &mut self,
        client: resource::Over<client::Client<client::H2>, dope_tls::Rustls>,
    ) -> Heard {
        let mut heard = Vec::new();
        for path in ASKS {
            if path.is_empty() {
                dope_fiber::time::sleep(SECOND).await;
                continue;
            }
            let answer = client.get(path).await.expect("an answer");
            heard.push(answer.header("alt-svc").map(str::to_owned));
        }
        heard
    }
}

/// every name hears where HTTP/3 is, if there is a door for it, and nobody twice without need
fn near(dir: &path::Path) -> io::Result<()> {
    use dope_fiber::Service as _;
    let [cert, key] = ["cert", "key"].map(|name| dir.join(name).display().to_string());
    for role in ["near", "twin"] {
        let server = dope_test::Server::new(&["--role", role, "--cert", &cert, "--key", &key])?;
        let origin = format!("https://{}/first", server.addr);
        let mut config: client::Config = origin.parse().expect("origin");
        config.ca = Some(cert.clone().into());
        config.max_connections = num::NonZeroU32::new(1);
        let one = Near.run::<native::Engine, log::Stderr, 1>(&config);
        let two = Nears.run::<native::Engine, log::Stderr, 1>(&config);
        let [one, two] = [one, two].map(|heard| heard.expect("answers"));
        let line = (role == "near").then(|| format!("h3=\":{}\"", server.addr.port()));
        let mut want = vec![None; 6];
        want[0].clone_from(&line);
        assert_eq!(one, want, "{role} over HTTP/1.1");
        assert_eq!([&two[0], &two[5]], [&line; 2], "{role} over HTTP/2");
        // a second may end among five in a row
        let more = two[1..5].iter().flatten().count();
        assert!(more <= 1, "{role}: {two:?}");
    }
    Ok(())
}

struct Once;

#[dope_fiber::service]
impl Once {
    async fn serve(&mut self, api: signed::Signed) {
        use client::{Head, Wrong};
        use sark::Verb;
        use std::rc::Rc;
        let mut head = Head::new(Verb::Post, "/buy").expect("path");
        head.header("id", 7).expect("id");
        let head = Rc::new(head);
        let order = |text| {
            use client::Act;
            use common::signed::Order;
            let head = head.clone();
            api.0.ask(Order { head, text }, Act::from(Verb::Post))
        };
        let error = order(&[b' '; 64 << 10]).await.err().expect("no room");
        let full = client::Fault::Ask(Wrong::Space);
        assert_eq!(error.miss, client::Miss::Unsent(full));
        let reply = order(b"buy").await.expect("buy");
        assert_eq!(reply.body, b"ok");
        let lost = order(b"").await.err().expect("lost");
        assert!(matches!(
            lost.miss,
            client::Miss::Open(client::Fault::Link(_))
        ));
    }
}

fn status(error: client::Error) -> u16 {
    sark::Error::from(error).parts().0.code().get()
}

fn sign(door: net::SocketAddr) -> io::Result<()> {
    use std::io::{Read, Write};
    let listener = net::TcpListener::bind(door)?;
    drop(listener.accept()?);
    let mut peer = listener.accept()?.0;
    let head = request(&mut peer, "POST /v1/buy");
    assert_eq!(
        head,
        format!(
            "POST /v1/buy HTTP/1.1\r\nHost: {door}\r\nid: 7\r\nkey: a b\r\nContent-Length: 3\r\n\r\n"
        )
    );
    let mut data = [0; 3];
    peer.read_exact(&mut data)?;
    assert_eq!(&data, b"buy");
    peer.write_all(OK)?;
    request(&mut peer, "GET /v1/time");
    Ok(())
}

struct Cases;

#[dope_fiber::service]
impl Cases {
    async fn serve(&mut self, client: client::Client) {
        use dope_fiber::{
            Op,
            ask::Asked,
            several::{Either, TryJoin},
        };
        let answer = client
            .post("/pay")
            .header("token", "ab\r\ncd")
            .json(&42)
            .limit(3)
            .timeout(std::time::Duration::from_secs(2))
            .await
            .expect("pay");
        assert_eq!(answer.status, sark::Status::CREATED);
        assert_eq!(answer.header("retry-after"), Some("2"));
        let receipt: u32 = answer.json().expect("receipt");
        assert_eq!(receipt, 123);
        for cut in 0..=OK.len() {
            let reply = client.get("/cut").await.expect("cut");
            assert_eq!(reply.body, b"ok", "{cut}");
        }
        for (query, code) in [
            (client.head("/head"), 200),
            (client.delete("/delete"), 204),
            (client.get("/cache"), 304),
            (client.get("/redirect"), 302),
        ] {
            let answer = query.limit(0).await.expect("empty");
            assert_eq!(answer.status.code().get(), code);
            assert!(answer.body.is_empty());
        }
        let (one, two) = (client.get("/a"), client.get("/b"))
            .try_join()
            .await
            .expect("join");
        assert_eq!(one.text().expect("a"), "a");
        assert_eq!(two.body, b"b");
        let big = client
            .put("/big")
            .body(vec![1; 1 << 20])
            .await
            .expect("big");
        assert_eq!(big.body.len(), 1 << 20);
        assert!(big.body.iter().all(|&byte| byte == 2));
        let close = client
            .get("/close")
            .header("Accept-Encoding", "identity")
            .await
            .expect("close");
        assert_eq!(close.body, b"done");
        let end = client.get("/end").await.expect("eof");
        assert_eq!(end.body, b"tail");
        for (bad, why) in BAD {
            let error = client.get("/bad").limit(5).await.err().expect(bad);
            assert_eq!(error.miss, client::Miss::Open(*why), "{bad}");
            assert_eq!(error.attempts, 1);
        }
        let loss = client.get("/first").await.err().expect("lost");
        assert!(
            matches!(loss.miss, client::Miss::Open(client::Fault::Link(_))),
            "{loss}"
        );
        assert_eq!(loss.attempts, 1);
        for (call, verb) in [
            (client.post("/once"), "POST"),
            (client.patch("/once"), "PATCH"),
            (client.get("/once").once(), "GET"),
        ] {
            client.get("/warm").await.expect("warm");
            let err = call.await.err().expect("open");
            assert!(
                matches!(err.miss, client::Miss::Open(client::Fault::Link(_))),
                "{err}"
            );
            assert_eq!(err.attempts, 1);
            assert!(err.to_string().starts_with(&format!("HTTP {verb} to")));
            assert_eq!(status(err), 502);
        }
        client.get("/warm").await.expect("warm");
        let again = client.get("/again").await.expect("again");
        assert_eq!((again.attempts, again.body), (2, b"ok".as_slice()));
        let twice = client
            .put("/twice")
            .body(b"put")
            .await
            .err()
            .expect("twice");
        assert_eq!(twice.attempts, 2);
        assert!(
            matches!(twice.miss, client::Miss::Open(client::Fault::Link(_))),
            "{twice}"
        );
        assert_eq!(status(twice), 503);
        client.get("/rest").await.expect("rest");
        dope_fiber::time::sleep(std::time::Duration::from_millis(60)).await;
        let fresh = client.post("/fresh").await.expect("fresh");
        assert_eq!(fresh.attempts, 1);
        let pause = std::time::Duration::from_millis(120);
        let late = client
            .post("/late")
            .timeout(pause)
            .await
            .err()
            .expect("late");
        assert_eq!(
            (late.attempts, late.miss),
            (1, client::Miss::Open(client::Fault::Late))
        );
        assert_eq!(status(late), 502);
        client.get("/warm").await.expect("warm");
        let asking = Asked::from(client.get("/drop")).into_owned();
        assert!(matches!(
            dope_fiber::time::sleep(pause).select(asking).await,
            Either::Left(())
        ));
        let early = client
            .post("/early")
            .body(vec![0; 8 << 20])
            .await
            .expect("early");
        let status = early.status;
        assert_eq!(status.code().get(), 413);
        let Err(error) = early.error_for_status() else {
            panic!("413 is no error");
        };
        assert_eq!(
            error.miss,
            client::Miss::Open(client::Fault::Status(status))
        );
        let text = error.to_string();
        let end = " failed, the answer was 413 Content Too Large";
        assert!(
            text.starts_with("HTTP request to http://127.0.0.1:") && text.ends_with(end),
            "{text}"
        );
        assert!(std::error::Error::source(&error).is_none());
        let last = client
            .get("/last")
            .timeout(std::time::Duration::from_secs(2))
            .await
            .expect("last");
        assert_eq!(last.body, b"ok");
    }
}

struct Down;

#[dope_fiber::service]
impl Down {
    async fn serve(&mut self, client: client::Client) {
        use std::error::Error as _;
        let error = client
            .post("/secret")
            .header("secret", "hidden")
            .await
            .err()
            .expect("down");
        let text = error.to_string();
        assert!(text.contains("http://127.0.0.1:"), "{text}");
        assert!(!text.contains("secret") && !text.contains("hidden"));
        assert!(
            matches!(error.miss, client::Miss::Unsent(client::Fault::Link(_))),
            "{text}"
        );
        assert_eq!(error.attempts, 2);
        assert!(error.source().is_some_and(|why| {
            use dope::Away;
            why.is::<Away>()
        }));
        assert_eq!(sark::Error::from(error).parts().0.code().get(), 503);
    }
}

struct Quiet;

#[dope_fiber::service]
impl Quiet {
    async fn serve(&mut self, _client: client::Client) {
        dope_fiber::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

struct Idle;

#[dope_fiber::service]
impl Idle {
    async fn serve(&mut self, client: client::Client) {
        use dope_fiber::several::TryJoin;
        for path in ["/idle", "/ready"] {
            let wait = std::time::Duration::from_secs(2);
            let (one, two) = (
                client.get(path).timeout(wait),
                client.get(path).timeout(wait),
            )
                .try_join()
                .await
                .expect("both lanes");
            assert_eq!((one.attempts, two.attempts), (1, 1));
            dope_fiber::time::sleep(std::time::Duration::from_millis(60)).await;
        }
    }
}

fn idle(door: net::SocketAddr) -> io::Result<()> {
    use std::io::{Read, Write};
    let listener = net::TcpListener::bind(door)?;
    drop(listener.accept()?);
    let mut short = listener.accept()?.0;
    let mut long = listener.accept()?.0;
    request(&mut short, "GET /idle");
    request(&mut long, "GET /idle");
    short.write_all(
        b"HTTP/1.1 200 OK\r\nKeep-Alive: max=3, Timeout=1\r\nContent-Length: 2\r\n\r\nok",
    )?;
    long.write_all(OK)?;
    assert_eq!(short.read(&mut [0])?, 0);
    let mut fresh = listener.accept()?.0;
    request(&mut long, "GET /ready");
    request(&mut fresh, "GET /ready");
    long.write_all(OK)?;
    fresh.write_all(OK)
}

const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n";
const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
const BAD: &[(&str, client::Fault)] = &[
    ("101 Switch\r\n\r\n", client::Fault::Switch),
    (
        "200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
        client::Fault::Wire(sark::Refusal::Bad),
    ),
    (
        "200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n",
        client::Fault::Wire(sark::Refusal::Bad),
    ),
    (
        "200 OK\r\nTransfer-Encoding: chunked\r\n\r\nz\r\n",
        client::Fault::Wire(sark::Refusal::Bad),
    ),
    (
        "200 OK\r\nContent-Length: 100000000\r\n\r\n",
        client::Fault::Limit(5),
    ),
    (
        "200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n",
        client::Fault::Limit(5),
    ),
    (
        "200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\n\r\nxx",
        client::Fault::Gzip(press::Fault::Broken),
    ),
];

fn request(peer: &mut net::TcpStream, line: &str) -> String {
    use dope_test::http::Head;
    let Head(head) = Head::read(peer).expect(line);
    assert!(
        head.starts_with(&format!("{line} HTTP/1.1\r\n")),
        "{line} {head}"
    );
    head
}

fn serve(door: net::SocketAddr) -> io::Result<()> {
    use std::io::{Read, Write};
    let listener = net::TcpListener::bind(door)?;
    drop(listener.accept()?);
    let mut peer = listener.accept()?.0;
    peer.set_nodelay(true)?;
    let head = request(&mut peer, "POST /v1/pay");
    let lower = head.to_ascii_lowercase();
    for field in [
        "token: ab  cd",
        "accept-encoding: gzip",
        "content-type: application/json",
        "content-length: 2",
        &format!("host: {door}"),
    ] {
        assert!(lower.lines().any(|line| line == field), "{head}");
    }
    let mut data = [0; 2];
    peer.read_exact(&mut data)?;
    assert_eq!(&data, b"42");
    peer.write_all(b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 201 Created\r\nRetry-After: 2\r\nTransfer-Encoding: chunked\r\n\r\n2;x=\"a\"\r\n12\r\n1\r\n3\r\n0\r\nX-End: 1\r\n\r\n")?;
    for cut in 0..=OK.len() {
        use std::thread::sleep;
        request(&mut peer, "GET /v1/cut");
        peer.write_all(&OK[..cut])?;
        sleep(std::time::Duration::from_millis(1));
        peer.write_all(&OK[cut..])?;
    }
    for (line, head) in [
        ("HEAD /v1/head", "200 OK\r\nContent-Length: 123"),
        ("DELETE /v1/delete", "204 No Content"),
        ("GET /v1/cache", "304 Not Modified\r\nContent-Length: 123"),
        (
            "GET /v1/redirect",
            "302 Found\r\nLocation: /else\r\nContent-Length: 0",
        ),
        ("GET /v1/a", "200 OK\r\nContent-Length: 1\r\n\r\na"),
        ("GET /v1/b", "200 OK\r\nContent-Length: 1\r\n\r\nb"),
    ] {
        request(&mut peer, line);
        write!(peer, "HTTP/1.1 {head}")?;
        if !head.contains("\r\n\r\n") {
            peer.write_all(b"\r\n\r\n")?;
        }
    }
    let head = request(&mut peer, "PUT /v1/big");
    assert!(head.contains("Content-Length: 1048576\r\n"));
    let mut body = vec![0; 1 << 20];
    peer.read_exact(&mut body)?;
    assert!(body.iter().all(|&byte| byte == 1));
    body.fill(2);
    peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\n\r\n")?;
    peer.write_all(&body)?;
    let head = request(&mut peer, "GET /v1/close");
    assert!(head.contains("Accept-Encoding: identity\r\n"));
    assert_eq!(
        head.to_ascii_lowercase()
            .matches("accept-encoding:")
            .count(),
        1
    );
    peer.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\ndone")?;
    assert_eq!(peer.read(&mut data)?, 0);
    peer = listener.accept()?.0;
    request(&mut peer, "GET /v1/end");
    peer.write_all(b"HTTP/1.1 200 OK\r\n\r\ntail")?;
    drop(peer);
    for (bad, _) in BAD {
        let mut peer = listener.accept()?.0;
        request(&mut peer, "GET /v1/bad");
        write!(peer, "HTTP/1.1 {bad}")?;
    }
    request(&mut listener.accept()?.0, "GET /v1/first");
    for line in [
        "POST /v1/once",
        "PATCH /v1/once",
        "GET /v1/once",
        "GET /v1/again",
    ] {
        let mut peer = listener.accept()?.0;
        request(&mut peer, "GET /v1/warm");
        peer.write_all(OK)?;
        request(&mut peer, line);
        if line == "GET /v1/again" {
            peer.write_all(HEAD)?;
            peer.write_all(b"o")?;
        }
    }
    for retry in [false, true] {
        let mut peer = listener.accept()?.0;
        if !retry {
            request(&mut peer, "GET /v1/again");
            peer.write_all(OK)?;
        }
        request(&mut peer, "PUT /v1/twice");
        let mut put = [0; 3];
        peer.read_exact(&mut put)?;
        assert_eq!(&put, b"put");
    }
    let mut peer = listener.accept()?.0;
    request(&mut peer, "GET /v1/rest");
    peer.write_all(OK)?;
    drop(peer);
    for (good, slow) in [
        ("POST /v1/fresh", "POST /v1/late"),
        ("GET /v1/warm", "GET /v1/drop"),
    ] {
        let mut peer = listener.accept()?.0;
        request(&mut peer, good);
        peer.write_all(OK)?;
        request(&mut peer, slow);
        assert_eq!(peer.read(&mut data)?, 0);
    }
    let mut peer = listener.accept()?.0;
    request(&mut peer, "POST /v1/early");
    peer.write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 0\r\n\r\n")?;
    let mut last = listener.accept()?.0;
    request(&mut last, "GET /v1/last");
    last.write_all(OK)
}

fn calls() -> io::Result<()> {
    use dope_fiber::Service as _;
    let bank = dope_test::Server::new(&["--role", "sign"])?;
    let origin = format!("http://{}/v1", bank.addr).parse().expect("bank");
    Once.run::<native::Engine, log::Stderr, 1>(&origin)
        .expect("signed");
    let config = |addr: net::SocketAddr, path: &str| -> client::Config {
        format!("http://{addr}{path}").parse().expect("origin")
    };
    let peer = dope_test::Server::new(&[])?;
    let mut one = config(peer.addr, "/v1");
    one.max_connections = Some(num::NonZeroU32::MIN);
    Cases
        .run::<native::Engine, log::Stderr, 2>(&one)
        .expect("client");
    let lanes = dope_test::Server::new(&["--role", "idle"])?;
    let mut two = config(lanes.addr, "");
    two.max_connections = num::NonZeroU32::new(2);
    Idle.run::<native::Engine, log::Stderr, 2>(&two)
        .expect("idle");
    let door = net::TcpListener::bind(("127.0.0.1", 0))?;
    door.set_nonblocking(true)?;
    let quiet = config(door.local_addr()?, "");
    Quiet
        .run::<native::Engine, log::Stderr, 2>(&quiet)
        .expect("quiet");
    assert!(door.accept().is_err(), "a connection that nobody asked for");
    let [nobody] = dope_test::Server::free()?;
    let down = config(nobody, "");
    Down.run::<native::Engine, log::Stderr, 2>(&down)
        .expect("down");
    Ok(())
}

fn main() {
    let mut args: Args = clap::Parser::parse();
    if let Some(door) = args.door {
        match args.role {
            Some(Role::Site) => {
                args.listen.push(if args.pair.cert.exists() {
                    sark::Listener::H1(door)
                } else {
                    sark::Listener::Http(door)
                });
                Site::run(args).expect("site");
            }
            Some(Role::Twin) => {
                args.listen.push(sark::Listener::Https(door));
                Site::run(args).expect("twin");
            }
            Some(Role::Near) => {
                args.listen
                    .extend([sark::Listener::Https(door), sark::Listener::H3(door)]);
                Site::run(args).expect("near");
            }
            Some(Role::Sign) => sign(door).expect("sign"),
            Some(Role::Idle) => idle(door).expect("idle"),
            Some(Role::Gate) => {
                args.ways.right.ca = Some(args.pair.cert.clone());
                Gate::run(args).expect("gate");
            }
            None => serve(door).expect("peer"),
        }
    } else {
        calls().expect("calls");
        servers().expect("servers");
        println!("client ok");
    }
}
