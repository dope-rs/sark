use dope_test::http2;
use fiber::run;
use sark::request;
use std::{borrow, cell, io, net, time};

const SUM: grpc::Method<u32, u32> = grpc::Method::new("/test.Math/Sum");
const MARK: grpc::Method<u32, u32> = grpc::Method::new("/test.Math/Mark");
const KEPT: grpc::Method<u32, u32> = grpc::Method::new("/test.Math/Kept");
const WAIT: grpc::Method<u32, u32> = grpc::Method::new("/test.Math/Wait");
const FIND: grpc::Method<u32, u32> = grpc::Method::new("/test.Math/Find");
const COUNT: grpc::Method<grpc::Streaming<u32>, u32> = grpc::Method::new("/test.Math/Count");
const MANY: grpc::Method<u32, grpc::Streaming<u32>> = grpc::Method::new("/test.Math/Many");
const BOTH: grpc::Method<grpc::Streaming<u32>, grpc::Streaming<u32>> =
    grpc::Method::new("/test.Math/Both");
const WIDE: grpc::Method<u32, String> = grpc::Method::new("/test.Math/Wide");
const ROWS: grpc::Method<u32, grpc::Streaming<String>> = grpc::Method::new("/test.Math/Rows");
const ONE: &[u8] = b"\0\0\0\0\x02\x08\x01";
const TWO: &[u8] = b"\0\0\0\0\x02\x08\x02";
const MEDIA: &str = "application/grpc";

#[derive(clap::Parser)]
struct Inputs {
    #[arg(long)]
    door: Option<net::SocketAddr>,
    #[arg(long)]
    layered: bool,
}

#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.door.expect("door"),
    workers = 1, peers = 128)]
struct Site {
    #[state(value = cell::Cell::new(0))]
    live: cell::Cell<u32>,
}

/// a server with every layer that stands around a page
#[derive(sark::Server)]
#[server(inputs = Inputs, policy = run::Public, h1 = inputs.door.expect("door"),
    workers = 1, peers = 128)]
#[http(
    access = true,
    worker_rate = run::Rate::new(1000, time::Duration::from_mins(1)),
    cors = "http://localhost:8081",
    uncached = true,
)]
struct Layered;

#[sark::routes]
impl Layered {
    /// has all of a message, as it came
    #[sark::layer]
    fn weigh(body: request::Body<'_>) -> sark::Result<usize> {
        Ok(body.len())
    }

    #[rpc(SUM)]
    fn sum(value: u32) -> u32 {
        value
    }

    #[rpc(MANY)]
    #[layer(Self::weigh)]
    async fn many(size: usize, value: u32, mut out: grpc::Sender<u32>) -> Result<(), grpc::Status> {
        out.send(size as u32).await?;
        out.send(value).await
    }

    /// what begins as a call does and is none
    #[post("/test.Math/*_")]
    fn rest() -> &'static str {
        "rest"
    }
}

#[derive(sark::Headers)]
struct Meta {
    x_id: String,
}

#[sark::routes]
impl Site {
    #[rpc(SUM, limit = 24)]
    fn sum(&self, value: u32) -> u32 {
        value.wrapping_add(self.live.get())
    }

    #[rpc(MARK)]
    async fn mark(
        #[header("x-id")] id: borrow::Cow<'_, str>,
        value: u32,
    ) -> Result<(Meta, u32), grpc::Status> {
        use sark::Status;
        match value {
            1 => Ok((
                Meta {
                    x_id: id.into_owned(),
                },
                value,
            )),
            2 => Err(grpc::Status::not_found("%\né").details(vec![255, 0])),
            _ => Err(Status::FORBIDDEN.cause("secret").into()),
        }
    }

    #[rpc(KEPT)]
    fn kept(#[header("x-api-key")] _key: sark::http::Ticket, value: u32) -> u32 {
        value
    }

    #[rpc(FIND)]
    async fn find(value: u32) -> sark::Result<Option<(Meta, u32)>> {
        let x_id = "id42".into();
        Ok((value == 1).then_some((Meta { x_id }, value)))
    }

    #[rpc(WAIT)]
    async fn wait(&self, value: u32) -> u32 {
        use dope::timer::Span;
        use dope_test::Live;
        use fiber::time::sleep;
        let _live = Live::new(&self.live);
        sleep(Span::NEVER).await;
        value
    }

    #[rpc(COUNT)]
    async fn count(mut input: grpc::Streaming<u32>) -> Result<u32, grpc::Status> {
        let mut total = 0u32;
        while let Some(n) = input.message().await? {
            total = total.wrapping_add(n);
        }
        Ok(total)
    }

    #[rpc(MANY, limit = 24)]
    async fn many(n: u32, mut out: grpc::Sender<u32>) -> Result<(), grpc::Status> {
        for i in 0..n {
            out.send(i).await?;
        }
        if n > 1 {
            return Err(grpc::Status::aborted("stopped"));
        }
        Ok(())
    }

    #[rpc(WIDE)]
    fn wide(size: u32) -> String {
        "x".repeat(size as usize)
    }

    #[rpc(ROWS)]
    async fn rows(size: u32, mut out: grpc::Sender<String>) -> Result<(), grpc::Status> {
        for _ in 0..3 {
            out.send("x".repeat(size as usize)).await?;
        }
        Ok(())
    }

    #[rpc(BOTH, limit = 2)]
    async fn both(
        mut input: grpc::Streaming<u32>,
        mut out: grpc::Sender<u32>,
    ) -> Result<(), grpc::Status> {
        while let Some(value) = input.message().await? {
            out.send(value).await?;
        }
        Ok(())
    }
}

/// one call on a connection of its own
struct Call(http2::Peer);

impl Call {
    /// `verb` by its row in the static table: 2 GET, 3 POST
    fn open(
        server: &dope_test::Server,
        verb: u8,
        path: &str,
        fields: &[(&str, &str)],
    ) -> io::Result<Self> {
        use std::io::Write as _;
        let mut peer = http2::Peer::open(server.dial()?)?;
        let fields = fields.iter();
        let fields = fields.flat_map(|(name, value)| http2::Peer::field(name, value));
        let head = http2::Peer::head(1, verb, path, &fields.collect::<Vec<_>>(), false);
        peer.0.write_all(&head)?;
        Ok(Self(peer))
    }

    fn new(server: &dope_test::Server, path: &str, more: &[(&str, &str)]) -> io::Result<Self> {
        let usual = [("te", "trailers"), ("content-type", MEDIA)];
        Self::open(server, 3, path, &[&usual, more].concat())
    }

    fn data(&mut self, bytes: &[u8], is_last: bool) -> io::Result<()> {
        self.0.send(0, u8::from(is_last), 1, bytes)
    }

    fn read(&mut self) -> io::Result<http2::Frame> {
        loop {
            let frame = self.0.read()?;
            if frame.kind != 8 {
                return Ok(frame);
            }
        }
    }

    fn body(&mut self) -> io::Result<Vec<u8>> {
        self.0.send(4, 0, 0, b"\0\x04\x7f\xff\xff\xff")?;
        self.0.send(8, 0, 0, b"\x7f\0\0\0")?;
        self.0.take(4, 1, 0)?;
        self.data(b"", true)?;
        self.head()?;
        let mut body = Vec::new();
        loop {
            let frame = self.read()?;
            match (frame.kind, frame.bits) {
                (0, 0) => body.extend(frame.body),
                end => {
                    assert_eq!(end, (1, 5), "{frame:?}");
                    return Ok(body);
                }
            }
        }
    }

    fn take(&mut self, kind: u8, bits: u8) -> io::Result<Vec<u8>> {
        let frame = self.read()?;
        assert_eq!((frame.kind, frame.bits), (kind, bits), "{frame:?}");
        Ok(frame.body)
    }

    fn head(&mut self) -> io::Result<Vec<u8>> {
        let fields = self.take(1, 4)?;
        check(&fields, b"\x88");
        check(&fields, MEDIA.as_bytes());
        assert!(!fields.windows(11).any(|part| part == b"grpc-status"));
        Ok(fields)
    }

    fn end(&mut self, code: u8) -> io::Result<Vec<u8>> {
        let fields = self.take(1, 5)?;
        check(
            &fields,
            &http2::Peer::field("grpc-status", &code.to_string())[2..],
        );
        Ok(fields)
    }

    /// this message, and nothing went wrong
    fn says(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.head()?;
        assert_eq!(self.take(0, 0)?, bytes);
        self.end(0)?;
        Ok(())
    }
}

#[track_caller]
fn check(bytes: &[u8], text: &[u8]) {
    let is_there = bytes.windows(text.len()).any(|part| part == text);
    assert!(is_there, "{text:?} absent in {bytes:?}");
}

fn unary(server: &dope_test::Server) -> io::Result<()> {
    let media = [("content-type", "application/grpc+proto")];
    let mut call = Call::open(server, 3, SUM.path, &media)?;
    for byte in ONE.chunks(1) {
        call.data(byte, false)?;
    }
    call.data(b"", true)?;
    call.says(ONE)?;
    for media in ["application/grpc-web", "application/json"] {
        let mut call = Call::open(server, 3, SUM.path, &[("content-type", media)])?;
        call.data(ONE, true)?;
        check(&call.take(1, 5)?, b"415");
    }
    // one message is one message, however many are the answer
    for path in [SUM.path, MANY.path] {
        Call::new(server, path, &[("content-length", "30")])?.end(8)?;
        for (bytes, code) in [(&b""[..], 13), (&[0, 0, 0, 0, 3, 8], 13), (&[0; 10], 12)] {
            let mut call = Call::new(server, path, &[])?;
            call.data(bytes, true)?;
            call.end(code)?;
        }
    }
    let mut call = Call::new(server, SUM.path, &[("grpc-encoding", "gzip")])?;
    call.data(
        b"\x01\0\0\0\x16\x1f\x8b\x08\0\0\0\0\0\x02\xff\xe30\x07\0\xf8=\xbd1\x02\0\0\0",
        true,
    )?;
    call.says(b"\0\0\0\0\x02\x08\x37")
}

fn metadata(server: &dope_test::Server) -> io::Result<()> {
    let marked = || Call::new(server, MARK.path, &[("x-id", "id42")]);
    let mut call = marked()?;
    call.data(ONE, true)?;
    check(&call.head()?, b"x-id\x04id42");
    assert_eq!(call.take(0, 0)?, ONE);
    call.end(0)?;
    let mut call = marked()?;
    call.data(TWO, true)?;
    let end = call.end(5)?;
    check(&end, b"\x88");
    check(&end, MEDIA.as_bytes());
    check(&end, b"%25%0A%C3%A9");
    check(&end, b"grpc-status-details-bin\x03/wA");
    let mut call = marked()?;
    call.data(&[0; 5], true)?;
    assert!(!call.end(7)?.windows(6).any(|part| part == b"secret"));
    let mut call = Call::new(server, FIND.path, &[])?;
    call.data(ONE, true)?;
    check(&call.head()?, b"x-id\x04id42");
    assert_eq!(call.take(0, 0)?, ONE);
    call.end(0)?;
    let mut call = Call::new(server, FIND.path, &[])?;
    call.data(TWO, true)?;
    call.end(5)?;
    for (key, code) in [(None, 16), (Some("short"), 3)] {
        let key = key.map(|key| ("x-api-key", key));
        let mut call = Call::new(server, KEPT.path, key.as_slice())?;
        call.data(ONE, true)?;
        call.end(code)?;
    }
    Ok(())
}

fn streams(server: &dope_test::Server) -> io::Result<()> {
    let mut call = Call::new(server, COUNT.path, &[])?;
    call.data(&[ONE, ONE].concat(), true)?;
    call.says(TWO)?;
    let mut call = Call::new(server, BOTH.path, &[])?;
    call.data(&[0, 0, 0, 0, 3], false)?;
    call.end(8)?;
    let mut call = Call::new(server, BOTH.path, &[])?;
    for bytes in [ONE, TWO] {
        for byte in bytes.chunks(1) {
            call.data(byte, false)?;
        }
        if bytes == ONE {
            call.head()?;
        }
        assert_eq!(call.take(0, 0)?, bytes);
    }
    call.data(b"", true)?;
    call.end(0)?;
    let mut call = Call::new(server, MANY.path, &[])?;
    call.data(&[0; 5], true)?;
    check(&call.end(0)?, MEDIA.as_bytes());
    let mut call = Call::new(server, MANY.path, &[])?;
    call.data(TWO, true)?;
    call.head()?;
    let mut bytes = Vec::new();
    while bytes.len() < 5 + ONE.len() {
        bytes.extend(call.take(0, 0)?);
    }
    assert_eq!(bytes, [&[0; 5][..], ONE].concat());
    check(&call.end(10)?, b"stopped");
    Ok(())
}

fn sizes(server: &dope_test::Server) -> io::Result<()> {
    for size in [0, 1, 4096, 65_270, 65_535, 65_536, 1_000_000] {
        use prost::Message as _;
        let text = "x".repeat(size as usize);
        let mut one = vec![0; 5];
        text.encode(&mut one).expect("room");
        let count = one.len() as u32 - 5;
        one[1..5].copy_from_slice(&count.to_be_bytes());
        let ask = size.encode_to_vec();
        let ask = [&[0, 0, 0, 0, ask.len() as u8], ask.as_slice()].concat();
        for (path, count) in [(WIDE.path, 1), (ROWS.path, 3)] {
            let mut call = Call::new(server, path, &[])?;
            call.data(&ask, false)?;
            assert!(call.body()? == one.repeat(count), "{path} {size}");
        }
    }
    Ok(())
}

/// how long head and trailers of calls in turn on one connection are
fn heads(server: &dope_test::Server, path: &str) -> io::Result<Vec<[usize; 2]>> {
    let mut peer = http2::Peer::open(server.dial()?)?;
    let media = http2::Peer::field("content-type", MEDIA);
    let mut sizes = Vec::new();
    for id in [1, 3, 5, 7, 9] {
        use std::io::Write as _;
        peer.0
            .write_all(&http2::Peer::head(id, 3, path, &media, false))?;
        peer.send(0, 1, id, ONE)?;
        let head = peer.take(1, 4, id)?;
        peer.take(0, 0, id)?;
        sizes.push([head.len(), peer.take(1, 5, id)?.len()]);
    }
    Ok(sizes)
}

/// the end of a stream of messages is the next on the wire: the peer's table knows it from then on
fn known(server: &dope_test::Server) -> io::Result<()> {
    for path in [SUM.path, MANY.path] {
        let is_known = |sizes: &[[usize; 2]]| sizes[1..].iter().all(|size| *size == [3, 1]);
        // a new second writes the date anew
        let mut all = heads(server, path)?;
        for _ in 0..2 {
            if !is_known(&all) {
                all = heads(server, path)?;
            }
        }
        assert!(is_known(&all), "{path} {all:?}");
    }
    Ok(())
}

fn late(server: &dope_test::Server) -> io::Result<()> {
    use std::{
        thread::sleep,
        time::{Duration, Instant},
    };
    // its page would say "not found"
    let mut call = Call::new(server, MARK.path, &[("grpc-timeout", "0n"), ("x-id", "a")])?;
    call.data(TWO, true)?;
    check(&call.end(4)?, b"\x88");
    let mut call = Call::new(server, WAIT.path, &[("grpc-timeout", "10m")])?;
    call.data(ONE, true)?;
    call.end(4)?;
    let mut call = Call::new(server, SUM.path, &[("grpc-timeout", "20m")])?;
    sleep(Duration::from_millis(60));
    call.data(ONE, true)?;
    call.end(4)?;
    let mut call = Call::new(server, SUM.path, &[("grpc-timeout", "1H")])?;
    sleep(Duration::from_millis(5));
    call.data(ONE, true)?;
    call.head()?;
    let start = Instant::now();
    let mut call = Call::new(server, WAIT.path, &[("grpc-timeout", "500m")])?;
    sleep(Duration::from_millis(400));
    call.data(ONE, true)?;
    call.end(4)?;
    let took = start.elapsed().as_millis();
    assert!(took >= 500, "{took} ms");
    Ok(())
}

/// a call that is cut off drops what it holds
fn stopped(server: &dope_test::Server) -> io::Result<()> {
    let mut call = Call::new(server, WAIT.path, &[])?;
    call.data(ONE, true)?;
    call.0.ping()?;
    let mut live = Call::new(server, SUM.path, &[])?;
    live.data(ONE, true)?;
    live.says(TWO)?;
    call.0.reset(1)?;
    call.0.ping()?;
    let mut after = Call::new(server, SUM.path, &[])?;
    after.data(ONE, true)?;
    after.says(ONE)
}

fn missing(server: &dope_test::Server) -> io::Result<()> {
    let mut call = Call::new(server, "/missing", &[])?;
    call.data(b"", true)?;
    check(&call.end(12)?, MEDIA.as_bytes());
    let mut call = Call::open(server, 3, "/missing", &[("content-type", "text/plain")])?;
    call.data(b"", true)?;
    check(&call.take(1, 5)?, b"\x8d");
    Ok(())
}

/// a layer around a call changes nothing of what a call has to be
fn layers() -> io::Result<()> {
    let server = dope_test::Server::new(&["--layered"])?;
    let mut call = Call::new(&server, SUM.path, &[])?;
    call.data(ONE, true)?;
    call.says(ONE)?;
    let mut call = Call::new(&server, MANY.path, &[])?;
    call.data(ONE, true)?;
    call.head()?;
    let mut bytes = Vec::new();
    while bytes.len() < 2 * ONE.len() {
        bytes.extend(call.take(0, 0)?);
    }
    assert_eq!(bytes, [b"\0\0\0\0\x02\x08\x07", ONE].concat());
    call.end(0)?;
    for (verb, fields, says) in [
        (2, &[("content-type", MEDIA)][..], &b"expected POST"[..]),
        (3, &[], b"415"),
        (3, &[("content-type", "text/plain")], b"415"),
    ] {
        let mut call = Call::open(&server, verb, SUM.path, fields)?;
        call.data(ONE, true)?;
        check(&call.take(1, 5)?, says);
    }
    let mut call = Call::open(&server, 3, "/test.Math/Sums", &[])?;
    call.data(b"", true)?;
    call.take(1, 4)?;
    assert_eq!(call.take(0, 1)?, b"rest");
    Ok(())
}

fn main() -> io::Result<()> {
    use dope_test::http::Answer;
    let inputs: Inputs = clap::Parser::parse();
    if inputs.door.is_some() {
        let ran = if inputs.layered {
            Layered::run(inputs)
        } else {
            Site::run(inputs)
        };
        ran.expect("serve");
        return Ok(());
    }
    layers()?;
    let server = dope_test::Server::heard(&[])?;
    let fields = "Content-Type: application/grpc\r\nContent-Length: 0\r\n";
    let answer = Answer::ask(&mut server.dial()?, "POST /test.Math/Sum", fields)?;
    assert_eq!(answer.status, 505);
    unary(&server)?;
    metadata(&server)?;
    streams(&server)?;
    stopped(&server)?;
    late(&server)?;
    known(&server)?;
    sizes(&server)?;
    missing(&server)?;
    let log = String::from_utf8(server.stop()?.stderr).expect("text");
    let told = log.lines().filter(|line| {
        line.contains(MARK.path) && line.contains("secret") && line.contains("grpc-status 7")
    });
    assert_eq!(told.count(), 1, "{log}");
    Ok(())
}
