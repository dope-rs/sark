pub mod common;

use dope::timer;
use dope_fiber::several;
use dope_test::http;
use fiber::run;
use o3::data::bytes::write;
use sark::reply;
use std::{
    cell,
    io::{self, Read as _, Write as _},
    net, pin, sync, task, thread,
};

struct Quick;

impl run::Policy for Quick {
    type Base = run::Public;
    const READ: timer::Span = timer::Span::ms(1000);
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = Quick, h1 = *inputs, workers = 1)]
struct Site {
    #[state(value = cell::Cell::new(0))]
    guests: cell::Cell<u32>,
}

/// a list of them has two letters for each and one more: 125, 127, 65,535 and 65,537 among them
const SIZES: [usize; 8] = [1, 62, 63, 400, 32_767, 32_768, 70_000, 1_000_000];

struct Half;

impl reply::Body for Half {
    const MEDIA: &'static reply::Media = &reply::PLAIN;

    fn write(self, out: &mut reply::Sheet<'_>, head: impl write::Phrase) -> sark::Result<()> {
        out.run((head, "half"));
        Err(sark::Status::BAD_GATEWAY.cause("a row is missing"))
    }
}

struct Turns<'a>(&'a cell::Cell<u8>);

impl dope_fiber::Op for Turns<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        self.0.update(|count| count + 1);
        task::Poll::Pending
    }
}

/// its bell rings in the pass in which it is asked
struct Bell(bool);

impl dope_fiber::Op for Bell {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use std::mem::replace;
        if replace(&mut self.0, true) {
            return task::Poll::Ready(());
        }
        turn.wake().wake();
        task::Poll::Pending
    }
}

#[sark::routes]
impl Site {
    #[get("/ws", limit = 3_000_000)]
    async fn echo(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        while let Some(message) = inbox.receive().await? {
            peer.send(message).await?;
        }
        Ok(())
    }

    /// an echo that says what is long behind a bell, and what is short at once
    #[get("/bell", limit = 60_000)]
    async fn bell(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        while let Some(message) = inbox.receive().into_owned().await? {
            if message.bytes().len() > 125 {
                Bell(false).await;
            }
            peer.send(message).await?;
        }
        Ok(())
    }

    #[get("/fine")]
    async fn fine(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        ws.open().await?;
        Ok(())
    }

    #[get("/fails")]
    async fn fails(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        ws.open().await?;
        Err(sark::Status::BAD_GATEWAY.into())
    }

    #[get("/closes")]
    async fn closes(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, _inbox) = ws.open().await?;
        assert!(peer.close(1005, "").await.is_err());
        assert!(peer.close(1000, &"a".repeat(124)).await.is_err());
        peer.close(1000, "bye").await?;
        assert!(peer.send("late").await.is_err());
        Ok(())
    }

    #[get("/limit")]
    async fn limit(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        if inbox.receive().timeout(timer::Span::ms(50)).await.is_err() {
            peer.send("timeout").await?;
        }
        Ok(())
    }

    /// a message that is half there when something else is ready
    #[get("/either")]
    async fn either(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        let read = inbox.receive().into_owned();
        match read
            .select(dope_fiber::time::sleep(timer::Span::ms(100)))
            .await
        {
            several::Either::Right(()) => peer.send("tick").await?,
            several::Either::Left(_) => return Err(sark::Status::BAD_REQUEST.into()),
        }
        if let Some(message) = inbox.receive().await? {
            peer.send(message).await?;
        }
        Ok(())
    }

    /// how often it is asked while nothing comes
    #[get("/turns")]
    async fn turns(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        let turns = cell::Cell::new(0);
        inbox.receive().into_owned().select(Turns(&turns)).await;
        peer.send(vec![turns.get()]).await
    }

    /// says and hears at once
    #[get("/both")]
    async fn both(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        let both = (peer.send(vec![42u8; 3_000_000]), inbox.receive());
        let (_, reply) = both.try_join().await?;
        if let Some(message) = reply {
            peer.send(message).await?;
        }
        Ok(())
    }

    #[get("/speaks")]
    async fn speaks(&self, ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, _inbox) = ws.open().await?;
        let _guest = dope_test::Live::new(&self.guests);
        loop {
            dope_fiber::time::sleep(timer::Span::ms(20)).await;
            peer.send("tick").await?;
        }
    }

    #[get("/sleeps")]
    async fn sleeps(&self, ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, _inbox) = ws.open().await?;
        let _guest = dope_test::Live::new(&self.guests);
        peer.send("tick").await?;
        dope_fiber::time::sleep(timer::Span::ms(60_000)).await;
        Ok(())
    }

    #[get("/guests")]
    fn guests(&self) -> u32 {
        self.guests.get()
    }

    /// a text, bytes, and numbers whose length nobody knows before they are written
    #[get("/kinds")]
    async fn kinds(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, _inbox) = ws.open().await?;
        for size in SIZES {
            peer.send("t".repeat(size)).await?;
            peer.send(vec![7u8; size]).await?;
            peer.send(vec![7u32; size]).await?;
        }
        Ok(())
    }

    #[get("/half")]
    async fn half(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, _inbox) = ws.open().await?;
        let why = peer.send(Half).await.err().expect("half an answer");
        assert!(why.to_string().contains("a row is missing"), "{why}");
        peer.send("whole").await
    }

    /// an echo that does something else every 300 ms
    #[get("/busy")]
    async fn busy(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        let (peer, mut inbox) = ws.open().await?;
        loop {
            let read = inbox.receive().into_owned();
            match read
                .select(dope_fiber::time::sleep(timer::Span::ms(300)))
                .await
            {
                several::Either::Left(Ok(Some(message))) => peer.send(message).await?,
                several::Either::Left(Ok(None)) => return Ok(()),
                several::Either::Left(Err(why)) => return Err(why),
                several::Either::Right(()) => {}
            }
        }
    }

    #[get("/chat")]
    async fn chat(ws: fiber::ws::Upgrade) -> sark::Result<()> {
        assert!(ws.protocols().eq(["chat", "superchat"]));
        let (peer, mut inbox) = ws.protocol("chat")?.open().await?;
        if let Some(message) = inbox.receive().await? {
            assert_eq!(message.text(), Some("42"));
            assert_eq!(message.bytes(), b"42");
            peer.send([message.json::<u32>()?, 1]).await?;
        }
        Ok(())
    }
}

static SITE: sync::LazyLock<common::Door> = sync::LazyLock::new(|| common::Door::open(Site::run));

fn ask(line: &str, fields: &str) -> io::Result<(net::TcpStream, http::Answer)> {
    let mut peer = SITE.dial()?;
    let answer = http::Answer::ask(&mut peer, line, fields)?;
    Ok((peer, answer))
}

fn open(path: &str) -> io::Result<net::TcpStream> {
    use dope_test::ws::{KEY, LINK, VERSION};
    let lines = [LINK, KEY, VERSION].concat();
    let (peer, answer) = ask(&format!("GET {path}"), &lines)?;
    answer.check(101, b"");
    Ok(peer)
}

fn frame(code: u8, data: &[u8]) -> Vec<u8> {
    dope_test::ws::Frame::wire(code, data, Some([37, 115, 9, 76]))
}

fn check(peer: &mut net::TcpStream, code: u8, data: &[u8]) -> io::Result<()> {
    let said = dope_test::ws::Frame::read(peer)?;
    assert_eq!((said.code, said.mask), (code, None));
    assert!(said.body == data);
    Ok(())
}

#[test]
fn handshake() -> io::Result<()> {
    use dope_test::ws::{ACCEPT, KEY, LINK, VERSION};
    let fields = format!(
        "{LINK}{KEY}Origin: http://example.com\r\nSec-WebSocket-Protocol: chat, superchat\r\n{VERSION}"
    );
    let (mut peer, answer) = ask("GET /chat", &fields)?;
    answer.check(101, b"");
    for (name, value) in [
        ("upgrade", "websocket"),
        ("connection", "Upgrade"),
        ("sec-websocket-accept", ACCEPT),
        ("sec-websocket-protocol", "chat"),
    ] {
        assert_eq!(answer.head.field(name), Some(value));
    }
    peer.write_all(&frame(0x81, b"42"))?;
    check(&mut peer, 0x81, b"[42,1]")?;
    for (line, fields, status) in [
        ("GET", String::new(), 426),
        (
            "GET",
            format!("Upgrade: h2c\r\nConnection: Upgrade\r\n{KEY}{VERSION}"),
            426,
        ),
        (
            "GET",
            format!("{LINK}{KEY}Sec-WebSocket-Version: 8\r\n"),
            426,
        ),
        ("GET", format!("{LINK}{VERSION}{KEY}{KEY}"), 400),
        (
            "GET",
            format!("{LINK}{VERSION}{KEY}Content-Length: 1\r\n"),
            400,
        ),
        (
            "GET",
            format!("{LINK}{VERSION}Sec-WebSocket-Key: abc\r\n"),
            400,
        ),
        (
            "GET",
            format!("{LINK}{VERSION}{KEY}Sec-WebSocket-Protocol: ab c\r\n"),
            400,
        ),
        ("POST", format!("{LINK}{KEY}{VERSION}"), 405),
    ] {
        let (_, answer) = ask(&format!("{line} /ws"), &fields)?;
        assert_eq!(answer.status, status, "{:?}", answer.head);
        if status == 426 {
            assert_eq!(answer.head.field("upgrade"), Some("websocket"));
            assert_eq!(answer.head.field("sec-websocket-version"), Some("13"));
        }
    }
    Ok(())
}

#[test]
fn echoes() -> io::Result<()> {
    let mut peer = open("/ws")?;
    let data: Vec<_> = (0..3_000_000).map(|i| (i % 251) as u8).collect();
    for size in [0, 1, 125, 126, 16384, 65535, 65536, data.len()] {
        peer.write_all(&frame(0x82, &data[..size]))?;
        check(&mut peer, 0x82, &data[..size])?;
    }
    for (i, chunk) in data.chunks(30_000).enumerate() {
        let code = match i {
            0 => 2,
            99 => 128,
            _ => 0,
        };
        peer.write_all(&frame(code, chunk))?;
        if i == 50 {
            peer.write_all(&frame(0x89, b"hello"))?;
            check(&mut peer, 0x8a, b"hello")?;
        }
    }
    check(&mut peer, 0x82, &data)?;
    peer.write_all(&[frame(1, b"\xe2"), frame(0x80, b"\x82\xac")].concat())?;
    check(&mut peer, 0x81, "€".as_bytes())?;
    let mut batch = frame(0x8a, b"ignored");
    for i in 0..64 {
        batch.extend(frame(0x81, &[i]));
    }
    peer.write_all(&batch)?;
    for i in 0..64 {
        check(&mut peer, 0x81, &[i])?;
    }
    peer.write_all(&frame(0x88, b"\x03\xe9away"))?;
    check(&mut peer, 0x88, b"\x03\xe9away")?;
    assert_eq!(peer.read(&mut [0])?, 0);
    let mut peer = open("/ws")?;
    peer.write_all(&frame(0x88, b""))?;
    check(&mut peer, 0x88, b"")
}

/// the kernel takes half of what was said behind a bell, and the peer speaks on: nothing overtakes the other half
#[test]
fn order() -> io::Result<()> {
    const COUNT: u32 = 2000;
    let long: Vec<_> = (0..60_000).map(|at| (at % 251) as u8).collect();
    for _ in 0..20 {
        use std::thread::spawn;
        let mut peer = open("/bell")?;
        let mut said = frame(0x82, &long);
        for number in 0..COUNT {
            said.extend(frame(0x82, &number.to_be_bytes()));
        }
        let mut wire = peer.try_clone()?;
        let writer = spawn(move || wire.write_all(&said));
        thread::sleep(std::time::Duration::from_millis(10));
        check(&mut peer, 0x82, &long)?;
        for number in 0..COUNT {
            check(&mut peer, 0x82, &number.to_be_bytes())?;
        }
        writer.join().expect("writer")?;
    }
    Ok(())
}

/// more than the page's own limit
#[test]
fn large() -> io::Result<()> {
    let mut peer = open("/ws")?;
    peer.write_all(&[0x82, 255, 0, 0, 0, 0, 0, 45, 198, 193, 0, 0, 0, 0])?;
    check(&mut peer, 0x88, &1009u16.to_be_bytes())?;
    assert_eq!(peer.read(&mut [0])?, 0);
    Ok(())
}

struct Case {
    wire: Vec<Vec<u8>>,
    answer: Vec<Vec<u8>>,
    is_over: bool,
}

fn bare(code: u8, data: &[u8]) -> Vec<u8> {
    dope_test::ws::Frame::wire(code, data, None)
}

fn says(wire: Vec<Vec<u8>>, answer: Vec<Vec<u8>>) -> Case {
    Case {
        wire,
        answer,
        is_over: false,
    }
}

fn fails(wire: Vec<Vec<u8>>, mut answer: Vec<Vec<u8>>, code: u16) -> Case {
    answer.push(bare(0x88, &code.to_be_bytes()));
    Case {
        wire,
        answer,
        is_over: true,
    }
}

fn autobahn() -> Vec<Case> {
    let text = |data: &[u8]| frame(0x81, data);
    let back = |data: &[u8]| bare(0x81, data);
    let mut cases = Vec::new();
    for size in [0, 125, 126, 127, 128, 65535, 65536] {
        let data = vec![b'*'; size];
        cases.push(says(vec![text(&data)], vec![back(&data)]));
        let data = vec![0xfe; size];
        cases.push(says(vec![frame(0x82, &data)], vec![bare(0x82, &data)]));
    }
    for body in [
        &b""[..],
        b"Hello, world!",
        &[0, 255, 254, 253],
        &[0xfe; 125],
    ] {
        cases.push(says(vec![frame(0x89, body)], vec![bare(0x8a, body)]));
        cases.push(says(vec![frame(0x8a, body), text(b"x")], vec![back(b"x")]));
        let wire = vec![frame(0x8a, b"unasked"), frame(0x89, body)];
        cases.push(says(wire, vec![bare(0x8a, body)]));
    }
    cases.push(fails(vec![frame(0x89, &[0xfe; 126])], vec![], 1002));
    let bodies: Vec<_> = (0..10).map(|n| format!("payload-{n}")).collect();
    let pings = bodies.iter().map(|body| frame(0x89, body.as_bytes()));
    let pongs = bodies.iter().map(|body| bare(0x8a, body.as_bytes()));
    cases.push(says(pings.collect(), pongs.collect()));
    for code in [0xc1, 0xa1, 0xb1, 0xd1, 0xd2, 0xe9, 0xf8] {
        let wire = vec![text(b"a"), frame(code, b"b"), frame(0x89, b"")];
        cases.push(fails(wire, vec![back(b"a")], 1002));
    }
    for code in (0x83..=0x87).chain(0x8b..=0x8f) {
        let wire = vec![text(b"a"), frame(code, b""), frame(0x89, b"")];
        cases.push(fails(wire, vec![back(b"a")], 1002));
        cases.push(fails(vec![frame(code, b"xyz")], vec![], 1002));
    }
    for code in [9, 10] {
        let wire = vec![frame(code, b"one"), frame(0x80, b"two")];
        cases.push(fails(wire, vec![], 1002));
    }
    let one = frame(1, b"one");
    let two = frame(0x80, b"two");
    let ping = frame(0x89, b"ping");
    let pong = bare(0x8a, b"ping");
    let both = vec![back(b"onetwo")];
    cases.push(says(vec![one.clone(), two.clone()], both.clone()));
    let wire = vec![one.clone(), ping.clone(), two.clone()];
    cases.push(says(wire, vec![pong.clone(), back(b"onetwo")]));
    for more in [0, 0x80] {
        let lost = frame(more, b"lost");
        cases.push(fails(vec![lost.clone(), text(b"x")], vec![], 1002));
        let wire = vec![one.clone(), two.clone(), lost.clone(), text(b"x")];
        cases.push(fails(wire, both.clone(), 1002));
        cases.push(fails(vec![lost, one.clone(), two.clone()], vec![], 1002));
    }
    let wire = vec![one, frame(0x81, b"two")];
    cases.push(fails(wire, vec![], 1002));
    let wire = vec![
        frame(1, b"1"),
        frame(0, b"2"),
        ping.clone(),
        frame(0, b"3"),
        frame(0, b"4"),
        ping.clone(),
        frame(0x80, b"5"),
    ];
    cases.push(says(wire, vec![pong.clone(), pong.clone(), back(b"12345")]));
    cases.push(says(
        vec![frame(1, b""), frame(0, b""), frame(0x80, b"")],
        vec![back(b"")],
    ));
    let wire = vec![frame(1, b""), frame(0, b"middle"), frame(0x80, b"")];
    cases.push(says(wire, vec![back(b"middle")]));
    for (word, is_right) in [
        (
            &b"Hello-\xc2\xb5@\xc3\x9f\xc3\xb6\xc3\xa4\xc3\xbc\xc3\xa0\xc3\xa1-UTF-8!!"[..],
            true,
        ),
        (b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5", true),
        (
            b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5\xed\xa0\x80edited",
            false,
        ),
        (
            b"\xce\xba\xe1\xbd\xb9\xcf\x83\xce\xbc\xce\xb5\xf4\x90\x80\x80edited",
            false,
        ),
        (b"\x00", true),
        (b"\xc2\x80", true),
        (b"\xe0\xa0\x80", true),
        (b"\xf0\x90\x80\x80", true),
        (b"\xf8\x88\x80\x80\x80", false),
        (b"\xfc\x84\x80\x80\x80\x80", false),
        (b"\x7f", true),
        (b"\xdf\xbf", true),
        (b"\xef\xbf\xbf", true),
        (b"\xf7\xbf\xbf\xbf", false),
        (b"\xfb\xbf\xbf\xbf\xbf", false),
        (b"\xed\x9f\xbf", true),
        (b"\xee\x80\x80", true),
        (b"\xef\xbf\xbd", true),
        (b"\xf4\x8f\xbf\xbf", true),
        (b"\xf4\x90\x80\x80", false),
        (b"\x80", false),
        (b"\xbf\x80\xbf", false),
        (b"\xc0 \xc1 ", false),
        (b"\xc0", false),
        (b"\xe0\x80", false),
        (b"\xf0\x80\x80", false),
        (b"\xfe\xfe\xff\xff", false),
        (b"\xc0\xaf", false),
        (b"\xe0\x80\xaf", false),
        (b"\xf0\x80\x80\xaf", false),
        (b"\xc1\xbf", false),
        (b"\xe0\x9f\xbf", false),
        (b"\xf0\x8f\xbf\xbf", false),
        (b"\xed\xa0\x80", false),
        (b"\xed\xaf\xbf\xed\xb0\x80", false),
        (b"\xef\xbf\xbe", true),
        (b"\xf0\x9f\xbf\xbe", true),
        (b"\xf4\x8f\xbf\xbe", true),
    ] {
        let mut parts: Vec<_> = word.iter().map(|byte| frame(0, &[*byte])).collect();
        parts[0][0] = 1;
        parts.push(frame(0x80, b""));
        for wire in [vec![text(word)], parts] {
            cases.push(if is_right {
                says(wire, vec![back(word)])
            } else {
                fails(wire, vec![], 1007)
            });
        }
    }
    let close = |body: &[u8], more: Vec<Vec<u8>>| Case {
        wire: [vec![text(b"a"), frame(0x88, body)], more].concat(),
        answer: vec![back(b"a"), bare(0x88, body)],
        is_over: true,
    };
    let normal = b"\x03\xe8";
    cases.push(close(normal, vec![]));
    cases.push(close(normal, vec![frame(0x88, normal)]));
    cases.push(close(normal, vec![ping.clone()]));
    cases.push(close(normal, vec![text(b"late")]));
    cases.push(close(b"", vec![]));
    cases.push(close(b"\x03\xe8Hello World!", vec![]));
    cases.push(close(&[&normal[..], &[b'*'; 123]].concat(), vec![]));
    let mut wire = vec![frame(1, b"one"), frame(0x88, normal), frame(0x80, b"two")];
    cases.push(Case {
        wire: wire.clone(),
        answer: vec![bare(0x88, normal)],
        is_over: true,
    });
    wire[1] = frame(0x88, b"\x03");
    cases.push(fails(wire, vec![], 1002));
    cases.push(fails(
        vec![frame(0x88, &[&normal[..], &[b'*'; 124]].concat())],
        vec![],
        1002,
    ));
    cases.push(fails(
        vec![frame(0x88, b"\x03\xe8\xce\xba\xed\xa0\x80")],
        vec![],
        1007,
    ));
    for code in [
        1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 3000, 3999, 4000,
        4999u16,
    ] {
        cases.push(close(&code.to_be_bytes(), vec![]));
    }
    for code in [
        0, 999, 1004, 1005, 1006, 1015, 1016, 1100, 2000, 2999, 5000, 65535u16,
    ] {
        cases.push(fails(vec![frame(0x88, &code.to_be_bytes())], vec![], 1002));
    }
    cases
}

#[test]
fn cases() -> io::Result<()> {
    for (number, case) in autobahn().iter().enumerate() {
        let answer = case.answer.concat();
        let wire = case.wire.concat();
        for step in 0..4 {
            if step == 2 && wire.len() > 4096 {
                continue;
            }
            let mut peer = open("/ws")?;
            let chops: Vec<&[u8]> = match step {
                0 => vec![&wire],
                1 => case.wire.iter().map(Vec::as_slice).collect(),
                2 => wire.chunks(1).collect(),
                _ => wire.chunks(997).collect(),
            };
            for chop in chops {
                if peer.write_all(chop).is_err() {
                    break;
                }
                if step == 1 {
                    thread::sleep(std::time::Duration::from_micros(300));
                }
            }
            let mut got = vec![0; answer.len()];
            let read = peer.read_exact(&mut got);
            assert!(read.is_ok() && got == answer, "case {number}, step {step}");
            if case.is_over {
                let end = peer.read(&mut [0]);
                assert!(end.is_err() || end.is_ok_and(|n| n == 0), "case {number}");
            } else {
                peer.write_all(&frame(0x89, b"still"))?;
                check(&mut peer, 0x8a, b"still")?;
            }
        }
    }
    Ok(())
}

#[test]
fn kinds() -> io::Result<()> {
    let mut peer = open("/kinds")?;
    for size in SIZES {
        check(&mut peer, 0x81, "t".repeat(size).as_bytes())?;
        check(&mut peer, 0x82, &vec![7; size])?;
        let list = format!("[{}]", vec!["7"; size].join(","));
        check(&mut peer, 0x81, list.as_bytes())?;
    }
    check(&mut peer, 0x88, b"\x03\xe8")
}

#[test]
fn ends() -> io::Result<()> {
    open("/ws")?.write_all(&frame(1, b"half"))?;
    check(&mut open("/fine")?, 0x88, b"\x03\xe8")?;
    check(&mut open("/fails")?, 0x88, b"\x03\xf3")?;
    check(&mut open("/closes")?, 0x88, b"\x03\xe8bye")?;
    check(&mut open("/limit")?, 0x81, b"timeout")?;
    check(&mut open("/half")?, 0x81, b"whole")
}

#[test]
fn turns() -> io::Result<()> {
    let mut peer = open("/either")?;
    let wire = frame(0x81, b"Hello");
    peer.write_all(&wire[..8])?;
    check(&mut peer, 0x81, b"tick")?;
    peer.write_all(&wire[8..])?;
    check(&mut peer, 0x81, b"Hello")?;
    let mut peer = open("/turns")?;
    thread::sleep(std::time::Duration::from_millis(2500));
    peer.write_all(&frame(0x81, b"x"))?;
    check(&mut peer, 0x82, &[1])
}

/// what the peer asks for while a long answer is on its way
#[test]
fn both() -> io::Result<()> {
    let mut peer = open("/both")?;
    for i in 0..3 {
        peer.write_all(&frame(0x89, &[i]))?;
    }
    peer.write_all(&frame(0x81, b"ok"))?;
    thread::sleep(std::time::Duration::from_millis(50));
    check(&mut peer, 0x82, &vec![42; 3_000_000])?;
    for i in 0..3 {
        check(&mut peer, 0x8a, &[i])?;
    }
    check(&mut peer, 0x81, b"ok")
}

#[test]
fn leaves() -> io::Result<()> {
    let mut guests = [open("/speaks")?, open("/sleeps")?];
    for guest in &mut guests {
        guest.read_exact(&mut [0])?;
    }
    let mut peer = SITE.dial()?;
    http::Answer::ask(&mut peer, "GET /guests", "")?.check(200, b"2");
    drop(guests);
    let begun = std::time::Instant::now();
    while http::Answer::ask(&mut peer, "GET /guests", "")?.body != b"0" {
        assert!(
            begun.elapsed() < std::time::Duration::from_secs(4),
            "a guest stays"
        );
    }
    Ok(())
}

#[test]
fn pauses() -> io::Result<()> {
    let start = std::time::Instant::now();
    let whole = frame(0x82, b"0123456789");
    let mut halts = Vec::new();
    for path in ["/ws", "/busy"] {
        for wire in [&whole[..1], &whole[..9], &frame(2, b"part"), &frame(2, b"")] {
            let mut peer = open(path)?;
            peer.write_all(wire)?;
            halts.push(peer);
        }
    }
    let mut still = [open("/ws")?, open("/busy")?];
    let mut slow = [open("/ws")?, open("/busy")?];
    for byte in &whole {
        for peer in &mut slow {
            peer.write_all(&[*byte])?;
        }
        thread::sleep(std::time::Duration::from_millis(300));
    }
    for peer in &mut slow {
        check(peer, 0x82, b"0123456789")?;
    }
    assert!(start.elapsed() > std::time::Duration::from_secs(4));
    for peer in &mut halts {
        check(peer, 0x88, &1008u16.to_be_bytes())?;
        assert_eq!(peer.read(&mut [0])?, 0);
    }
    assert!(start.elapsed() < std::time::Duration::from_secs(9));
    for peer in &mut still {
        peer.write_all(&whole)?;
        check(peer, 0x82, b"0123456789")?;
    }
    Ok(())
}
