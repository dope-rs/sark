//! what the client of HTTP/2 makes of its peer, frame by frame

use dope_fiber::several;
use dope_test::http2;
use std::{io, net, pin, thread, time};

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RESET: u8 = 3;
const SETTINGS: u8 = 4;
const PROMISE: u8 = 5;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const WINDOW: u8 = 8;
const MORE: u8 = 9;

const LAST: u8 = 1;
const WHOLE: u8 = 4;

/// a server that says each frame by hand
struct Peer(http2::Peer);

impl Drop for Peer {
    /// all that the client says is read, or its kernel throws away what we have said
    fn drop(&mut self) {
        use std::net::Shutdown;
        let wire = &mut self.0.0;
        if wire.shutdown(Shutdown::Write).is_ok() {
            use std::io::{copy, sink};
            let _end = copy(wire, &mut sink());
        }
    }
}

impl Peer {
    /// the next connection, and `rows` are said to it
    fn meet(door: &net::TcpListener, rows: &[(u16, u32)]) -> io::Result<Self> {
        let mut peer = Self::hear(door)?;
        peer.says(rows)?;
        Ok(peer)
    }

    /// the next connection: what the client says first is read
    fn hear(door: &net::TcpListener) -> io::Result<Self> {
        use std::io::Read as _;
        let mut wire = door.accept()?.0;
        let mut text = [0; http2::Peer::PREFACE.len()];
        wire.read_exact(&mut text)?;
        assert_eq!(text, http2::Peer::PREFACE);
        let mut peer = http2::Peer(wire);
        let own = peer.take(SETTINGS, 0, 0)?;
        assert_eq!(own[..6], [0, 2, 0, 0, 0, 0], "nothing is pushed to us");
        peer.take(WINDOW, 0, 0)?;
        Ok(Self(peer))
    }

    fn says(&mut self, rows: &[(u16, u32)]) -> io::Result<()> {
        let rows = rows.iter().flat_map(|(id, value)| {
            let [a, b] = id.to_be_bytes();
            let [c, d, e, f] = value.to_be_bytes();
            [a, b, c, d, e, f]
        });
        let rows: Vec<u8> = rows.collect();
        self.0.send(SETTINGS, 0, 0, &rows)
    }

    /// the next frame that is no yes to our settings
    fn read(&mut self) -> io::Result<http2::Frame> {
        loop {
            let frame = self.0.read()?;
            if (frame.kind, frame.bits) != (SETTINGS, 1) {
                return Ok(frame);
            }
        }
    }

    /// the next request: its stream, and its path
    #[track_caller]
    fn asked(&mut self) -> io::Result<(u32, String)> {
        let frame = self.read()?;
        assert_eq!(
            (frame.kind, frame.bits & WHOLE),
            (HEADERS, WHOLE),
            "{frame:?}"
        );
        let at = frame.body.windows(2).position(|two| two == b"\x14\x02");
        let at = at.expect("a path of two letters in no table") + 2;
        let path = String::from_utf8_lossy(&frame.body[at..at + 2]);
        Ok((frame.id, path.into_owned()))
    }

    /// 200 and a body in one frame each
    fn answer(&mut self, id: u32, body: &str) -> io::Result<()> {
        self.0.send(HEADERS, WHOLE, id, b"\x88")?;
        self.0.send(DATA, LAST, id, body.as_bytes())
    }

    #[track_caller]
    fn reset(&mut self, id: u32, code: u32) -> io::Result<()> {
        let frame = self.read()?;
        let want = (RESET, id, code.to_be_bytes().to_vec());
        assert_eq!((frame.kind, frame.id, frame.body), want);
        Ok(())
    }

    /// all that was said before it is read
    fn ping(&mut self) -> io::Result<()> {
        self.0.send(PING, 0, 0, b"barrier!")?;
        let frame = self.read()?;
        assert_eq!((frame.kind, frame.bits), (PING, 1), "{frame:?}");
        Ok(())
    }

    /// why the client ends the connection
    fn bye(&mut self) -> io::Result<u32> {
        while let Some(frame) = self.0.more()? {
            if frame.kind == GOAWAY {
                use std::io::ErrorKind;
                let code = frame.body[4..8].try_into().expect("a code");
                // it closes at once: what we said meanwhile is met by a reset
                let is_over = match self.0.more() {
                    Ok(end) => end.is_none(),
                    Err(why) => why.kind() == ErrorKind::ConnectionReset,
                };
                assert!(is_over, "it ends behind it");
                return Ok(u32::from_be_bytes(code));
            }
        }
        use std::io::Error;
        Err(Error::other("it ended without a word"))
    }
}

/// what an asker sees: status, body and attempts, or why there is none
type Seen = String;

struct Asks {
    paths: &'static [&'static str],
    limit: u32,
    time: time::Duration,
    body: usize,
}

impl Default for Asks {
    fn default() -> Self {
        Self {
            paths: &["/a"],
            limit: 1 << 20,
            time: time::Duration::from_secs(5),
            body: 0,
        }
    }
}

impl Asks {
    fn call(
        &self,
        client: sark_client::Client<sark_client::H2>,
        path: &str,
    ) -> sark_client::Call<sark_client::H2> {
        let call = if self.body == 0 {
            client.get(path)
        } else {
            client.post(path).body(vec![b'x'; self.body])
        };
        call.limit(self.limit).timeout(self.time)
    }
}

#[dope_fiber::fiber]
async fn one(call: sark_client::Call<sark_client::H2>, path: &'static str) -> (usize, Seen) {
    let at = usize::from(path.as_bytes()[1] - b'a');
    let seen = match call.await {
        Ok(answer) => {
            let status = answer.status.code();
            let body = String::from_utf8_lossy(answer.body);
            format!("{status} {body} {}", answer.attempts)
        }
        Err(error) => format!("{} {}", error.miss, error.attempts),
    };
    (at, seen)
}

#[dope_fiber::service]
impl Asks {
    async fn serve(&mut self, client: sark_client::Client<sark_client::H2>) -> Vec<Seen> {
        let mut group = pin::pin!(several::Group::<_, 16>::default());
        for path in self.paths {
            let place = group.as_mut().vacant().expect("sixteen at once");
            place.insert(one(self.call(client, path), path));
        }
        let mut seen = vec![String::new(); self.paths.len()];
        while let Some((at, text)) = group.as_mut().next().await {
            seen[at] = text;
        }
        seen
    }
}

/// what `asker` sees of a peer that does as it is told
fn script<S, F>(asker: S, peer: F) -> Vec<Seen>
where
    S: dope_fiber::Service<Input = sark_client::Client<sark_client::H2>, Output = Vec<Seen>>,
    F: FnOnce(net::TcpListener) -> io::Result<()> + Send + 'static,
{
    use dope::native::Engine;
    use dope_manifold::log::Stderr;
    use sark_client::Config;
    let door = net::TcpListener::bind(("127.0.0.1", 0)).expect("door");
    let origin = format!("http://{}", door.local_addr().expect("address"));
    let peer = thread::spawn(move || peer(door));
    let mut config: Config = origin.parse().expect("origin");
    config.idle = time::Duration::MAX;
    let seen = asker.run::<Engine, Stderr, 16>(&config).expect("asked");
    peer.join()
        .expect("no word was wrong")
        .expect("the script ends");
    seen
}

const SIXTEEN: &[&str] = &[
    "/a", "/b", "/c", "/d", "/e", "/f", "/g", "/h", "/i", "/j", "/k", "/l", "/m", "/n", "/o", "/p",
];

struct Head;

#[dope_fiber::service]
impl Head {
    async fn serve(&mut self, client: sark_client::Client<sark_client::H2>) -> Vec<Seen> {
        use sark_client::{Fault, Miss, Secret, Wrong};
        // with its frame that is one byte more than 16 KB
        let wide = "v".repeat(16_337);
        let error = client.get("/a").header("wide", &wide).await.err();
        let why = Miss::Unsent(Fault::Ask(Wrong::Space));
        assert_eq!(error.expect("no room").miss, why);
        let call = client
            .put("/b")
            .header("X-Key", Secret("s"))
            .header("plain", 7)
            .header("gone", Secret(None::<&str>))
            .header("long", "v".repeat(130))
            .json(&42);
        assert_eq!(call.await.expect("an answer").body, b"ok");
        for name in [
            "",
            "a b",
            "Connection",
            "host",
            "content-length",
            "te",
            ":path",
        ] {
            let error = client.get("/a").header(name, "x").await.err();
            let why = Miss::Unsent(Fault::Ask(Wrong::Field));
            assert_eq!(error.expect(name).miss, why, "{name}");
        }
        let full = client.get("/a").header("wide", &wide[1..]).await;
        assert_eq!(full.expect("an answer").body, b"full");
        Vec::new()
    }
}

/// a request to the letter: small names, no table for any of it, and what is secret for no peer behind the first
#[test]
fn head() {
    script(Head, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        let host = door.local_addr()?.to_string();
        let frame = peer.read()?;
        assert_eq!((frame.kind, frame.bits, frame.id), (HEADERS, WHOLE, 1));
        let long = [&b"\0\x04long\x7f\x03"[..], &[b'v'; 130]].concat();
        let want = [
            &b"\x02\x03PUT\x86\x01"[..],
            &[host.len() as u8],
            host.as_bytes(),
            b"\x14\x02/b\x10\x05x-key\x01s\0\x05plain\x017",
            &long,
            b"\x0f\x10\x10application/json\x0f\x01\x04gzip\x0f\x0d\x012",
        ];
        assert_eq!(
            frame.body.escape_ascii().to_string(),
            want.concat().escape_ascii().to_string()
        );
        assert_eq!(peer.read()?.body, b"42");
        peer.answer(1, "ok")?;
        assert_eq!(peer.read()?.body.len() + 9, 16 << 10);
        peer.answer(3, "full")
    });
}

/// one at a time as long as the peer says so, then all that wait on the same connection
#[test]
fn many() {
    let asks = Asks {
        paths: SIXTEEN,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[(3, 1)])?;
        for _ in 0..3 {
            let (id, path) = peer.asked()?;
            peer.ping()?;
            peer.answer(id, &path)?;
        }
        let (first, name) = peer.asked()?;
        peer.says(&[(3, 100)])?;
        let mut open = vec![(first, name)];
        for _ in 4..16 {
            open.push(peer.asked()?);
        }
        for (id, path) in open.iter().rev() {
            peer.answer(*id, path)?;
        }
        Ok(())
    });
    for (path, seen) in SIXTEEN.iter().zip(&seen) {
        assert_eq!(*seen, format!("200 {path} 1"));
    }
}

/// what stands above the last word of a GOAWAY goes to a new connection while the old one ends what it has
#[test]
fn goaway() {
    let asks = Asks {
        paths: &["/a", "/b", "/c"],
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut old = Peer::meet(&door, &[])?;
        for (id, path) in [(1, "/a"), (3, "/b"), (5, "/c")] {
            assert_eq!(old.asked()?, (id, path.to_owned()));
        }
        old.0.send(GOAWAY, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0])?;
        let mut new = Peer::meet(&door, &[])?;
        for _ in 0..2 {
            let (id, path) = new.asked()?;
            new.answer(id, &path)?;
        }
        old.answer(1, "late")?;
        assert!(old.0.more()?.is_none_or(|frame| frame.kind == SETTINGS));
        Ok(())
    });
    assert_eq!(seen, ["200 late 1", "200 /b 2", "200 /c 2"]);
}

/// a stream that ends alone: refused it comes once more, else its asker hears why, and the others go on
#[test]
fn reset() {
    let asks = Asks {
        paths: &["/a", "/b", "/c"],
        body: 1,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        for _ in 0..6 {
            assert!(matches!(peer.read()?.kind, HEADERS | DATA));
        }
        peer.0.send(RESET, 0, 1, &7u32.to_be_bytes())?;
        peer.0.send(RESET, 0, 3, &2u32.to_be_bytes())?;
        assert_eq!(peer.asked()?, (7, "/a".to_owned()));
        peer.answer(5, "c")?;
        peer.answer(7, "a")
    });
    let wrong = "the request was sent (the peer gave it up, a fault of its own) 1";
    assert_eq!(seen, ["200 a 2", wrong, "200 c 1"]);
}

/// windows that open late, and settings that take back what was given
#[test]
fn window() {
    let asks = Asks {
        paths: &["/a", "/b"],
        body: 40,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[(3, 1), (4, 0)])?;
        assert_eq!(peer.asked()?.0, 1);
        // it was out before our settings were heard
        assert_eq!(peer.read()?.body.len(), 40);
        peer.answer(1, "a")?;
        assert_eq!(peer.asked()?.0, 3);
        peer.ping()?;
        for (more, first, size) in [(4u32, 0, 4), (0, 6, 6), (0, 0, 0), (5, 0, 0), (100, 0, 30)] {
            if more == 0 {
                peer.says(&[(4, first)])?;
            } else {
                peer.0.send(WINDOW, 0, 3, &more.to_be_bytes())?;
            }
            if size == 0 {
                peer.ping()?;
            } else {
                let frame = peer.read()?;
                let is_last = u8::from(size == 30);
                let want = (DATA, is_last, size);
                assert_eq!((frame.kind, frame.bits, frame.body.len()), want);
            }
        }
        peer.answer(3, "b")
    });
    assert_eq!(seen, ["200 a 1", "200 b 1"]);
}

/// a table of nothing is confirmed in front of the next head
#[test]
fn table() {
    let asks = Asks {
        paths: &["/a", "/b"],
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[(1, 0), (3, 1)])?;
        let (id, path) = peer.asked()?;
        peer.ping()?;
        peer.answer(id, &path)?;
        let frame = peer.read()?;
        assert_eq!(frame.body[..2], [0x20, 0x82], "{frame:?}");
        peer.answer(frame.id, "/b")
    });
    assert_eq!(seen, ["200 /a 1", "200 /b 1"]);
}

/// one answer that is wrong or too long ends alone
#[test]
fn wrong() {
    let field = http2::Peer::field;
    let bad = "the request was sent (invalid HTTP response (";
    let cases: [(Vec<Vec<u8>>, u32, &str); 10] = [
        (vec![field("a", "b")], 1, bad),
        (vec![vec![0x88, 0x88]], 1, bad),
        (vec![field("a", "b"), vec![0x88]], 1, bad),
        (vec![vec![0x88], field("Upper", "b")], 1, bad),
        (vec![vec![0x88], field("connection", "close")], 1, bad),
        (vec![field(":status", "101")], 1, bad),
        (vec![vec![0x88, 0x82]], 1, bad),
        (vec![], 1, bad),
        (
            vec![vec![0x88], field("content-length", "2000000")],
            8,
            "the request was sent (the answer is longer than 1048576 bytes",
        ),
        (
            vec![vec![0x88], field("fill", &"v".repeat(120)).repeat(120)],
            1,
            "the request was sent (the head of the answer is longer than 16384 bytes",
        ),
    ];
    for (rows, code, why) in cases {
        let asks = Asks {
            paths: &["/a", "/b"],
            body: 1,
            ..Asks::default()
        };
        let block = rows.concat();
        let name = block.iter().take(40).copied().collect::<Vec<u8>>();
        let seen = script(asks, move |door| {
            let mut peer = Peer::meet(&door, &[])?;
            for id in [1, 3] {
                assert_eq!(peer.asked()?.0, id);
                assert_eq!(peer.read()?.body, b"x");
            }
            let mut parts = block.chunks(16_000).peekable();
            let mut kind = HEADERS;
            while let Some(part) = parts.next() {
                let bits = if parts.peek().is_none() { WHOLE } else { 0 };
                peer.0.send(kind, bits, 1, part)?;
                kind = MORE;
            }
            if block.is_empty() {
                peer.0.send(DATA, 0, 1, b"no head")?;
            }
            peer.reset(1, code)?;
            // what is still on its way for it does no harm
            peer.0.send(DATA, LAST, 1, b"late")?;
            peer.answer(3, "b")
        });
        assert!(
            seen[0].starts_with(why),
            "{}: {seen:?}",
            name.escape_ascii()
        );
        assert_eq!(seen[1], "200 b 1", "{}", name.escape_ascii());
    }
}

/// a body that says two lengths, or grows beyond what its asker takes
#[test]
fn length() {
    let long = "the request was sent (the answer is longer than 5 bytes, `.limit(n)` takes more) 1";
    let bad = "the request was sent (invalid HTTP response (";
    for (told, parts, code, why) in [
        ("", &["12345"][..], None, "200 12345 1"),
        ("", &["123", "456"], Some(8), long),
        ("3", &["12", "34"], Some(1), bad),
        ("3", &["12", ""], Some(1), bad),
        ("2", &["12", ""], None, "200 12 1"),
        ("0", &[""], None, "200  1"),
    ] {
        let asks = Asks {
            limit: 5,
            ..Asks::default()
        };
        let seen = script(asks, move |door| {
            let mut peer = Peer::meet(&door, &[])?;
            peer.asked()?;
            let mut block = vec![0x88];
            if !told.is_empty() {
                block.extend(http2::Peer::field("content-length", told));
            }
            peer.0.send(HEADERS, WHOLE, 1, &block)?;
            for (at, part) in parts.iter().enumerate() {
                let is_last = at + 1 == parts.len();
                peer.0.send(DATA, u8::from(is_last), 1, part.as_bytes())?;
            }
            match code {
                Some(code) => peer.reset(1, code),
                None => Ok(()),
            }
        });
        assert!(seen[0].starts_with(why), "{told} {parts:?}: {seen:?}");
    }
}

/// all that may stand around an answer and says nothing of it
#[test]
fn around() {
    let seen = script(Asks::default(), |door| {
        let mut peer = Peer::meet(&door, &[(9, 7)])?;
        peer.asked()?;
        peer.0.send(77, 255, 1, b"nobody knows it")?;
        let early = http2::Peer::field(":status", "103");
        peer.0.send(HEADERS, WHOLE, 1, &early)?;
        // weighed and padded, and in two pieces
        let head = [&[2, 0, 0, 0, 0, 9][..], b"\x88", &[0; 2]].concat();
        peer.0.send(HEADERS, 8 | 32, 1, &head)?;
        peer.0.send(MORE, WHOLE, 1, &http2::Peer::field("a", "b"))?;
        peer.0.send(DATA, 0, 1, b"")?;
        peer.0.send(DATA, 8, 1, b"\x01o\0")?;
        peer.0.send(DATA, 0, 1, b"k")?;
        peer.0
            .send(HEADERS, WHOLE | LAST, 1, &http2::Peer::field("end", "1"))
    });
    assert_eq!(seen, ["200 ok 1"]);
}

/// a peer that asks again and again whether we are there hears each yes, in its order, and nobody waits less for it
#[test]
fn flood() {
    const COUNT: u64 = 20_000;
    let seen = script(Asks::default(), |door| {
        use std::io::Write as _;
        let mut peer = Peer::meet(&door, &[])?;
        peer.asked()?;
        let mut wire = peer.0.0.try_clone()?;
        let writer = thread::spawn(move || -> io::Result<()> {
            for at in 0..COUNT {
                wire.write_all(&http2::Peer::frame(PING, 0, 0, &at.to_be_bytes()))?;
            }
            Ok(())
        });
        for at in 0..COUNT {
            let frame = peer.read()?;
            assert_eq!((frame.kind, frame.bits), (PING, 1));
            assert_eq!(frame.body, at.to_be_bytes());
        }
        writer.join().expect("written")?;
        peer.answer(1, "a")
    });
    assert_eq!(seen, ["200 a 1"]);
}

/// an answer that ends before the request is out is the answer, and the rest does not go out
#[test]
fn early() {
    let asks = Asks {
        body: 100_000,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        peer.asked()?;
        let mut size = 0;
        while size < 65_535 {
            size += peer.read()?.body.len();
        }
        assert_eq!(size, 65_535);
        let status = http2::Peer::field(":status", "413");
        peer.0.send(HEADERS, WHOLE | LAST, 1, &status)?;
        peer.reset(1, 8)
    });
    assert_eq!(seen, ["413  1"]);
}

struct Late;

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, client: sark_client::Client<sark_client::H2>) -> Vec<Seen> {
        let short = time::Duration::from_millis(100);
        client.get("/a").await.expect("a peer that is there");
        let (_, first) = one(client.get("/a").timeout(short), "/a").await;
        let (_, next) = one(client.get("/b"), "/b").await;
        vec![first, next]
    }
}

/// a stream that nobody waits for is given up, and a peer silent since then gets no other before it has answered a PING
#[test]
fn late() {
    let seen = script(Late, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        for id in [1, 3] {
            assert_eq!(peer.asked()?.0, id);
            if id == 1 {
                peer.answer(1, "a")?;
            }
        }
        peer.reset(3, 8)?;
        let ping = peer.read()?;
        assert_eq!((ping.kind, ping.bits, ping.body.len()), (PING, 0, 8));
        thread::sleep(time::Duration::from_millis(50));
        peer.0.send(PING, 1, 0, &ping.body)?;
        let (id, path) = peer.asked()?;
        assert_eq!(id, 5);
        peer.answer(id, &path)
    });
    let why = "the request was sent (the request timed out) 1";
    assert_eq!(seen, [why, "200 /b 1"]);
}

struct Aside;

#[dope_fiber::service]
impl Aside {
    async fn serve(&mut self, client: sark_client::Client<sark_client::H2>) -> Vec<Seen> {
        client.get("/a").await.expect("a peer that is there");
        let short = time::Duration::from_millis(100);
        let mut group = pin::pin!(several::Group::<_, 3>::default());
        let calls = [client.get("/a").timeout(short), client.get("/b")];
        for (call, path) in calls.into_iter().zip(["/a", "/b"]) {
            let place = group.as_mut().vacant().expect("three at once");
            place.insert(one(call, path));
        }
        let mut seen = vec![String::new(); 3];
        while let Some((at, text)) = group.as_mut().next().await {
            seen[at] = text;
            if at == 0 {
                let place = group.as_mut().vacant().expect("three at once");
                place.insert(one(client.get("/c"), "/c"));
            }
        }
        seen
    }
}

/// a peer that takes long to say that it is there keeps what it has, and new requests go to another connection
#[test]
fn aside() {
    let seen = script(Aside, |door| {
        let mut old = Peer::meet(&door, &[])?;
        old.asked()?;
        old.answer(1, "a")?;
        for id in [3, 5] {
            assert_eq!(old.asked()?.0, id);
        }
        old.reset(3, 8)?;
        let ping = old.read()?;
        assert_eq!((ping.kind, ping.bits), (PING, 0));
        let begun = time::Instant::now();
        let mut new = Peer::meet(&door, &[])?;
        let waited = begun.elapsed().as_millis();
        assert!((900..=1_500).contains(&waited), "{waited} ms");
        assert_eq!(new.asked()?, (1, "/c".to_owned()));
        new.answer(1, "/c")?;
        old.0.send(PING, 1, 0, &ping.body)?;
        old.answer(5, "/b")?;
        assert!(old.0.more()?.is_none(), "it ends with what it had");
        Ok(())
    });
    let why = "the request was sent (the request timed out) 1";
    assert_eq!(seen, [why, "200 /b 1", "200 /c 1"]);
}

/// one that says nothing is given up with all that it has
#[test]
fn dead() {
    let asks = Asks {
        time: time::Duration::from_secs(60),
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        peer.asked()?;
        let begun = time::Instant::now();
        assert_eq!(peer.read()?.kind, PING);
        assert!(peer.0.more()?.is_none());
        let waited = begun.elapsed().as_secs();
        assert!((19..=21).contains(&waited), "{waited} s");
        Ok(())
    });
    assert_eq!(seen, ["the request was sent (the connection was lost) 1"]);
}

/// one that never says a word was not reached: nobody is dialled beside it, and whoever waits goes on behind it
#[test]
fn mute() {
    let asks = Asks {
        paths: &["/a", "/b"],
        time: time::Duration::from_secs(60),
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::hear(&door)?;
        assert_eq!(peer.asked()?, (1, "/a".to_owned()));
        assert_eq!(peer.read()?.kind, PING);
        thread::sleep(time::Duration::from_secs(3));
        door.set_nonblocking(true)?;
        assert!(door.accept().is_err(), "somebody dialled beside it");
        door.set_nonblocking(false)?;
        assert!(peer.0.more()?.is_none());
        let mut peer = Peer::meet(&door, &[])?;
        assert_eq!(peer.asked()?, (1, "/b".to_owned()));
        peer.answer(1, "b")
    });
    let why = "the request was sent (the connection was lost) 1";
    assert_eq!(seen, [why, "200 b 1"]);
}

/// a slow answer: the peer is asked once whether it is there, and not again
#[test]
fn slow() {
    let asks = Asks {
        time: time::Duration::from_secs(30),
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        peer.asked()?;
        let begun = time::Instant::now();
        let ping = peer.read()?;
        assert_eq!((ping.kind, ping.bits), (PING, 0));
        let waited = begun.elapsed().as_secs();
        assert!((9..=11).contains(&waited), "{waited} s");
        peer.0.send(PING, 1, 0, &ping.body)?;
        let wire = &peer.0.0;
        wire.set_read_timeout(Some(time::Duration::from_secs(12)))?;
        assert!(peer.read().is_err(), "it was asked again");
        peer.answer(1, "slow")
    });
    assert_eq!(seen, ["200 slow 1"]);
}

/// a connection that breaks takes with it all that it had
#[test]
fn lost() {
    let asks = Asks {
        paths: &["/a", "/b"],
        body: 1,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        let mut peer = Peer::meet(&door, &[])?;
        peer.asked()?;
        peer.0.send(HEADERS, WHOLE, 1, b"\x88")?;
        peer.0.send(DATA, 0, 1, b"half")?;
        peer.ping_behind()
    });
    for seen in seen {
        let is_open = seen.starts_with("the request was sent (");
        assert!(is_open && seen.ends_with(" 1"), "{seen}");
    }
}

impl Peer {
    /// reads on until the client has heard all, then leaves
    fn ping_behind(&mut self) -> io::Result<()> {
        self.0.send(PING, 0, 0, b"barrier!")?;
        while self.read()?.kind != PING {}
        Ok(())
    }
}

/// what is no HTTP/2 ends the connection, and says why
#[test]
fn broken() {
    let frame = http2::Peer::frame;
    for (text, code) in [
        (frame(HEADERS, WHOLE, 1, b"\xff\xff\xff\xff\xff\xff"), 9),
        (frame(HEADERS, WHOLE, 2, b"\x88"), 1),
        (frame(HEADERS, WHOLE, 9, b"\x88"), 1),
        (frame(PROMISE, WHOLE, 1, &[0, 0, 0, 2, 0x82]), 1),
        (frame(MORE, WHOLE, 1, b"\x88"), 1),
        (frame(SETTINGS, 0, 0, &[0; 5]), 6),
        (frame(SETTINGS, 0, 0, &[0, 4, 128, 0, 0, 0]), 3),
        (frame(WINDOW, 0, 0, &[127, 255, 255, 255]), 3),
        (frame(DATA, 0, 0, b"x"), 1),
        (vec![0, 128, 0, DATA, 0, 0, 0, 0, 1], 6),
        (frame(SETTINGS, 0, 0, &[]).repeat(200), 11),
        (
            [
                frame(HEADERS, 0, 1, b"\x88"),
                frame(MORE, 0, 1, &[0x88; 16_000]).repeat(4),
            ]
            .concat(),
            11,
        ),
    ] {
        use std::io::Write as _;
        let name = text[..text.len().min(20)].to_vec();
        let asks = Asks {
            body: 1,
            ..Asks::default()
        };
        let seen = script(asks, move |door| {
            let mut peer = Peer::meet(&door, &[])?;
            peer.asked()?;
            peer.ping_behind()?;
            peer.0.0.write_all(&text)?;
            assert_eq!(peer.bye()?, code, "{}", name.escape_ascii());
            Ok(())
        });
        let why = "the request was sent (invalid HTTP response (";
        assert!(seen[0].starts_with(why), "{seen:?}");
    }
}

/// a peer that speaks something else from its first word on
#[test]
fn alien() {
    let asks = Asks {
        body: 1,
        ..Asks::default()
    };
    let seen = script(asks, |door| {
        use std::io::{Read as _, Write as _};
        let mut wire = door.accept()?.0;
        wire.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")?;
        let mut rest = Vec::new();
        wire.read_to_end(&mut rest)?;
        Ok(())
    });
    let why = "the request was sent (invalid HTTP response (";
    assert!(seen[0].starts_with(why), "{seen:?}");
}
