use dope::native;
use dope_fiber::{Service as _, file::wires};
use sark_client::ws;
use std::{
    io::{self, Read as _, Write as _},
    os::unix::net,
    path, thread,
};

const MOST: usize = 16 << 20;

/// agrees to the upgrade, and says `wire`
fn greet(door: &net::UnixListener, wire: &[u8]) -> io::Result<net::UnixStream> {
    use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
    use o3::data::bytes::text::Base64;
    let (mut peer, _) = door.accept()?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        peer.read_exact(&mut byte)?;
        head.extend(byte);
    }
    let text = String::from_utf8(head).expect("a request");
    assert!(text.starts_with("GET /rpc HTTP/1.1\r\n"), "{text}");
    let key = text.lines().find_map(|line| {
        let (name, value) = line.split_once(": ")?;
        name.eq_ignore_ascii_case("sec-websocket-key")
            .then_some(value)
    });
    let key = key.expect("a key").to_owned() + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, key.as_bytes());
    let accept: [u8; 28] = Base64::spell(&hash.as_ref().as_chunks::<20>().0[0]);
    let head = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: ";
    peer.write_all(&[head.as_bytes(), &accept, b"\r\n\r\n", wire].concat())?;
    Ok(peer)
}

/// hands on what the client has said behind its request
fn serve(door: &net::UnixListener, wire: &[u8]) -> io::Result<Vec<u8>> {
    use std::net::Shutdown;
    let mut peer = greet(door, wire)?;
    peer.shutdown(Shutdown::Write)?;
    let mut said = Vec::new();
    peer.read_to_end(&mut said)?;
    Ok(said)
}

/// all messages of one connection, and how it ended
struct Hear(path::PathBuf);

#[dope_fiber::service]
impl Hear {
    async fn serve(&mut self, wires: wires::Wires<1>) -> (Vec<String>, Result<(), ws::Over>) {
        let mut heard = Vec::new();
        let pipe = wires.dial(&self.0).await.expect("a server");
        let mut talk = match ws::Talk::dial(pipe, "localhost", "/rpc", MOST).await {
            Ok(talk) => talk,
            Err(over) => return (heard, Err(over)),
        };
        loop {
            match talk.come.text().await {
                Ok(Some(text)) => heard.push(text),
                Ok(None) => return (heard, Ok(())),
                Err(over) => return (heard, Err(over)),
            }
        }
    }
}

fn close(code: u16) -> ws::Over {
    use sark_ws::Close;
    ws::Over::Closed(Close::new(code).expect("a code"))
}

/// what a server says, the messages in it, and the end
type Case<'a> = (&'a [u8], &'a [&'a str], Result<(), ws::Over>);

#[test]
fn frames() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "ws");
    let path = dir.join("door");
    let door = net::UnixListener::bind(&path).expect("a socket");
    let cases: [Case; 13] = [
        // parts with two pings between them, a message, and an end
        (
            b"\x01\x01o\x89\x01a\x89\x01b\x80\x02ne\x81\x03two\x88\x02\x03\xe8",
            &["one", "two"],
            Ok(()),
        ),
        (b"\x81\x02{}\x88\x00", &["{}"], Ok(())),
        (b"\x81\x03{ }", &["{ }"], Ok(())),
        (b"\x81\x00\x88\x00", &[""], Ok(())),
        // longer than allowed, by its second part
        (
            b"\x01\x01{\x80\x7f\x00\x00\x00\x00\x01\x00\x00\x00",
            &[],
            Err(close(1009)),
        ),
        (b"\x88\x02\x03\xf3", &[], Err(close(1011))),
        (b"\x80\x01", &[], Err(close(1002))),
        (b"\x01\x01{\x81\x01", &[], Err(close(1002))),
        (b"\x88\x01\x00", &[], Err(close(1002))),
        (b"\x88\x02\x03\xed", &[], Err(close(1002))),
        (b"\x88\x03\x03\xe8\xff", &[], Err(close(1007))),
        (b"\x01\x01{\x88\x00", &[], Err(ws::Over::Half)),
        (b"\x82\x01x", &[], Err(ws::Over::Binary)),
    ];
    for (wire, texts, end) in cases {
        let (said, heard) = thread::scope(|scope| {
            let server = scope.spawn(|| serve(&door, wire).expect("a server"));
            let heard = Hear(path.clone()).run::<native::Engine, (), 1>(());
            if heard.is_err() {
                return (Vec::new(), heard);
            }
            (server.join().expect("a server"), heard)
        });
        let heard = heard.expect("a service");
        assert_eq!(heard.0, texts, "{wire:?}");
        assert_eq!(heard.1, end, "{wire:?}");
        // an end is answered: a masked close is what the server hears of us
        let is_told = said
            .windows(2)
            .any(|head| head[0] == 0x88 && head[1] & 0x80 != 0);
        let is_due = wire.contains(&0x88) || matches!(end, Err(ws::Over::Closed(_)));
        assert_eq!(is_told, is_due, "{wire:?} {said:?}");
    }
}

/// says as much as it hears, both at once
struct Both(path::PathBuf);

#[dope_fiber::service]
impl Both {
    async fn serve(&mut self, wires: wires::Wires<1>) {
        let pipe = wires.dial(&self.0).await.expect("a server");
        let talk = ws::Talk::dial(pipe, "localhost", "/rpc", MOST).await;
        let ws::Talk { mut come, mut out } = talk.expect("an upgrade");
        let text = "x".repeat(4 << 20);
        let both = (out.text(&text), come.text());
        let (said, heard) = both.join().await;
        assert_eq!(said, Ok(()));
        assert_eq!(
            heard.map(|text| text.map(|text| text.len())),
            Ok(Some(4 << 20))
        );
    }
}

/// the server says a long message before it reads, with a ping in its middle: nobody waits for the other
#[test]
fn both() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "ws-both");
    let path = dir.join("door");
    let door = net::UnixListener::bind(&path).expect("a socket");
    let size = 2u64 << 20;
    let body = vec![b'y'; size as usize];
    let part = |first: u8| [&[first, 127][..], &size.to_be_bytes(), &body].concat();
    let wire = [&part(0x01)[..], b"\x89\x04here", &part(0x80)].concat();
    let server = thread::spawn(move || serve(&door, &wire).expect("a server"));
    Both(path)
        .run::<native::Engine, (), 1>(())
        .expect("a service");
    let said = server.join().expect("a server");
    assert!(said.len() > 4 << 20, "{}", said.len());
    assert!(said.windows(2).any(|head| head == b"\x8a\x84"), "a pong");
}

/// says something to a server that has gone
struct Late(path::PathBuf);

#[dope_fiber::service]
impl Late {
    async fn serve(&mut self, wires: wires::Wires<1>) -> Result<(), ws::Over> {
        let pipe = wires.dial(&self.0).await.expect("a server");
        let mut talk = ws::Talk::dial(pipe, "localhost", "/rpc", MOST).await?;
        assert_eq!(talk.come.text().await, Ok(None));
        talk.out.text("to nobody").await
    }
}

#[test]
fn gone() {
    use dope_sys::kernel::Error;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "ws-gone");
    let path = dir.join("door");
    let door = net::UnixListener::bind(&path).expect("a socket");
    let server = thread::spawn(move || drop(greet(&door, b"").expect("a server")));
    let end = Late(path).run::<native::Engine, (), 1>(());
    server.join().expect("a server");
    let end = end.expect("a service").map_err(|over| over.to_string());
    assert_eq!(end, Err(Error::EPIPE.to_string()));
}
