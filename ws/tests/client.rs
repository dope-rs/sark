pub mod common;

use dope::{queue, timer, wake};
use dope_manifold::{conn, desk, worker};
use dope_test::ws;
use dope_tls::rustls;
use o3::proof::region;
use sark_ws::{ask, client, frame, role};
use std::{
    io::{self, Read as _},
    net, num, time,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Plain,
    Tls,
    Drip,
    /// other answers go before the one to the upgrade
    Hint,
    Deny(u16),
    /// this of the answer is changed into that, which is this fault
    Bad(&'static str, &'static str, client::Fault),
    Invalid(ask::Wrong),
    Field(&'static str),
    Late,
    Sizes,
    Text,
    Halt,
    Full,
    Clock,
    Crowd,
    Front,
    /// 200 messages in one landing, over TLS or not
    Row(bool),
    /// long messages, many windows of them at once, in records of so many bytes
    Short(usize),
}

const SIZES: [usize; 9] = [0, 1, 125, 126, 65535, 65536, 8192, 8193, 70000];

struct Law;

impl client::Law for Law {
    type Own = Option<dope_tls::Client>;
    const RX: usize = 8192;
    const TX: usize = 16384;
    const MOST: usize = 70000;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(10), timer::Span::ms(1000));
    const ANSWER: timer::Span = timer::Span::ms(2000);
}

struct Host<'d> {
    desk: dope_manifold::desk::Desk<'d, client::Pool<Law>>,
    case: Case,
    events: Vec<u8>,
    ends: Vec<(u32, client::Over)>,
    count: usize,
    /// when each message landed, and when it was heard
    times: Vec<[timer::Tick; 2]>,
    live: [bool; 3],
    wants: Wants<'d>,
}

struct Wants<'d> {
    due: timer::Due,
    is_busy: bool,
    bell: Option<wake::Wake<'d>>,
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, client::Pool<Law>> for Host<'d> {
    fn desk(&mut self) -> &mut dope_manifold::desk::Desk<'d, client::Pool<Law>> {
        &mut self.desk
    }
}

impl<'d> client::Hear<'d, ()> for Host<'d> {
    type Law = Law;
    type Tls = dope_tls::Rustls;

    fn is_busy(&self) -> bool {
        self.wants.is_busy
    }

    fn tls(&mut self, _: client::At) -> Option<dope_tls::Client> {
        self.desk.own.app.take()
    }

    fn ask<'a>(
        &mut self,
        at: client::At,
        out: client::Ask<'a>,
    ) -> Result<ask::Lines<'a>, ask::Wrong> {
        use std::mem::replace;
        assert_eq!(at.crowd, 0);
        assert!(!replace(&mut self.live[at.number as usize], true));
        match self.case {
            Case::Invalid(ask::Wrong::Path) => out.get("localhost", "/%zz"),
            Case::Invalid(ask::Wrong::Host) => out.get("bad\r\nheader", "/ws"),
            Case::Field(name) => out
                .get("localhost", "/ws")?
                .header("X-Key", "private")?
                .header(name, "private"),
            Case::Invalid(_) => out.get("localhost", &"/".repeat(65536)),
            Case::Drip => out
                .get("localhost", "/ws")?
                .header("X-Key", "one\r\ntwo")?
                .header("User-Agent", "browser")?
                .header("X-None", None::<&str>),
            _ => out.get("localhost", "/ws"),
        }
    }

    fn hear(
        &mut self,
        at: client::At,
        now: timer::Tick,
        wake: wake::Wake<'d>,
        news: client::News<'_>,
        say: &mut client::Say<'_>,
    ) -> client::Flow {
        use std::borrow::Cow;
        assert!(self.live[at.number as usize] && !self.wants.is_busy);
        match (self.case, news) {
            (Case::Late | Case::Deny(_) | Case::Bad(..) | Case::Invalid(_) | Case::Field(_), _) => {
                panic!("unexpected upgrade")
            }
            (Case::Clock, client::News::Open) => {
                self.wants.due = now.after(timer::Span::ms(40));
                self.events.push(0);
            }
            (Case::Clock, client::News::Pong(b"")) => {
                assert_eq!(self.events, [0, 4]);
                self.wants.due = now.after(timer::Span::ms(1000));
                wake.wake();
            }
            (Case::Crowd, client::News::Open) => {
                if at.number == 0 {
                    self.wants.bell = Some(wake);
                }
                say.binary(&[at.number as u8]).expect("id");
            }
            (Case::Crowd, client::News::Message { message, .. }) => match message.bytes() {
                b"renew" => return client::Flow::Renew,
                b"yield" => {
                    self.wants.bell.expect("wake").wake();
                    say.text("first").expect("first");
                    self.wants.is_busy = true;
                }
                b"after" => {
                    assert_eq!(self.events, [4]);
                    say.text("last").expect("last");
                }
                b"still" => say.text("yes").expect("still up"),
                _ => panic!("crowd"),
            },
            (Case::Front, client::News::Open) => {}
            (Case::Front, client::News::Message { message, .. }) => {
                let last = self
                    .events
                    .iter()
                    .rev()
                    .find(|last| **last >> 4 == at.number as u8);
                let next = last.map_or(1, |last| (last & 15) + 1);
                assert_eq!(message.bytes(), [next]);
                self.events.push((at.number as u8) << 4 | next);
                self.wants.is_busy = true;
            }
            (Case::Full, client::News::Open) => {
                assert!(say.binary(&[0; 65536]).is_err());
                while say.binary(&[8; 1024]).is_ok() {
                    self.count += 1;
                }
                while say.text("x").is_ok() {}
            }
            (Case::Full, client::News::Message { message, .. }) => {
                assert_eq!(message.text(), Some("last"));
                say.text("ok").expect("after pong");
            }
            (_, client::News::Open) => self.events.push(0),
            (Case::Row(_), client::News::Message { landed, .. }) => self.times.push([landed, now]),
            (Case::Short(_), client::News::Message { message, .. }) => {
                self.count += 1;
                assert_eq!(message.bytes(), [self.count as u8; 60_000]);
            }
            (Case::Sizes, client::News::Message { message, .. }) => match message {
                sark_ws::Message::Binary(bytes) => {
                    let len = SIZES[self.count];
                    assert_eq!(bytes.len(), len);
                    assert!(bytes.iter().enumerate().all(|(i, &b)| b == i as u8));
                    if len < 8192 {
                        assert!(matches!(bytes, Cow::Borrowed(_)));
                    }
                    self.count += 1;
                }
                sark_ws::Message::Text(text) => {
                    assert_eq!(text, "a€");
                    self.events.push(1);
                }
            },
            (Case::Sizes, client::News::Pong(b"hello")) => self.events.push(2),
            (
                _,
                client::News::Message {
                    message: sark_ws::Message::Binary(Cow::Borrowed([n])),
                    ..
                },
            ) => self.events.push(*n),
            _ => panic!("unexpected event"),
        }
        client::Flow::Go(self.wants.due)
    }

    fn call(
        &mut self,
        at: client::At,
        now: timer::Tick,
        _: wake::Wake<'d>,
        say: &mut client::Say<'_>,
    ) -> client::Flow {
        assert!(self.live[at.number as usize]);
        self.events.push(4);
        match (self.case, self.events.as_slice()) {
            (Case::Clock, [0, 4]) => {
                assert!(self.wants.due.is_past(now));
                say.ping(b"now").expect("ping");
                client::Flow::Go(timer::Due::NONE)
            }
            (Case::Clock, [0, 4, 4]) => {
                assert!(!self.wants.due.is_past(now));
                client::Flow::Close(sark_ws::Close::NORMAL)
            }
            (Case::Crowd, [4]) => {
                assert_eq!(at.number, 0);
                self.wants.is_busy = false;
                say.ping(b"now").expect("ping");
                client::Flow::Go(self.wants.due)
            }
            _ => panic!("unexpected call"),
        }
    }

    fn over(&mut self, at: client::At, why: client::Over) {
        use std::mem::take;
        assert!(take(&mut self.live[at.number as usize]));
        self.ends.push((at.number, why));
    }
}

struct Run {
    addr: net::SocketAddr,
    case: Case,
    tls: Option<dope_tls::Client>,
    rows: num::NonZeroU32,
}

impl queue::Start for Run {
    type Store = (conn::Rooms, wake::Bell);
    type Bed<'d> = conn::Bed<'d, client::Link<'d, Host<'d>, ()>, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        seed: region::Sprout<'d, ()>,
        (rooms, bell): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope::random::{Domain, Salt, Seed};
        use dope_manifold::{chore::Idle, worker::Worker};
        use sark_ws::client::Own;
        let key = Seed::from_bytes([7; 16]);
        let salt = Salt::from_seed(&key, Domain::new(*b"testdesk", 0));
        let own = Own::new(
            self.tls,
            Salt::from_seed(&key, Domain::new(*b"testlink", 0)),
        );
        let (mut desk, dial) = dope_manifold::desk::Desk::open(seed, 1, salt, own);
        let group = desk.group(0).expect("group");
        group.hold(&mut desk, self.rows.get());
        group.aim(&mut desk, &[(&self.addr).into()], None);
        let mut host = Host {
            desk,
            case: self.case,
            events: Vec::new(),
            ends: Vec::new(),
            live: [false; 3],
            count: 0,
            times: Vec::new(),
            wants: Wants {
                due: timer::Due::NONE,
                is_busy: false,
                bell: None,
            },
        };
        let kinds = rooms.mount(bed, ring, dial, &mut host).expect("mount");
        let mut work = Worker {
            ring,
            bell,
            host,
            kinds,
        };
        let mut idle = Idle::NEW;
        let begun = work.ring.now();
        loop {
            let now = work.ring.now();
            let most = if self.case == Case::Halt { 15 } else { 5 };
            assert!(now.since(begun).get() < most * 1000, "timeout");
            let due = work
                .step(now, &mut idle)
                .expect("step")
                .continue_value()
                .expect("idle");
            let host = &mut work.host;
            if self.case == Case::Front {
                host.wants.is_busy = false;
                if host.ends.len() == 2 {
                    assert_eq!(host.events.len(), 6);
                    return;
                }
            } else if self.case == Case::Crowd {
                if host.ends.len() == 5 {
                    assert_eq!(host.ends[0].0, 1);
                    assert_eq!(host.ends[1], (0, client::Over::Closed(None)));
                    assert_eq!(host.events, [4]);
                    return;
                }
            } else if let [(0, why)] = host.ends.as_slice() {
                let code = match self.case {
                    Case::Late => {
                        assert_eq!(*why, client::Over::Fault(client::Fault::Late));
                        return;
                    }
                    Case::Deny(n) => {
                        use sark::Status;
                        assert_eq!(
                            *why,
                            client::Over::Refused(Status::from_u16(n).expect("status"))
                        );
                        return;
                    }
                    Case::Bad(old, new, fault) => {
                        assert_eq!(*why, fault.into(), "{old:?} => {new:?}");
                        return;
                    }
                    Case::Invalid(wrong) => {
                        assert_eq!(*why, client::Fault::Ask(wrong).into());
                        return;
                    }
                    Case::Field(_) => {
                        assert_eq!(*why, client::Fault::Ask(ask::Wrong::Field).into());
                        assert!(!format!("{why:?} {why}").contains("private"));
                        return;
                    }
                    Case::Text => sark_ws::Close::TEXT,
                    Case::Halt => {
                        assert!(now.since(begun).get() >= 10_000);
                        sark_ws::Close::POLICY
                    }
                    Case::Sizes => {
                        assert_eq!(host.count, SIZES.len());
                        assert_eq!(host.events, [0, 1, 2]);
                        sark_ws::Close::LARGE
                    }
                    other => {
                        match other {
                            Case::Clock => assert_eq!(host.events, [0, 4, 4]),
                            Case::Full => assert!(host.count > 0),
                            Case::Short(_) => assert_eq!(host.count, 5),
                            Case::Row(_) => {
                                let [landed, heard] = host.times[0];
                                assert_eq!((host.times.len(), heard), (200, landed));
                                assert!(host.times.iter().all(|[one, _]| *one == landed));
                                assert!(host.times[199][1] > landed, "heard in a later pass");
                            }
                            _ => assert_eq!(host.events, [0, 1, 2, 3]),
                        }
                        sark_ws::Close::NORMAL
                    }
                };
                assert_eq!(*why, client::Over::Closed(Some(code)));
                return;
            }
            work.ring
                .enter(now, due.min(now.until(timer::Span::ms(100))));
        }
    }
}

fn request(peer: &mut impl io::Read, lines: bool) -> common::Asked {
    let asked = common::Asked::read(peer);
    let key = asked.key();
    let extra = if lines {
        "X-Key: one  two\r\nUser-Agent: browser\r\n"
    } else {
        ""
    };
    assert_eq!(
        asked.0,
        format!(
            "GET /ws HTTP/1.1\r\nHost: localhost\r\nAccept: */*\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\nConnection: Upgrade\r\n{extra}\r\n"
        )
    );
    asked
}

/// a yes in other words than ours
fn answer(asked: &common::Asked) -> String {
    let yes = asked.yes();
    let (_, accept) = yes.split_once("accept: ").expect("accept");
    format!(
        "HTTP/1.1 101 Yes\r\nUpgrade: WebSocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Accept: {accept}"
    )
}

fn wire(kind: frame::Kind, data: &[u8]) -> Vec<u8> {
    ws::Frame::wire(0x80 | kind as u8, data, None)
}

fn read(peer: &mut impl io::Read) -> (frame::Kind, Vec<u8>) {
    let ours = ws::Frame::read(peer).expect("a frame");
    assert!(ours.mask.is_some());
    let kind = match ours.code {
        0x81 => frame::Kind::Text,
        0x82 => frame::Kind::Binary,
        0x88 => frame::Kind::Close,
        0x89 => frame::Kind::Ping,
        0x8a => frame::Kind::Pong,
        code => panic!("{code}"),
    };
    (kind, ours.body)
}

fn send(peer: &mut impl io::Write, data: &[u8]) {
    peer.write_all(data).expect("write");
    peer.flush().expect("flush");
}

/// it says nothing more and has ended
fn gone(peer: &mut impl io::Read) {
    use std::io::ErrorKind;
    match peer.read(&mut [0]) {
        Ok(0) => {}
        Err(cause) if cause.kind() == ErrorKind::ConnectionReset => {}
        said => panic!("{said:?}"),
    }
}

fn script(mut peer: impl io::Read + io::Write, case: Case) {
    use std::thread::sleep;
    let answer = answer(&request(&mut peer, case == Case::Drip));
    let mut bytes = answer.as_bytes().to_vec();
    if case == Case::Hint {
        let front = "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n";
        bytes.splice(..0, front.bytes());
    }
    let code = match case {
        Case::Late => return gone(&mut peer),
        Case::Deny(status) => {
            send(
                &mut peer,
                format!("HTTP/1.1 {status} Fail\r\n\r\n").as_bytes(),
            );
            return;
        }
        Case::Bad(old, new, _) => {
            assert!(answer.contains(old));
            send(&mut peer, answer.replace(old, new).as_bytes());
            return;
        }
        Case::Clock => {
            send(&mut peer, &bytes);
            assert_eq!(read(&mut peer), (frame::Kind::Ping, b"now".to_vec()));
            bytes = wire(frame::Kind::Pong, b"");
            sark_ws::Close::NORMAL
        }
        Case::Text => {
            bytes.extend(wire(frame::Kind::Text, &[0xff]));
            sark_ws::Close::TEXT
        }
        Case::Halt => {
            bytes.extend([2, 3, 1, 1]);
            sark_ws::Close::POLICY
        }
        Case::Sizes => {
            send(&mut peer, &bytes);
            for len in SIZES {
                let data = (0..len).map(|i| i as u8).collect::<Vec<_>>();
                let body = wire(frame::Kind::Binary, &data);
                for b in &body[..body.len() - len] {
                    send(&mut peer, &[*b]);
                    sleep(time::Duration::from_millis(1));
                }
                send(&mut peer, &data);
            }
            bytes = wire(frame::Kind::Text, &[b'a', 0xe2]);
            bytes[0] &= 127;
            bytes.extend(wire(frame::Kind::Ping, b"hello"));
            bytes.extend(wire(frame::Kind::More, &[0x82, 0xac]));
            bytes.extend(wire(frame::Kind::Pong, b"hello"));
            bytes.extend([0x82, 127, 0, 0, 0, 0, 0, 1, 17, 113]);
            sark_ws::Close::LARGE
        }
        Case::Full => {
            bytes.extend(wire(frame::Kind::Ping, &[4; 125]));
            bytes.extend(wire(frame::Kind::Text, b"last"));
            sark_ws::Close::NORMAL
        }
        Case::Short(_) => {
            for n in 1..=5 {
                bytes.extend(wire(frame::Kind::Binary, &[n; 60_000]));
            }
            sark_ws::Close::NORMAL
        }
        _ => {
            if case == Case::Drip {
                for byte in bytes.drain(..) {
                    send(&mut peer, &[byte]);
                    sleep(time::Duration::from_millis(1));
                }
            }
            let count = if matches!(case, Case::Row(_)) { 200 } else { 3 };
            for n in 1..=count {
                bytes.extend(wire(frame::Kind::Binary, &[n]));
            }
            sark_ws::Close::NORMAL
        }
    };
    if !matches!(case, Case::Clock | Case::Sizes | Case::Text | Case::Halt) {
        bytes.extend(wire(frame::Kind::Close, &code.bytes()));
        bytes.extend(wire(frame::Kind::Pong, b"late"));
        bytes.extend(wire(frame::Kind::Binary, b"late"));
    }
    send(&mut peer, &bytes);
    if case == Case::Sizes {
        assert_eq!(read(&mut peer), (frame::Kind::Pong, b"hello".to_vec()));
    } else if case == Case::Full {
        loop {
            let (kind, data) = read(&mut peer);
            match kind {
                frame::Kind::Binary => assert_eq!(data, [8; 1024]),
                frame::Kind::Text => assert_eq!(data, b"x"),
                frame::Kind::Pong => {
                    assert_eq!(data, [4; 125]);
                    break;
                }
                _ => panic!("unexpected frame"),
            }
        }
        assert_eq!(read(&mut peer), (frame::Kind::Text, b"ok".to_vec()));
    }
    assert_eq!(read(&mut peer), (frame::Kind::Close, code.bytes().to_vec()));
}

fn accept(listen: &net::TcpListener) -> net::TcpStream {
    let peer = listen.accept().expect("accept").0;
    peer.set_read_timeout(Some(time::Duration::from_secs(15)))
        .expect("timeout");
    peer.set_nodelay(true).expect("nodelay");
    peer
}

fn join(listen: &net::TcpListener, keys: &mut Vec<String>) -> (u8, net::TcpStream) {
    let mut peer = accept(listen);
    let asked = request(&mut peer, false);
    let key = asked.key().to_owned();
    assert!(!keys.contains(&key));
    keys.push(key);
    send(&mut peer, answer(&asked).as_bytes());
    let (kind, data) = read(&mut peer);
    assert_eq!(kind, frame::Kind::Binary);
    assert_eq!(data.len(), 1);
    (data[0], peer)
}

fn crowd(listen: net::TcpListener) {
    let mut keys = Vec::new();
    let mut all = [(); 3].map(|()| join(&listen, &mut keys));
    all.sort_by_key(|(id, _)| *id);
    let [(a, mut first), (b, lost), (c, mut last)] = all;
    assert_eq!([a, b, c], [0, 1, 2]);
    drop(lost);
    let (b, mut second) = join(&listen, &mut keys);
    assert_eq!(b, 1);
    let mut pair = wire(frame::Kind::Text, b"yield");
    pair.extend(wire(frame::Kind::Text, b"after"));
    send(&mut last, &pair);
    assert_eq!(read(&mut last), (frame::Kind::Text, b"first".to_vec()));
    assert_eq!(read(&mut first), (frame::Kind::Ping, b"now".to_vec()));
    assert_eq!(read(&mut last), (frame::Kind::Text, b"last".to_vec()));
    send(&mut first, &wire(frame::Kind::Text, b"renew"));
    assert_eq!(first.read(&mut [0]).expect("retired"), 0);
    let mut pair = wire(frame::Kind::Text, b"renew");
    pair.extend(wire(frame::Kind::Text, b"still"));
    send(&mut second, &pair);
    assert_eq!(read(&mut second), (frame::Kind::Text, b"yes".to_vec()));
    let (a, mut first) = join(&listen, &mut keys);
    assert_eq!(a, 0);
    for row in [&mut first, &mut second, &mut last] {
        send(row, &wire(frame::Kind::Close, &[]));
        assert_eq!(read(row), (frame::Kind::Close, vec![]));
    }
}

fn front(listen: &net::TcpListener) {
    let mut peers = [(); 2].map(|()| {
        let mut peer = accept(listen);
        let asked = request(&mut peer, false);
        send(&mut peer, answer(&asked).as_bytes());
        peer
    });
    let code = sark_ws::Close::NORMAL.bytes();
    let mut text: Vec<u8> = (1..=3)
        .flat_map(|n| wire(frame::Kind::Binary, &[n]))
        .collect();
    text.extend(wire(frame::Kind::Close, &code));
    for peer in &mut peers {
        send(peer, &text);
    }
    for peer in &mut peers {
        assert_eq!(read(peer), (frame::Kind::Close, code.to_vec()));
    }
}

fn cert(size: Option<usize>) -> (dope_tls::Client, rustls::ServerConnection) {
    use dope_test::Cert;
    use dope_tls::{
        Server, Trust,
        rustls::{
            RootCertStore, ServerConfig,
            pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
        },
    };
    let leaf = CertificateDer::from_pem_slice(Cert::TEXT.as_bytes()).expect("leaf");
    let key = PrivateKeyDer::from_pem_slice(Cert::KEY.as_bytes()).expect("key");
    let mut roots = RootCertStore::empty();
    roots.add(leaf.clone()).expect("root");
    let trust = Trust::Full(roots.into());
    let config = dope_tls::Client::config(trust, &[b"http/1.1"], None).expect("config");
    let name = ServerName::try_from("localhost").expect("name");
    let client = dope_tls::Client::new(config, name);
    let mut server = ServerConfig::builder_with_provider(Server::provider().into())
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![leaf], key)
        .expect("chain");
    server.max_fragment_size = size;
    (
        client,
        rustls::ServerConnection::new(server.into()).expect("server"),
    )
}

fn run(case: Case) {
    use dope_sys::ring::{Depth, Plan};
    let listen = net::TcpListener::bind("127.0.0.1:0").expect("listen");
    let rows = match case {
        Case::Crowd => 3,
        Case::Front => 2,
        _ => 1,
    };
    let rows = num::NonZeroU32::new(rows).expect("rows");
    let (tls, server) = match case {
        Case::Tls | Case::Row(true) => Some(cert(None)),
        Case::Short(size) => Some(cert(Some(size))),
        _ => None,
    }
    .unzip();
    let run = Run {
        addr: listen.local_addr().expect("address"),
        case,
        tls,
        rows,
    };
    use std::thread::spawn;
    let peer = spawn(move || {
        if matches!(case, Case::Invalid(_) | Case::Field(_)) {
            gone(&mut accept(&listen));
        } else if case == Case::Crowd {
            crowd(listen);
        } else if case == Case::Front {
            front(&listen);
        } else if let Some(server) = server {
            use dope_tls::rustls::StreamOwned;
            script(StreamOwned::new(server, accept(&listen)), case);
        } else {
            script(accept(&listen), case);
        }
    });
    let plan = Plan {
        entries: Depth::fixed::<64>(),
        returns: Depth::fixed::<128>(),
        files: rows.checked_add(1).expect("files"),
    };
    let rooms = conn::Rooms::new::<client::Link<'_, Host<'_>, ()>>(rows).expect("rooms");
    queue::Ring::mount(&plan, &mut (rooms, wake::Bell::new().expect("bell")), run).expect("ring");
    peer.join().expect("peer");
}

#[test]
fn halt() {
    run(Case::Halt);
}

#[test]
fn messages() {
    run(Case::Plain);
    run(Case::Drip);
    run(Case::Hint);
}

#[test]
fn refused() {
    for status in [403, 429, 500, 200, 302] {
        run(Case::Deny(status));
    }
}

#[test]
fn wrong() {
    use sark::Refusal;
    let twice = client::Fault::Wire(Refusal::Bad);
    for (old, new, fault) in [
        ("Accept: ", "Accept: wrong", client::Fault::Upgrade),
        (
            "Accept: ",
            "Accept: bad\r\nSec-WebSocket-Accept: ",
            client::Fault::Upgrade,
        ),
        ("Sec-WebSocket-Accept", "Other", client::Fault::Upgrade),
        ("Upgrade: WebSocket\r\n", "", client::Fault::Upgrade),
        ("WebSocket\r", "other\r", client::Fault::Upgrade),
        ("Yes", "Yes\r\nUpgrade: websocket", twice),
        ("keep-alive", "close", client::Fault::Upgrade),
        (", Upgrade", "", client::Fault::Upgrade),
        (
            "Yes",
            "Yes\r\nSec-WebSocket-Extensions: x",
            client::Fault::Upgrade,
        ),
        (
            "Yes",
            "Yes\r\nSec-WebSocket-Protocol: x",
            client::Fault::Upgrade,
        ),
    ] {
        run(Case::Bad(old, new, fault));
    }
}

/// what cannot be asked for is not sent
#[test]
fn invalid() {
    for wrong in [ask::Wrong::Path, ask::Wrong::Host, ask::Wrong::Space] {
        run(Case::Invalid(wrong));
    }
}

#[test]
fn field() {
    for name in ["Connection", "host", "Sec-WebSocket-Key", "a b", ""] {
        run(Case::Field(name));
    }
}

#[test]
fn late() {
    run(Case::Late);
}

#[test]
fn frames() {
    run(Case::Sizes);
}

#[test]
fn text() {
    run(Case::Text);
}

#[test]
fn full() {
    run(Case::Full);
}

#[test]
fn clock() {
    run(Case::Clock);
}

#[test]
fn busy() {
    run(Case::Front);
}

#[test]
fn renew() {
    run(Case::Crowd);
}

#[test]
fn tls() {
    run(Case::Tls);
}

#[test]
fn short() {
    for size in [64, 500, 1400] {
        run(Case::Short(size));
    }
}

#[test]
fn landed() {
    run(Case::Row(false));
    run(Case::Row(true));
}

#[test]
fn parts() {
    let most = num::NonZeroUsize::new(1000).expect("size");
    let text = format!("a{}", "é".repeat(3000));
    for size in [0, 1, 999, 1000, 1001, 2000, 2001, 5600] {
        let text = &text[1 - size % 2..][..size];
        let mut keys = <role::Client as common::Side>::pen();
        let (mut socket, _) = client::Socket::new(keys.fork(), 0, 0);
        let mut out = b"before".to_vec();
        socket.parts(text, most, &mut out);
        let mut wire = out.strip_prefix(b"before").expect("what stood there");
        let count = size.div_ceil(1000).max(1);
        for at in 0..count {
            let first = if at == 0 { 1 } else { 0 };
            let code = if at + 1 == count { first | 128 } else { first };
            let body = &text.as_bytes()[at * 1000..size.min((at + 1) * 1000)];
            let frame = ws::Frame::read(&mut wire).expect("a frame");
            assert_eq!((frame.code, &*frame.body), (code, body), "{size} {at}");
            assert!(frame.mask.is_some());
        }
        assert!(wire.is_empty());
    }
}

#[test]
fn joined() -> Result<(), sark_ws::Close> {
    use dope::queue::Space;
    use dope_manifold::io::{Input, Seen};
    use dope_test::{Clock, Turn};
    use sark_ws::{
        inbox::{Inbox, Next},
        role::Server,
    };
    let text = "tie €".repeat(4000);
    let mut keys = <role::Client as common::Side>::pen();
    let (mut socket, _) = client::Socket::new(keys.fork(), 0, 0);
    let mut window = Vec::new();
    let most = num::NonZeroUsize::new(9999).expect("size");
    socket.parts(&text, most, &mut window);
    let mut own = Inbox::<Server>::new((), 1 << 20, 1 << 14, timer::Span::NEVER);
    let mut input = Input::new(&mut window, 0);
    let mut out = [0; 2];
    let mut none = 0;
    let mut space = Space::new(&mut out, &mut none);
    let turn = Turn::poor();
    let pass = turn.pass(Clock::tick(0));
    let next = own.next(&mut input, &mut space, &Seen::from(&pass));
    assert!(matches!(next, Ok(Next::Whole)));
    assert_eq!(own.take(), Some(sark_ws::Message::Text(text.into())));
    Ok(())
}
