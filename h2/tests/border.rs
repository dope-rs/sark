//! HTTP/2 behind TLS: which frame goes out in which record

pub mod common;

use dope::wake;
use dope_manifold::{
    io::{self, layer},
    keep,
};
use dope_test::{http2, play};
use dope_tls::rustls;
use sark::reply;
use std::{convert, ops};

type Inner = sark_h2::Server<common::Hand, Slow>;
type Wire<'d> = dope_tls::Wire<'d, dope_tls::Server<'d>, Safe>;

enum Slow {}

impl io::Pace for Slow {}

/// the server of HTTP/2, as it stands behind TLS
struct Safe(Inner);

impl<'d> layer::Secure<'d, dope_tls::Server<'d>> for Safe {
    fn tls(
        _: &mut Self::Host,
        hold: &mut dope_tls::Server<'d>,
        _: u8,
    ) -> Option<dope_tls::Server<'d>> {
        Some(hold.clone())
    }
}

impl<'d> io::Protocol<'d> for Safe {
    type Host = <Inner as io::Protocol<'d>>::Host;
    type Hold = dope_tls::Server<'d>;
    type Work = <Inner as io::Protocol<'d>>::Work;
    type Load = reply::Owed;
    type Error = convert::Infallible;

    const RX: usize = <Inner as io::Protocol<'d>>::RX;
    const TX: usize = <Inner as io::Protocol<'d>>::TX;
    const DUPLEX: bool = <Inner as io::Protocol<'d>>::DUPLEX;
    const FIRST: bool = <Inner as io::Protocol<'d>>::FIRST;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, from: io::Origin<'_>) -> Self {
        Self(Inner::start(from, None))
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        self.0.turn(io::Turn {
            hold: &mut (),
            work: turn.work,
            host: turn.host,
            io: turn.io,
        })
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        io::Protocol::late(&mut self.0, work)
    }

    fn has_moved(&mut self, took: bool) -> bool {
        io::Protocol::has_moved(&mut self.0, took)
    }
}

/// one connection in memory, and the peer at its other end
struct Row<'d> {
    host: <Inner as io::Protocol<'d>>::Host,
    talk: Wire<'d>,
    hold: dope_tls::Server<'d>,
    wire: play::Wire<'d>,
    work: <Inner as io::Protocol<'d>>::Work,
    message: keep::Message,
    peer: rustls::ClientConnection,
    /// what was said and not looked at yet, record by record
    said: Vec<Vec<u8>>,
}

fn make<'d, H, W: keep::Keep<'d, H>>(host: &mut H) -> W {
    W::make(host, &mut Default::default())
}

fn pair() -> (rustls::ServerConfig, rustls::ClientConnection) {
    use dope_test::Cert;
    use dope_tls::rustls::{
        ClientConfig, RootCertStore,
        crypto::aws_lc_rs::default_provider,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _},
        version::TLS13,
    };
    use std::sync::Arc;
    let cert = CertificateDer::from_pem_slice(Cert::TEXT.as_bytes()).expect("a certificate");
    let key = PrivateKeyDer::from_pem_slice(Cert::KEY.as_bytes()).expect("a key");
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).expect("a root");
    let provider = Arc::new(default_provider());
    let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&TLS13])
        .expect("TLS 1.3")
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .expect("a pair");
    server.enable_secret_extraction = true;
    let client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&TLS13])
        .expect("TLS 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = "localhost".try_into().expect("a name");
    let peer = rustls::ClientConnection::new(client.into(), name).expect("a client");
    (server, peer)
}

impl<'d> Row<'d> {
    /// the handshake is over, both sides have said their settings, all windows are wide but `window` of a stream
    fn new(bell: &'d wake::Bell, line: &'d dope_tls::Line<'d>, window: u32) -> Self {
        let (server, peer) = pair();
        let mut hold = dope_tls::Server::new(server, line);
        // its clock begins behind all moments of a case: another date would be another head
        let mut host = common::Hand::host(dope_test::Clock::tick(1 << 30));
        let from = io::Origin {
            door: 0,
            peer: None,
            alpn: None,
            leaf: None,
        };
        let mut wire = play::Wire::new(bell.wake(0), 1 << 18);
        let size = <Wire<'d> as io::Protocol<'d>>::TX;
        wire.output.bytes = vec![0; size].into_boxed_slice();
        let mut row = Self {
            talk: io::Protocol::open(&mut host, &mut hold, from),
            work: make(&mut host),
            host,
            hold,
            wire,
            message: keep::Message::default(),
            peer,
            said: Vec::new(),
        };
        for _ in 0..3 {
            row.go(0);
        }
        let wide = 0x3fff_0000u32.to_be_bytes();
        let rows = [&[0, 4], &window.to_be_bytes()[..], &[0, 5, 0, 0x40, 0, 0]].concat();
        row.tell(&[
            http2::Peer::PREFACE.to_vec(),
            http2::Peer::frame(4, 0, 0, &rows),
            http2::Peer::frame(4, 1, 0, b""),
            http2::Peer::frame(8, 0, 0, &wide),
        ]);
        row.go(0);
        assert_eq!(row.hear(), "S0(24) W0(4) | s0(0)");
        row
    }

    /// what the peer says next, in one landing
    fn tell(&mut self, frames: &[Vec<u8>]) {
        use std::io::Write as _;
        self.peer
            .writer()
            .write_all(&frames.concat())
            .expect("a record");
    }

    /// one turn at this moment, with all that was told before it; the peer takes what it wrote
    fn turn(&mut self, ms: u64) -> io::Step {
        let mut bytes = Vec::new();
        while self.peer.wants_write() {
            self.peer.write_tls(&mut bytes).expect("what he says");
        }
        self.wire.now = dope_test::Clock::tick(ms);
        self.wire.land(&bytes);
        self.wire.units = 16;
        let step = {
            let site = (&mut self.hold, &mut self.host);
            let (work, talk, mut wire) = (&mut self.work, &mut self.talk, self.wire.lend());
            let said = self.message.run(work, talk, site, &mut wire);
            let said = said.map_err(|_fault| "a fault").expect("a turn");
            said.pause.step
        };
        let bytes = self.wire.send();
        self.take(&bytes);
        step
    }

    /// and those that follow it without anything new
    fn go(&mut self, ms: u64) -> io::Step {
        loop {
            let step = self.turn(ms);
            if !matches!(step, io::Step::Room | io::Step::Stuck | io::Step::Spent) {
                return step;
            }
        }
    }

    fn take(&mut self, mut bytes: &[u8]) {
        use std::io::Read as _;
        while let [_, _, _, a, b, ..] = *bytes {
            let (mut record, rest) = bytes.split_at(5 + usize::from(u16::from_be_bytes([a, b])));
            bytes = rest;
            while !record.is_empty() {
                assert_ne!(self.peer.read_tls(&mut record).expect("a record"), 0);
            }
            let state = self.peer.process_new_packets().expect("a good record");
            let mut text = vec![0; state.plaintext_bytes_to_read()];
            self.peer.reader().read_exact(&mut text).expect("its text");
            if !text.is_empty() {
                self.said.push(text);
            }
        }
        assert!(bytes.is_empty());
    }

    /// the frames that were said, `+` where a head goes on, `.` where a stream ends, `|` between two records
    fn hear(&mut self) -> String {
        use std::mem::take;
        let records = take(&mut self.said).into_iter().map(|record| {
            let mut rest = record.as_slice();
            let mut frames = Vec::new();
            while let [_, a, b, kind, bits, c, d, e, f, ref tail @ ..] = *rest {
                let (body, more) = tail.split_at(usize::from(u16::from_be_bytes([a, b])));
                let id = u32::from_be_bytes([c, d, e, f]);
                let text = match (kind, bits & 1) {
                    (0, last) => {
                        format!("D{id}({}){}", body.len(), if last == 1 { "." } else { "" })
                    }
                    (1 | 9, _) => {
                        let name = if kind == 1 { 'H' } else { 'C' };
                        let more = if bits & 4 == 0 { "+" } else { "" };
                        format!("{name}{id}{more}")
                    }
                    (3, _) => format!("R{id}({})", body[3]),
                    (4, 1) => format!("s{id}({})", body.len()),
                    (4, _) => format!("S{id}({})", body.len()),
                    (8, _) => {
                        let more = u32::from_be_bytes(*body.first_chunk().expect("four letters"));
                        if id == 0 {
                            format!("W{id}({})", body.len())
                        } else {
                            format!("W{id}({more})")
                        }
                    }
                    _ => format!("?{kind}"),
                };
                frames.push(text);
                rest = more;
            }
            assert!(rest.is_empty(), "a frame lies in one record");
            frames.join(" ")
        });
        records.collect::<Vec<_>>().join(" | ")
    }
}

fn get(id: u32, path: &str) -> Vec<u8> {
    http2::Peer::head(id, 2, path, b"", true)
}

/// a request whose body goes on
fn post(id: u32, path: &str) -> Vec<u8> {
    http2::Peer::head(id, 3, path, b"", false)
}

fn data(id: u32, size: usize) -> Vec<u8> {
    http2::Peer::frame(0, 0, id, &vec![1; size])
}

fn more(id: u32, size: u32) -> Vec<u8> {
    http2::Peer::frame(8, 0, id, &size.to_be_bytes())
}

fn reset(id: u32) -> Vec<u8> {
    http2::Peer::frame(3, 0, id, &8u32.to_be_bytes())
}

/// two streams that are ready: behind a border the other one has its turn, in the order of the round
#[test]
fn turns() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 1 << 24);
    row.tell(&[get(1, "/doze?20000"), get(3, "/doze?1")]);
    assert_eq!(row.go(0), io::Step::Read);
    assert_eq!(row.go(20), io::Step::Rest);
    assert_eq!(row.hear(), "H1 D1(16301) | H3 D3(1). D1(3699).");
    row.tell(&[
        get(5, "/doze?100000"),
        get(7, "/doze?100000"),
        get(9, "/doze?1"),
    ]);
    row.go(20);
    assert_eq!(row.hear(), "");
    row.go(40);
    let said = "H5 D5(16354) | H7 D7(16354) | H9 D9(1). D5(16352) | D7(16203) \
        | D5(16375) | D7(16375) | D5(16375) | D7(16203) \
        | D5(16375) | D7(16375) | D5(16375) | D7(16203) | D5(1794). D7(2287).";
    assert_eq!(row.hear(), said);
}

/// one body: four records in each send, the fourth as long as the room that is left
#[test]
fn alone() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 1 << 24);
    row.tell(&[get(1, "/fill?300000")]);
    let sends = [
        "H1 D1(16299) | D1(16375) | D1(16375) | D1(16203)",
        "D1(16375) | D1(16375) | D1(16375) | D1(16203)",
        "D1(16375) | D1(16375) | D1(16375) | D1(16203)",
        "D1(16375) | D1(16375) | D1(16375) | D1(16203)",
        "D1(16375) | D1(16375) | D1(6014).",
    ];
    for (at, said) in sends.iter().enumerate() {
        let step = match at {
            4 => io::Step::Rest,
            _ => io::Step::Room,
        };
        assert_eq!(row.turn(0), step);
        assert_eq!(row.hear(), *said);
    }
}

/// a wire without records has no borders: a body goes on until all that may be written at once is full
#[test]
fn plain() {
    use crate::common::serve;
    let mut peer = http2::Peer::dial(serve::<4>()).expect("a connection");
    let wide = 0x3000_0000u32.to_be_bytes();
    peer.send(8, 0, 0, &wide).expect("a window for all");
    let rows = [&[0, 4][..], &wide].concat();
    peer.send(4, 0, 0, &rows).expect("a window for each");
    peer.take(4, 1, 0).expect("both are heard");
    peer.get(1, "/fill?300000").expect("a question");
    let head = peer.take(1, 4, 1).expect("a head");
    let mut sizes = vec![9 + head.len()];
    loop {
        let frame = peer.read().expect("a frame");
        assert_eq!((frame.kind, frame.id), (0, 1));
        sizes.push(9 + frame.body.len());
        if frame.bits == 1 {
            break;
        }
    }
    let most = 9 + 16_384;
    let pages = [
        vec![76, most, most, most, 16_025],
        [most, most, most, 16_101].repeat(3),
        vec![most, most, 6341],
    ];
    assert_eq!(sizes, pages.concat());
}

/// a head that is cut at a border goes on behind it, whoever else is ready and whatever lies there unread
#[test]
fn heads() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 100);
    row.tell(&[get(1, "/fill?1000")]);
    row.go(0);
    assert_eq!(row.hear(), "H1 D1(100)");
    row.tell(&[get(3, "/spill"), more(1, 900)]);
    row.go(0);
    assert_eq!(row.hear(), "H3+ | C3 D3(4). D1(900).");
    row.tell(&[get(5, "/doze?1000"), get(7, "/nod?5"), get(9, "/doze?1")]);
    row.go(0);
    row.tell(&[more(5, 900)]);
    row.go(20);
    assert_eq!(row.hear(), "H5 D5(100) H7+ | C7 D7(5). H9 D9(1). D5(900).");
}

/// a page that has slept and then finds no credit is not cut for it, one that never slept is
#[test]
fn asleep() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 0);
    row.tell(&[get(1, "/doze?5"), get(3, "/fill?5")]);
    for (ms, said) in [
        (0, "H3"),
        (20, "H1"),
        (30_000, ""),
        (30_001, "R3(8)"),
        (30_021, ""),
        (60_022, ""),
        (90_023, ""),
    ] {
        assert_eq!(row.go(ms), io::Step::Read);
        assert_eq!(row.hear(), said, "{ms}");
    }
    row.tell(&[more(1, 5)]);
    assert_eq!(row.go(90_024), io::Step::Rest);
    assert_eq!(row.hear(), "D1(5).");
}

/// an answer that ends before its request: the stream is let go, and nothing more is asked of the peer
#[test]
fn early() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 1000);
    row.tell(&[post(1, "/fill?2000"), data(1, 16_000)]);
    row.go(0);
    assert_eq!(row.hear(), "H1 D1(1000)");
    row.tell(&[data(1, 16_000), data(1, 16_000)]);
    row.go(0);
    assert_eq!(row.hear(), "W1(48000)", "it goes on, so the peer may too");
    row.tell(&[
        data(1, 16_000),
        data(1, 16_000),
        data(1, 16_000),
        more(1, 1000),
    ]);
    row.go(0);
    assert_eq!(row.hear(), "D1(1000). R1(0)");
    row.tell(&[
        post(3, "/fill?40000"),
        more(3, 100_000),
        data(3, 16_000),
        data(3, 16_000),
        data(3, 16_000),
    ]);
    row.go(0);
    let said = "H3 D3(1000) D3(15347) | D3(16375) | D3(7278). R3(0)";
    assert_eq!(row.hear(), said);
    row.tell(&[data(3, 16_000), get(5, "/ok")]);
    assert_eq!(row.go(0), io::Step::Rest);
    assert_eq!(row.hear(), "H5 D5(2).");
}

/// a stream that its peer gives up in the middle of its body says nothing more, the next one does
#[test]
fn given() {
    let (bell, line) = (wake::Bell::new().expect("a bell"), dope_tls::Line::new());
    let mut row = Row::new(&bell, &line, 70_000);
    row.tell(&[get(1, "/fill?200000"), get(3, "/doze?200000")]);
    row.go(0);
    let said = "H1 D1(16299) | D1(16375) | D1(16375) | D1(16203) | D1(4748)";
    assert_eq!(row.hear(), said);
    row.tell(&[reset(1), more(1, 65_000)]);
    row.go(0);
    assert_eq!(row.hear(), "");
    row.turn(20);
    let said = "H3 D3(16354) | D3(16375) | D3(16375) | D3(16203)";
    assert_eq!(row.hear(), said);
    row.tell(&[reset(3), get(5, "/ok")]);
    assert_eq!(row.go(20), io::Step::Rest);
    assert_eq!(row.hear(), "D3(4693) H5 D5(2).");
}
