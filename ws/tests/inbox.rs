pub mod common;

use dope::{queue, timer};
use dope_manifold::io;
use dope_test::ws;
use sark_ws::{inbox, role};

struct Peer<R: role::Role> {
    inbox: inbox::Inbox<R>,
    start: u32,
    out: Vec<u8>,
    now: timer::Tick,
    turn: dope_test::Turn,
}

#[derive(Debug, Eq, PartialEq)]
enum Heard {
    More,
    Message(sark_ws::Message<'static>),
    Pong(Vec<u8>),
    Full,
    Over(Option<sark_ws::Close>),
    Fault(sark_ws::Close),
}

impl<R: common::Side> Peer<R> {
    fn new(most: usize, room: u32) -> Self {
        use dope::timer::Span;
        Self {
            inbox: inbox::Inbox::new(R::pen(), most, room, Span::ms(10_000)),
            start: 0,
            out: Vec::new(),
            now: dope_test::Clock::tick(0),
            // what a peer has sent is kept, also where nothing is left to lend
            turn: dope_test::Turn::poor(),
        }
    }

    fn hear(&mut self, window: &mut [u8]) -> Heard {
        self.within(window, &mut [0; 131])
    }

    fn within(&mut self, window: &mut [u8], out: &mut [u8]) -> Heard {
        use sark_ws::inbox::Stop;
        let from = self.start as usize;
        let mut end = 0;
        let mut space = queue::Space::new(out, &mut end);
        let mut input = io::Input::new(&mut window[from..], self.start);
        let pass = self.turn.pass(self.now);
        let heard = match self
            .inbox
            .next(&mut input, &mut space, &io::Seen::from(&pass))
        {
            Ok(inbox::Next::More(_)) => Heard::More,
            Ok(inbox::Next::Whole) => self.inbox.take().map_or(Heard::More, Heard::Message),
            Ok(inbox::Next::Front(front)) => {
                let bytes = input.take(front.count()).expect("frame");
                use sark_ws::frame::Kind;
                if front.kind == Kind::Pong {
                    Heard::Pong(front.open(bytes).to_vec())
                } else {
                    match front.read(bytes) {
                        Ok(message) => Heard::Message(message.into_owned()),
                        Err(code) => Heard::Fault(code),
                    }
                }
            }
            Err(Stop::Full) => Heard::Full,
            Err(Stop::Over(code)) => Heard::Over(code),
            Err(Stop::Fault(code)) => Heard::Fault(code),
        };
        self.start = input.at();
        self.out.extend_from_slice(&out[..end as usize]);
        heard
    }
}

fn plain(most: usize) -> Peer<role::Client> {
    Peer::new(most, 1 << 14)
}

fn text(text: &str) -> Heard {
    Heard::Message(sark_ws::Message::Text(text.to_owned().into()))
}

#[test]
fn window() {
    let mut peer = Peer::<role::Server>::new(65536, 11);
    let mut wire = *b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58";
    for end in 0..wire.len() {
        assert_eq!(peer.hear(&mut wire[..end]), Heard::More);
        assert_eq!(peer.start, 0);
    }
    assert_eq!(peer.hear(&mut wire), text("Hello"));
    let mut peer = Peer::<role::Server>::new(65536, 10);
    let mut wire = *b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58";
    assert_eq!(peer.hear(&mut wire[..8]), Heard::More);
    assert_eq!(peer.start, 8);
    assert_eq!(peer.hear(&mut wire), text("Hello"));
}

#[test]
fn parts() {
    let mut peer = plain(65536);
    let mut wire = *b"\x01\x03Hel\x8a\x05Hello\x00\x00\x80\x02lo\x82\x00";
    assert_eq!(peer.hear(&mut wire), Heard::Pong(b"Hello".to_vec()));
    assert_eq!(peer.hear(&mut wire), text("Hello"));
    let empty = Heard::Message(sark_ws::Message::Binary(Vec::new().into()));
    assert_eq!(peer.hear(&mut wire), empty);
    assert_eq!(peer.hear(&mut wire), Heard::More);
}

#[test]
fn pings() {
    let mut peer = Peer::<role::Server>::new(65536, 1 << 14);
    let mut wire = *b"\x89\x83\x01\x01\x01\x01`cb\x89\x80aaaa\x81\x81\0\0\0\0a";
    assert_eq!(peer.within(&mut wire, &mut [0; 4]), Heard::Full);
    assert_eq!((peer.start, peer.out.len()), (0, 0));
    assert_eq!(peer.hear(&mut wire), text("a"));
    assert_eq!(peer.out, b"\x8a\x03abc\x8a\x00");
    let mut peer = plain(65536);
    let mut wire = *b"\x89\x03abc\x81\x01a";
    assert_eq!(peer.within(&mut wire, &mut [0; 8]), Heard::Full);
    assert_eq!((peer.start, peer.out.len()), (0, 0));
    assert_eq!(peer.within(&mut wire, &mut [0; 9]), text("a"));
    let pong = <[u8; 9]>::try_from(peer.out).expect("a pong");
    assert_eq!(pong[..2], [0x8a, 0x83]);
    let body = [0, 1, 2].map(|n| pong[6 + n] ^ pong[2 + n]);
    assert_eq!(body, *b"abc");
}

fn pause<R: common::Side>() {
    let key = R::MASKED.then_some([9, 200, 0, 77]);
    let part = |code, body: &[u8]| ws::Frame::wire(code, body, key);
    let policy = Heard::Fault(sark_ws::Close::POLICY);
    let ping = part(0x89, b"");
    let body = [7; 40];
    let open = [part(2, &body[..20]), part(0x80, &body[20..])].concat();
    let whole = part(0x82, &body);
    for wire in [&open, &whole] {
        for size in 1..wire.len() {
            let mut wire = wire.clone();
            let mut peer = Peer::<R>::new(1000, 1 << 14);
            for ms in [1_000, 6_000, 10_999] {
                peer.now = dope_test::Clock::tick(ms);
                assert_eq!(peer.hear(&mut wire[..size]), Heard::More, "{size}");
            }
            peer.now = dope_test::Clock::tick(11_002);
            assert_eq!(peer.hear(&mut wire[..size]), policy, "{size}");
        }
        let mut wire = [&ping[..], wire, &wire[..5]].concat();
        let end = wire.len() - 5;
        let mut peer = Peer::<R>::new(1000, 1 << 14);
        for size in 1..end {
            peer.now = dope_test::Clock::tick(size as u64 * 9_000);
            assert_eq!(peer.hear(&mut wire[..size]), Heard::More, "{size}");
        }
        let message = Heard::Message(sark_ws::Message::Binary(body.to_vec().into()));
        peer.now = dope_test::Clock::tick(end as u64 * 9_000);
        assert_eq!(peer.hear(&mut wire[..end]), message);
        peer.now = dope_test::Clock::tick(100_000_000);
        assert_eq!(peer.hear(&mut wire[..end]), Heard::More);
        peer.now = dope_test::Clock::tick(200_000_000);
        assert_eq!(peer.hear(&mut wire), Heard::More);
        peer.now = dope_test::Clock::tick(200_009_000);
        assert_eq!(peer.hear(&mut wire), Heard::More);
        peer.now = dope_test::Clock::tick(200_010_002);
        assert_eq!(peer.hear(&mut wire), policy);
    }
}

#[test]
fn pauses() {
    pause::<role::Server>();
    pause::<role::Client>();
}

#[test]
fn kept() {
    let mut peer = plain(65536);
    let mut wire = *b"\x01\x01a\x80\x01b\x81\x01c";
    let mut input = io::Input::new(&mut wire, 0);
    let mut end = 0;
    let mut space = queue::Space::new(&mut [], &mut end);
    let turn = dope_test::Turn::new();
    let pass = turn.pass(peer.now);
    let seen = io::Seen::from(&pass);
    for _ in 0..3 {
        let next = peer.inbox.next(&mut input, &mut space, &seen);
        assert!(matches!(next, Ok(inbox::Next::Whole)));
    }
    let message = peer.inbox.take().expect("message");
    assert_eq!(message.text(), Some("ab"));
    assert_eq!(peer.inbox.take(), None);
    for _ in 0..3 {
        let next = peer.inbox.next(&mut input, &mut space, &seen);
        assert!(matches!(next, Ok(inbox::Next::Front(_))));
    }
}

/// a message that has come in parts is owed as long as its reader may wait with it
#[test]
fn owed() {
    use sark_ws::inbox::Near;
    const SIZE: usize = 700_000;
    let turn = dope_test::Turn::lends(1 << 20);
    let mut peer = Peer::<role::Client>::new(1 << 20, 1 << 14);
    let pass = turn.pass(peer.now);
    let seen = io::Seen::from(&pass);
    let has_room = || seen.lend(500_000).is_some();
    assert!(has_room());
    let mut end = 0;
    let mut space = queue::Space::new(&mut [], &mut end);
    let mut wire = [&[2, 127][..], &(SIZE as u64).to_be_bytes(), &[7; SIZE]].concat();
    wire.extend(*b"\x80\x00\x82\x01a");
    let mut input = io::Input::new(&mut wire, 0);
    let next = peer.inbox.next(&mut input, &mut space, &seen);
    assert!(matches!(next, Ok(inbox::Next::Whole)));
    let message = peer.inbox.take().expect("message");
    assert_eq!(message.bytes().len(), SIZE);
    assert!(!has_room(), "its reader waits with it");
    assert!(matches!(peer.inbox.near(&input), Near::More));
    let next = peer.inbox.next(&mut input, &mut space, &seen);
    assert!(matches!(next, Ok(inbox::Next::Front(_))));
    assert!(has_room(), "he has asked for the next one");
}

#[test]
fn most() {
    let large = Heard::Fault(sark_ws::Close::LARGE);
    let mut peer = plain(1);
    assert_eq!(peer.hear(&mut [2, 1, 0, 0x80, 1]), large);
    assert_eq!(plain(0).hear(&mut [0x81, 1]), large);
    assert_eq!(plain(124).hear(&mut [0x81, 125]), large);
    assert_eq!(plain(125).hear(&mut [0x81, 125]), Heard::More);
    assert_eq!(plain(4096).hear(&mut [0x82, 126, 16, 1]), large);
    let empty = Heard::Message(sark_ws::Message::Binary(Vec::new().into()));
    assert_eq!(plain(0).hear(&mut [0x82, 0]), empty);
}

#[test]
fn ends() {
    let mut peer = Peer::<role::Server>::new(9, 1 << 14);
    let mut wire = *b"\x88\x85\0\0\0\0\x03\xe8bye";
    assert_eq!(peer.within(&mut wire, &mut [0; 6]), Heard::Full);
    let code = Some(sark_ws::Close::NORMAL);
    assert_eq!(peer.hear(&mut wire), Heard::Over(code));
    assert_eq!(peer.out, b"\x88\x05\x03\xe8bye");
    assert_eq!(plain(9).hear(&mut [0x88, 0]), Heard::Over(None));
}

#[test]
fn close() -> Result<(), sark_ws::Close> {
    assert_eq!(sark_ws::Close::read(b"")?, (None, ""));
    assert_eq!(sark_ws::Close::read(&[0]), Err(sark_ws::Close::PROTOCOL));
    let reason = "€".repeat(41);
    let body = [&[3, 232][..], reason.as_bytes()].concat();
    assert_eq!(
        sark_ws::Close::read(&body)?,
        (Some(sark_ws::Close::NORMAL), &*reason)
    );
    assert_eq!(
        sark_ws::Close::read(&body[..124]),
        Err(sark_ws::Close::TEXT)
    );
    for code in 0..=u16::MAX {
        let read = sark_ws::Close::read(&code.to_be_bytes())
            .map(|(code, _)| code.map(sark_ws::Close::bytes));
        if matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999) {
            assert_eq!(read, Ok(Some(code.to_be_bytes())));
        } else {
            assert_eq!(read, Err(sark_ws::Close::PROTOCOL));
        }
    }
    Ok(())
}

#[test]
fn texts() {
    for bytes in [
        b"\xed\xa0\x80".as_slice(),
        b"\xc0\xaf",
        b"\xe0\x80\x80",
        b"\xf0\x90",
        b"\xf4\x90\x80\x80",
        b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\xff",
    ] {
        let wrong = Heard::Fault(sark_ws::Close::TEXT);
        let mut wire = vec![0x81, bytes.len() as u8];
        wire.extend_from_slice(bytes);
        assert_eq!(plain(125).hear(&mut wire), wrong);
        assert_eq!(plain(100).hear(&mut wire), wrong);
        let mut wire = vec![1, 1, bytes[0], 0x80, bytes.len() as u8 - 1];
        wire.extend_from_slice(&bytes[1..]);
        assert_eq!(plain(125).hear(&mut wire), wrong);
        wire[0] = 2;
        let whole = Heard::Message(sark_ws::Message::Binary(bytes.to_vec().into()));
        assert_eq!(plain(125).hear(&mut wire), whole);
    }
}

fn verdict<R: common::Side>() {
    let key = R::MASKED.then_some([9, 200, 0, 77]);
    let other = (!R::MASKED).then_some([9, 200, 0, 77]);
    let mark = if R::MASKED { 128 } else { 0 };
    let part = |code, body: &[u8]| ws::Frame::wire(code, body, key);
    let protocol = Heard::Fault(sark_ws::Close::PROTOCOL);
    let wrong = Heard::Fault(sark_ws::Close::TEXT);
    let large = Heard::Fault(sark_ws::Close::LARGE);
    let long = (1 << 16) - 1u64;
    let cases = [
        (vec![ws::Frame::wire(0x81, b"a", other)], &protocol),
        (
            vec![part(1, b"a"), ws::Frame::wire(0x80, b"a", other)],
            &protocol,
        ),
        (vec![part(0xc1, b"a")], &protocol),
        (vec![part(0xa2, b"a")], &protocol),
        (vec![part(0x91, b"a")], &protocol),
        (vec![part(0x83, b"a")], &protocol),
        (vec![part(0x8b, b"")], &protocol),
        (vec![part(9, b"a")], &protocol),
        (vec![part(0x8a, &[0; 126])], &protocol),
        (vec![part(0x88, &[3; 126])], &protocol),
        (
            vec![vec![0x82, mark | 126, 0, 125], vec![0; 129]],
            &protocol,
        ),
        (
            vec![vec![0x82, mark | 127], long.to_be_bytes().to_vec()],
            &protocol,
        ),
        (vec![vec![0x82, mark | 127, 128], vec![0; 11]], &protocol),
        (vec![part(0x80, b"a")], &protocol),
        (vec![part(1, b"a"), part(0x81, b"b")], &protocol),
        (vec![part(2, b""), part(2, b"")], &protocol),
        (vec![part(0x88, b"\x03")], &protocol),
        (vec![part(0x88, b"\x03\xed")], &protocol),
        (vec![part(0x88, b"\x03\xe8\xff")], &wrong),
        (vec![part(0x81, b"\xe2\x82")], &wrong),
        (
            vec![part(1, b"\xe2"), part(0, b""), part(0x80, b"\x28")],
            &wrong,
        ),
        (vec![part(0x82, &[0; 1001])], &large),
        (vec![part(2, &[0; 999]), part(0x80, b"ab")], &large),
    ];
    for (number, (parts, wanted)) in cases.iter().enumerate() {
        let wire = parts.concat();
        for cut in 0..=wire.len() {
            let mut wire = wire.clone();
            let mut peer = Peer::<R>::new(1000, 1 << 14);
            let ends = if cut == wire.len() {
                (0..=cut).collect()
            } else {
                vec![cut, wire.len()]
            };
            let mut heard = ends.iter().map(|end| peer.hear(&mut wire[..*end]));
            let first = heard.find(|heard| *heard != Heard::More);
            assert_eq!(first.as_ref(), Some(*wanted), "case {number}, cut {cut}");
            assert_eq!(peer.out, b"");
        }
    }
}

#[test]
fn verdicts() {
    verdict::<role::Server>();
    verdict::<role::Client>();
}

fn cuts<R: common::Side>() {
    use dope_test::Dice;
    let mut dice = Dice(31);
    let text = "🦀αβ가z".repeat(40);
    let mut wire = Vec::new();
    let mut model = Vec::new();
    for turn in 0..60_000 {
        let is_text = turn & 1 == 0;
        let size = dice.roll(41) * 12;
        let mut peer = Peer::<R>::new(size.max(dice.roll(200)), 14 + dice.roll(300) as u32);
        wire.clear();
        model.clear();
        let mut pings = 0;
        let mut first = if is_text { 1 } else { 2 };
        loop {
            if dice.is_hit(20) {
                wire.extend(ws::Frame::wire(0x89, &[pings], R::MASKED.then_some([0; 4])));
                pings += 1;
            }
            let len = (dice.roll(300) + 1).min(size - model.len());
            let part = &text.as_bytes()[model.len()..][..len];
            model.extend_from_slice(part);
            let is_last = model.len() == size;
            let code = first | if is_last { 128 } else { 0 };
            first = 0;
            let key = dice.word() as u32;
            let key = R::MASKED.then(|| key.to_le_bytes());
            wire.extend(ws::Frame::wire(code, part, key));
            if is_last {
                break;
            }
        }
        let mut end = 0;
        loop {
            end = (end + dice.roll(190) + 1).min(wire.len());
            match peer.hear(&mut wire[..end]) {
                Heard::More => assert!(end < wire.len() || peer.start as usize != end),
                Heard::Message(message) => {
                    assert_eq!(message.text().is_some(), is_text);
                    assert_eq!(message.bytes(), model);
                    assert_eq!(peer.start as usize, wire.len());
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        let width = if R::MASKED { 3 } else { 7 };
        assert_eq!(peer.out.len(), usize::from(pings) * width);
        for (n, pong) in (0..).zip(peer.out.chunks(width)) {
            let mask = if R::MASKED { 0 } else { pong[2] };
            assert_eq!((pong[0], pong[width - 1] ^ mask), (0x8a, n));
        }
    }
}

#[test]
fn masked() {
    cuts::<role::Server>();
}

#[test]
fn bare() {
    cuts::<role::Client>();
}
