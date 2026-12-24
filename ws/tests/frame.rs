pub mod common;

use dope::{queue, timer};
use dope_manifold::io;
use dope_test::ws;
use sark_ws::{frame, inbox, role};

type Front = (frame::Kind, Vec<u8>, usize);

fn read<R: common::Side>(wire: &mut [u8]) -> Result<(Option<Front>, usize), sark_ws::Close> {
    use sark_ws::inbox::Stop;
    let mut own = inbox::Inbox::<R>::new(R::pen(), 1 << 40, 1 << 14, timer::Span::NEVER);
    let mut end = 0;
    let mut window = [0; 256];
    let mut space = queue::Space::new(&mut window, &mut end);
    let mut input = io::Input::new(wire, 0);
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let front = match own.next(&mut input, &mut space, &io::Seen::from(&pass)) {
        Ok(inbox::Next::More(_)) => None,
        Err(Stop::Fault(code)) => return Err(code),
        Ok(inbox::Next::Whole) | Err(_) => return Err(sark_ws::Close::POLICY),
        Ok(inbox::Next::Front(front)) => {
            let kind = front.kind;
            let count = front.count();
            let bytes = input.take(count).expect("a whole frame");
            Some((kind, front.open(bytes).to_vec(), count))
        }
    };
    Ok((front, input.at() as usize))
}

#[test]
fn sizes() -> Result<(), sark_ws::Close> {
    let key = [13, 59, 113, 253];
    let data: Vec<_> = (0..70_000).map(|i| (i % 251) as u8).collect();
    let near = 0..=300;
    for size in near.chain([16_376, 16_377, 65_535, 65_536, 70_000]) {
        for (kind, code) in [
            (frame::Kind::Text, 0x81),
            (frame::Kind::Binary, 0x82),
            (frame::Kind::Pong, 0x8a),
        ] {
            if code == 0x8a && size > 125 {
                continue;
            }
            let body = &data[..size];
            let mut wire = ws::Frame::wire(code, body, Some(key));
            wire.extend_from_slice(b"\x81\x80behind");
            let whole = wire.len() - 8;
            let (front, used) = read::<role::Server>(&mut wire)?;
            assert_eq!(front, Some((kind, body.to_vec(), whole)), "{size}");
            assert_eq!(used, whole);
            assert_eq!(&wire[whole..], b"\x81\x80behind");
            let mut wire = ws::Frame::wire(code, body, None);
            let whole = wire.len();
            let (front, _) = read::<role::Client>(&mut wire)?;
            assert_eq!(front, Some((kind, body.to_vec(), whole)), "{size}");
        }
    }
    Ok(())
}

fn is_wrong<R: common::Side>(wire: &[u8]) -> bool {
    read::<R>(&mut wire.to_vec()) == Err(sark_ws::Close::PROTOCOL)
}

#[test]
fn heads() {
    for first in 0..=255 {
        let is_right = matches!(first, 1 | 2 | 0x81 | 0x82 | 0x88..=0x8a);
        assert_ne!(is_wrong::<role::Client>(&[first, 0]), is_right, "{first}");
    }
    for (code, size) in [(0x88, 126), (0x89, 127), (0x8a, 126)] {
        assert!(
            is_wrong::<role::Client>(&[code, size]),
            "no longer than 125"
        );
    }
}

fn front<R: common::Side>(wire: &mut [u8]) -> frame::Front<R> {
    let mut end = 0;
    let mut space = queue::Space::new(&mut [], &mut end);
    let mut input = io::Input::new(wire, 0);
    let mut own = inbox::Inbox::<R>::new(R::pen(), 1 << 14, 1 << 14, timer::Span::NEVER);
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    match own.next(&mut input, &mut space, &io::Seen::from(&pass)) {
        Ok(inbox::Next::Front(front)) => front,
        _ => panic!("a whole frame"),
    }
}

#[test]
fn places() -> Result<(), sark_ws::Close> {
    let mut plain = *b"\x81\x05Hello";
    let mut masked = *b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58";
    let starts = [plain[2..].as_ptr(), masked[6..].as_ptr()];
    let one = front::<role::Client>(&mut plain).read(&mut plain)?;
    let two = front::<role::Server>(&mut masked).read(&mut masked)?;
    for (message, start) in [one, two].into_iter().zip(starts) {
        use sark_ws::Message;
        use std::borrow::Cow;
        let Message::Text(Cow::Borrowed(text)) = message else {
            return Err(sark_ws::Close::POLICY);
        };
        assert_eq!((text, text.as_ptr()), ("Hello", start));
    }
    Ok(())
}

#[test]
fn longer() {
    for size in 0..=20u8 {
        let mut wire = vec![0x81, 128 | size, 0, 0, 0, 0];
        wire.resize(6 + usize::from(size), b'a');
        let front = front::<role::Server>(&mut wire);
        wire.extend_from_slice(b"\xff\xff\xff");
        assert_eq!(front.read(&mut wire), Err(sark_ws::Close::TEXT), "{size}");
    }
}

#[test]
fn writes() -> Result<(), sark_ws::Close> {
    let data: Vec<_> = (0..70_000).map(|i| (i % 251) as u8).collect();
    let near = 0..=300;
    for size in near.chain([65_535, 65_536, 70_000]) {
        let mut window = vec![0xee; 70_100];
        let mut end = 0;
        let mut space = queue::Space::new(&mut window, &mut end);
        let body = &data[..size];
        assert!(frame::Kind::Text.write(&mut space, body).is_ok());
        let wire = ws::Frame::wire(0x81, body, None);
        assert_eq!(end as usize, wire.len());
        assert_eq!(&window[..wire.len()], wire);
        assert_eq!(window[wire.len()], 0xee);
        let mut end = 0;
        let mut space = queue::Space::new(&mut window[..wire.len() - 1], &mut end);
        assert!(frame::Kind::Text.write(&mut space, body).is_err());
        assert_eq!(end, 0);
    }
    Ok(())
}
