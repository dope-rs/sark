pub mod common;

use dope_test::http2;
use std::{collections, io, net};

const MOST: usize = 128 << 10;

/// the frames of one request, from its head to whatever ends it
fn request(dice: &mut dope_test::Dice, id: u32, path: &str) -> Vec<Vec<u8>> {
    let size = dice.pick(&[
        0,
        1,
        5,
        9,
        100,
        1000,
        16_384,
        20_000,
        70_000,
        MOST,
        MOST + 1,
    ]);
    let told = match dice.roll(6) {
        0 | 1 => Some(size),
        2 => Some(size + 1),
        3 => Some(size.saturating_sub(1)),
        _ => None,
    };
    let mut block = Vec::new();
    if let Some(told) = told {
        let told = told.to_string();
        block.extend([0x0f, 0x0d, told.len() as u8]);
        block.extend(told.as_bytes());
    }
    if dice.roll(12) == 0 {
        block.extend(b"\x0f\x14\x0c100-continue");
    }
    let is_bare = size == 0 && dice.roll(2) == 0;
    let mut frames = vec![http2::Peer::head(id, 3, path, &block, is_bare)];
    let mut add = |kind, bits, body: &[u8]| frames.push(http2::Peer::frame(kind, bits, id, body));
    let body: Vec<u8> = (0..size).map(|at| (at as u32 ^ id) as u8).collect();
    let mut from = 0;
    let end = dice.roll(12);
    while !is_bare && (from < size || end < 6) {
        let most = dice.pick(&[1, 9, 1000, 16_000, 16_384, 16_384]);
        let part = &body[from..size.min(from + most)];
        from += part.len();
        let is_last = from == size && end < 6;
        if dice.roll(5) == 0 && part.len() < 16_000 {
            let pad = dice.roll(200);
            let part = [&[pad as u8], part, &vec![0; pad]].concat();
            add(0, 8 | u8::from(is_last), &part);
        } else {
            add(0, u8::from(is_last), part);
        }
        if is_last {
            break;
        }
        match dice.roll(40) {
            0 => add(3, 0, &8u32.to_be_bytes()),
            1 => add(0, 0, b""),
            2 => add(8, 0, &dice.pick(&[0u32, 1, 100, 60_000]).to_be_bytes()),
            3 => add(1, 4, b"\x82"),
            _ => {}
        }
    }
    if !is_bare {
        match end {
            6 | 7 => add(1, 5, b""),
            8 => add(1, 5, b"\x00\x01x\x01a"),
            9 => add(1, 5, b"\x82"),
            10 => add(3, 0, &[0; 4]),
            _ => {}
        }
    }
    frames
}

fn script(seed: u64, path: &str) -> Vec<u8> {
    let mut dice = dope_test::Dice(seed);
    let count = 1 + dice.roll(6) as u32;
    let mut asks: Vec<_> = (0..count)
        .map(|n| request(&mut dice, 1 + 2 * n, path).into_iter())
        .collect();
    let mut bytes = Vec::new();
    let mut opened = 0;
    while !asks.is_empty() {
        let at = dice.roll(asks.len().min(opened + 1));
        opened = opened.max(at + 1);
        if let Some(next) = asks[at].next() {
            bytes.extend(next);
        } else {
            asks.remove(at);
            opened -= 1;
        }
        match dice.roll(30) {
            0 => {
                let window = dice.pick(&[0u32, 10, 1000, 65_535, 100_000]).to_be_bytes();
                let body = [&[0, 4], &window[..]].concat();
                bytes.extend(http2::Peer::frame(4, 0, 0, &body));
            }
            1 => bytes.extend(http2::Peer::frame(8, 0, 0, &100_000u32.to_be_bytes())),
            _ => {}
        }
    }
    bytes.extend(http2::Peer::frame(4, 0, 0, &[0, 4, 0, 16, 0, 0]));
    bytes.extend(http2::Peer::frame(8, 0, 0, &0x10_0000u32.to_be_bytes()));
    bytes
}

type Brief<'a> = (u32, &'a [(u8, u8, Vec<u8>)], usize);
type Told = collections::BTreeMap<u32, (Vec<(u8, u8, Vec<u8>)>, Vec<u8>)>;

/// all that the server says by streams, but how it cuts a body and that it goes at the end
fn hear(peer: &mut http2::Peer, told: &mut Told) -> io::Result<bool> {
    loop {
        use dope_test::http2::Frame;
        use std::io::ErrorKind;
        let Frame {
            kind,
            bits,
            id,
            mut body,
        } = match peer.more() {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(false),
            Err(cause) if cause.kind() == ErrorKind::ConnectionReset => return Ok(false),
            Err(cause) => return Err(cause),
        };
        let (frames, text) = told.entry(id).or_default();
        match kind {
            0 => {
                text.extend(&body);
                if bits != 0 {
                    frames.push((0, bits, Vec::new()));
                }
            }
            1 => {
                body.truncate(if body[0] == 8 { 5 } else { 1 });
                frames.push((kind, bits, body));
            }
            6 => {
                assert_eq!((bits, id), (1, 0));
                assert_eq!(body, b"are done");
                return Ok(true);
            }
            7 => {}
            _ => frames.push((kind, bits, body)),
        }
    }
}

/// nothing if the server ends before it has heard all, its last words may be lost then
fn talk(address: net::SocketAddr, seed: u64, path: &str) -> io::Result<Option<Told>> {
    use std::{io::Write as _, net::Shutdown};
    let mut peer = http2::Peer::dial(address)?;
    let mut dice = dope_test::Dice(seed ^ 0x5eed);
    let bytes = script(seed, path);
    let mut rest = bytes.as_slice();
    while !rest.is_empty() {
        let most = dice.pick(&[1, 9, 100, 5000, 40_000, 200_000]);
        let (part, tail) = rest.split_at(most.min(rest.len()));
        rest = tail;
        if peer.0.write_all(part).is_err() {
            break;
        }
        if dice.roll(8) == 0 {
            use std::thread::yield_now;
            yield_now();
        }
    }
    let mut told = Told::new();
    for _ in 0..3 {
        if peer.send(6, 0, 0, b"are done").is_err() || !hear(&mut peer, &mut told)? {
            return Ok(None);
        }
    }
    drop(peer.0.shutdown(Shutdown::Write));
    assert!(!hear(&mut peer, &mut told)?);
    Ok(Some(told))
}

fn brief(told: &Option<Told>) -> Vec<Brief<'_>> {
    let rows = told.iter().flatten();
    rows.map(|(id, (frames, text))| (*id, frames.as_slice(), text.len()))
        .collect()
}

/// a page that keeps its arguments and one that keeps its head say the same
#[test]
fn talks() -> io::Result<()> {
    use crate::common::serve;
    const SEEDS: u64 = 150;
    let address = serve::<12>(400);
    let mut ended = 0;
    for seed in 1..=SEEDS {
        for (one, two) in [("/echo", "/keep"), ("/wake", "/stay")] {
            let seed = seed * 0x9e37_79b9;
            let (one, two) = (talk(address, seed, one)?, talk(address, seed, two)?);
            let both = (brief(&one), brief(&two));
            assert!(one == two, "{seed:x}\n{:?}\n{:?}", both.0, both.1);
            ended += u64::from(one.is_none());
        }
    }
    assert!(ended < SEEDS / 5, "{ended} of them ended with an error");
    Ok(())
}
