pub mod common;

use dope_test::http2;
use std::{io, io::Write as _, net, time};

#[derive(Clone, Copy)]
enum Reply {
    End(u8),
    Cut(u8),
    Live,
    Echo,
    More,
    Drain,
    Ack,
    Pong,
    Reset,
}

fn split(peer: &mut http2::Peer, wire: &[u8], cut: usize) -> io::Result<()> {
    let (a, b) = wire.split_at(cut);
    peer.0.write_all(a)?;
    peer.0.write_all(b)
}

fn cuts(
    addr: net::SocketAddr,
    wire: &[u8],
    places: impl Iterator<Item = usize>,
    want: Reply,
) -> io::Result<()> {
    let mut live = None;
    for cut in places {
        let start = time::Instant::now();
        let mut peer = match live.take() {
            Some(peer) => peer,
            None => http2::Peer::dial(addr)?,
        };
        let open = matches!(
            want,
            Reply::Echo | Reply::More | Reply::Drain | Reply::Reset
        ) || wire[3] == 8 && wire[8] == 1;
        if open {
            peer.send(1, 4, 1, common::ECHO)?;
        }
        split(&mut peer, wire, cut)?;
        match want {
            Reply::End(code) => {
                let last = u8::from(open);
                let end = peer.take(7, 0, 0)?;
                let want = [0, 0, 0, last, 0, 0, 0, code];
                assert_eq!(end, want, "cut {cut} in {:?}", start.elapsed());
                assert!(peer.more()?.is_none());
                continue;
            }
            Reply::Cut(code) => assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, code]),
            Reply::Echo => peer.answer(1, b"*")?,
            Reply::More => {
                peer.send(0, 1, 1, b"x")?;
                peer.answer(1, b"x")?;
            }
            Reply::Drain => {
                peer.get(3, "/ok")?;
                assert_eq!(peer.take(3, 0, 3)?, [0, 0, 0, 7]);
                peer.send(0, 1, 1, b"x")?;
                peer.answer(1, b"x")?;
                assert!(peer.more()?.is_none());
                continue;
            }
            Reply::Reset => {
                peer.send(0, 1, 1, b"x")?;
                assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, 5]);
            }
            Reply::Ack => assert!(peer.take(4, 1, 0)?.is_empty()),
            Reply::Pong => assert_eq!(peer.take(6, 1, 0)?, b"12345678"),
            Reply::Live => {}
        }
        let id = 3 + 2 * cut as u32;
        peer.get(id, "/ok")?;
        peer.answer(id, b"ok")?;
        if matches!(want, Reply::Live | Reply::Ack | Reply::Pong) {
            live = Some(peer);
        }
    }
    Ok(())
}

#[test]
fn frames() -> io::Result<()> {
    const BAD: Reply = Reply::End(1);
    const SIZE: Reply = Reply::End(6);
    const BYE: &[u8] = &[128, 0, 0, 1, 255, 255, 255, 255, 42];
    let address = common::serve::<16>();
    let rows: &[(u8, u8, u32, &[u8], Reply)] = &[
        (0, 0, 0, b"", BAD),
        (0, 8, 1, b"", SIZE),
        (0, 8, 1, &[2, 0], BAD),
        (0, 9, 1, &[1, 42, 0], Reply::Echo),
        (0, 0xfe, 1, &[0], Reply::More),
        (1, 4, 0, b"", BAD),
        (1, 12, 1, b"", SIZE),
        (1, 12, 1, &[1], BAD),
        (1, 36, 1, &[0; 4], SIZE),
        (1, 44, 1, &[1, 0, 0, 0, 0, 0], BAD),
        (1, 36, 1, &[0, 0, 0, 1, 7], BAD),
        (1, 44, 1, &[0, 128, 0, 0, 1, 7], BAD),
        (1, 4, 1, b"head", Reply::End(9)),
        (2, 0, 0, &[0; 5], BAD),
        (2, 0, 1, &[0; 4], Reply::Cut(6)),
        (2, 0, 1, &[0; 6], Reply::Cut(6)),
        (2, 0, 1, &[0; 5], Reply::Live),
        (2, 0, 1, &[0, 0, 0, 1, 7], BAD),
        (2, 0, 1, &[128, 0, 0, 1, 7], BAD),
        (2, 0, 1, &[0, 0, 1, 1, 7], Reply::Live),
        (3, 0, 0, &[0; 4], BAD),
        (3, 0, 1, &[0; 3], SIZE),
        (3, 0, 1, &[0; 5], SIZE),
        (3, 0, 1, &[255; 4], Reply::Reset),
        (4, 0, 1, b"", BAD),
        (4, 1, 0, &[0; 6], SIZE),
        (4, 0, 0, &[0; 5], SIZE),
        (4, 0, 0, &[0; 6], Reply::Ack),
        (4, 1, 0, b"", BAD),
        (5, 4, 1, &[0, 0, 0, 2], BAD),
        (6, 0, 1, &[0; 8], BAD),
        (6, 0, 0, &[0; 7], SIZE),
        (6, 1, 0, &[0; 9], SIZE),
        (6, 0, 0, b"12345678", Reply::Pong),
        (6, 1, 0, b"abcdefgh", Reply::Live),
        (7, 0, 1, &[0; 8], BAD),
        (7, 0, 0, &[0; 7], SIZE),
        (7, 0, 0, BYE, Reply::Drain),
        (8, 0, 1, &[0; 3], SIZE),
        (8, 0, 0, &[0; 5], SIZE),
        (8, 0, 0, &[0; 4], BAD),
        (8, 0, 1, &[128, 0, 0, 0], Reply::Cut(1)),
        (8, 0, 0, &[128, 0, 0, 1], Reply::Live),
        (8, 0, 1, &[255; 4], Reply::Cut(3)),
        (9, 4, 1, b"", BAD),
        (9, 0, 0, b"", BAD),
        (255, 255, 0, b"unknown", Reply::Live),
    ];
    for &(kind, bits, id, body, want) in rows {
        let wire = http2::Peer::frame(kind, bits, id | 0x8000_0000, body);
        cuts(address, &wire, 0..wire.len(), want)?;
    }
    Ok(())
}

#[test]
fn join() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(8, 0, 0, &2_000_000u32.to_be_bytes())?;
    let mut id = 1;
    for count in [1, 2, 40] {
        let mut text = b"GET\n/lines\n\na\nhost:a\n".to_vec();
        let mut block = b"\x82\x86\x01\x01a\x04\x06/lines".to_vec();
        for n in 0..count {
            let value = vec![b'A' + n; if n == 0 { 8 } else { 19 }];
            block.extend([0, 1, b'x', value.len() as u8]);
            block.extend(&value);
            text.extend(b"x:");
            text.extend(value);
            text.push(b'\n');
        }
        let (start, rest) = block.split_at(2);
        let first = [&[2, 128, 0, 0, 0, 7], start, &[0, 0]].concat();
        for cut in 0..(9 + first.len() + rest.len() + 9 * usize::from(count)) {
            let mut wire = http2::Peer::frame(1, 41, id, &first);
            for (i, part) in rest.chunks(23).enumerate() {
                let bits = if i + 1 == usize::from(count) { 4 } else { 0 };
                wire.extend(http2::Peer::frame(9, bits, id, part));
            }
            split(&mut peer, &wire, cut)?;
            peer.answer(id, &text)?;
            id += 2;
        }
    }
    Ok(())
}

#[test]
fn pieces() -> io::Result<()> {
    let address = common::serve::<4>();
    let mut wire = http2::Peer::frame(1, 1, 1, common::OK);
    wire.extend(http2::Peer::frame(9, 0, 1, b"").repeat(64));
    let mut peer = http2::Peer::dial(address)?;
    peer.0.write_all(&wire)?;
    assert_eq!(peer.take(7, 0, 0)?, 11u64.to_be_bytes());
    let at = wire.len() - 5;
    wire[at] = 4;
    let mut peer = http2::Peer::dial(address)?;
    peer.0.write_all(&wire)?;
    peer.answer(1, b"ok")
}

/// one line of `size` letters behind the front of a request for `/ok`, plain or in the code of Huffman
fn long(size: usize, is_coded: bool) -> Vec<u8> {
    let count = if is_coded {
        (5 * size).div_ceil(8)
    } else {
        size
    };
    let mark = if is_coded { 255 } else { 127 };
    let mut block = [common::OK, &[0, 1, b'x', mark]].concat();
    let mut left = count - 127;
    while left > 127 {
        block.push(left as u8 | 128);
        left >>= 7;
    }
    block.push(left as u8);
    if is_coded {
        // eight letters `a` are five bytes, whole ones
        assert_eq!(size % 8, 0);
        let eight = [0x18, 0xc6, 0x31, 0x8c, 0x63];
        block.extend(eight.iter().cycle().take(count));
    } else {
        block.resize(block.len() + count, b'a');
    }
    block
}

/// a head in frames of this size, `front` stands before it
fn cut(id: u32, bits: u8, block: &[u8], size: usize) -> Vec<u8> {
    let mut parts = block.chunks(size).peekable();
    let mut kind = 1;
    let mut wire = Vec::new();
    while let Some(part) = parts.next() {
        let last = if parts.peek().is_none() { 4 } else { 0 };
        let bits = if kind == 1 { bits | last } else { last };
        wire.extend(http2::Peer::frame(kind, bits, id, part));
        kind = 9;
    }
    wire
}

/// the fate of a head hangs on what it says, not on how it was coded, cut or sent
#[test]
fn fate() -> io::Result<()> {
    let address = common::serve::<32>();
    for size in [15_000, 20_000, 40_000, 48_000, 60_000] {
        for (is_coded, piece) in [(false, 16_384), (false, 1000), (true, 16_384), (true, 1000)] {
            let block = long(size, is_coded);
            for part in [usize::MAX, 10_000, 777] {
                let mut peer = http2::Peer::dial(address)?;
                // it waits for its body beside the head that is too long
                peer.send(1, 4, 1, common::ECHO)?;
                let known = [&block[..], b"\x40\x01y\x01z"].concat();
                let wire = cut(3, 1, &known, piece);
                for part in wire.chunks(part) {
                    if peer.0.write_all(part).is_err() {
                        break;
                    }
                }
                let told = format!("{size} {is_coded} {piece} {part}");
                if size > 48_000 {
                    let end = peer.take(7, 0, 0)?;
                    assert_eq!(end, [0, 0, 0, 1, 0, 0, 0, 11], "{told}");
                    continue;
                }
                if size > 16_000 {
                    let head = peer.take(1, 5, 3)?;
                    assert!(head.starts_with(b"\x08\x03431"), "{told}");
                } else {
                    peer.answer(3, b"ok")?;
                }
                peer.send(0, 1, 1, b"echo")?;
                peer.answer(1, b"echo")?;
                // what it has put into the table stands there
                peer.send(1, 5, 5, b"\x82\x86\x01\x01h\x04\x06/lines\xbe")?;
                peer.answer(5, b"GET\n/lines\n\nh\nhost:h\ny:z\n")?;
            }
        }
    }
    Ok(())
}

/// letters of rows that have left the table take no room from a long head
#[test]
fn dead() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in (1..11).step_by(2) {
        let row = [&b"\x40\x01y\x7f\xb9\x16"[..], &[b'b'; 3000]].concat();
        peer.send(1, 5, id, &[common::OK, &row].concat())?;
        peer.answer(id, b"ok")?;
    }
    peer.0
        .write_all(&cut(11, 1, &long(48_000, false), 16_384))?;
    assert!(peer.take(1, 5, 11)?.starts_with(b"\x08\x03431"));
    peer.get(13, "/ok")?;
    peer.answer(13, b"ok")
}

#[test]
fn limits() -> io::Result<()> {
    let address = common::serve::<32>();
    let mut block = common::OK.to_vec();
    block.extend([0, 1, b'x', 127, 232, 126]);
    block.resize(16375, b'a');
    let mut wire = http2::Peer::frame(1, 1, 1, &block[..8192]);
    for (kind, id, size, code) in [
        (9, 3, 0, 1),
        (9, 0, 0, 1),
        (10, 1, 0, 1),
        (0, 1, 0, 1),
        (6, 0, 8, 1),
        (9, 1, 16385, 6),
    ] {
        wire.truncate(8201);
        wire.extend([0, (size >> 8) as u8, size as u8, kind, 4, 0, 0, 0, id]);
        // a frame is taken as a whole: one place in its body is like the next
        let places = (0..16).chain(8192..wire.len());
        cuts(address, &wire, places, Reply::End(code))?;
    }
    cuts(address, &[0, 64, 1, 0, 0, 0, 0, 0, 1], 0..9, Reply::End(6))?;
    // no byte of a piece is waited for that is too much
    let mut peer = http2::Peer::dial(address)?;
    let mut wire = http2::Peer::frame(1, 1, 1, &[42; 16384]);
    wire.extend(http2::Peer::frame(9, 0, 1, &[42; 16384]));
    wire.extend(http2::Peer::frame(9, 0, 1, &[42; 16384]));
    peer.0.write_all(&wire)?;
    peer.0.write_all(&[0, 0, 1, 9, 0, 0, 0, 0, 1])?;
    assert_eq!(peer.take(7, 0, 0)?, 11u64.to_be_bytes());
    Ok(())
}

/// lines behind a body that are too long end their stream and no other
#[test]
fn trailers() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in [1, 3] {
        peer.send(1, 4, id, common::ECHO)?;
        peer.send(0, 0, id, b"a")?;
    }
    let block = [&[0, 1, b'x', 127, 161, 155, 1][..], &[b'a'; 20_000]].concat();
    peer.0.write_all(&cut(1, 1, &block, 16_384))?;
    assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, 1]);
    peer.send(0, 1, 3, b"b")?;
    peer.answer(3, b"ab")
}

/// a head that does not go on is over after the time of a body that does not
#[test]
fn begun() -> io::Result<()> {
    use std::time::Duration;
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 1, 1, common::OK)?;
    let start = time::Instant::now();
    while peer.more()?.is_some() {}
    let took = start.elapsed();
    let around = Duration::from_millis(2900)..Duration::from_millis(6000);
    assert!(around.contains(&took), "{took:?}");
    Ok(())
}
