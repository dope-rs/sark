pub mod common;

use dope_test::http2;
use std::{io, io::Write as _};

fn setting(id: u8, value: u32) -> [u8; 6] {
    let [a, b, c, d] = value.to_be_bytes();
    [0, id, a, b, c, d]
}

#[test]
fn bounds() -> io::Result<()> {
    let address = common::serve::<8>(2);
    for (id, value, error) in [
        (1, 0, 0),
        (1, u32::MAX, 0),
        (2, 0, 0),
        (2, 1, 0),
        (2, 2, 1),
        (3, 0, 0),
        (3, u32::MAX, 0),
        (4, 0, 0),
        (4, 0x7fff_ffff, 0),
        (4, 0x8000_0000, 3),
        (5, 16383, 1),
        (5, 16384, 0),
        (5, 0xff_ffff, 0),
        (5, 0x100_0000, 1),
        (6, 0, 0),
        (6, u32::MAX, 0),
        (255, 42, 0),
    ] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(4, 0, 0, &setting(id, value))?;
        if error != 0 {
            assert_eq!(peer.take(7, 0, 0)?, [0, 0, 0, 0, 0, 0, 0, error]);
            continue;
        }
        assert!(peer.take(4, 1, 0)?.is_empty());
        match id {
            1 => {
                peer.get(1, "/ok")?;
                let head = peer.take(1, 4, 1)?;
                assert_eq!(head[0], if value == 0 { 32 } else { 136 });
                assert_eq!(peer.take(0, 1, 1)?, b"ok");
            }
            4 if value == 0 => {
                peer.get(1, "/ok")?;
                peer.take(1, 4, 1)?;
                peer.ping()?;
                peer.send(8, 0, 1, &2u32.to_be_bytes())?;
                assert_eq!(peer.take(0, 1, 1)?, b"ok");
            }
            4 => {
                peer.send(1, 4, 1, common::KEEP)?;
                peer.send(8, 0, 1, &1u32.to_be_bytes())?;
                assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, 3]);
            }
            5 => {
                peer.get(1, "/big")?;
                peer.take(1, 4, 1)?;
                let len = peer.take(0, 0, 1)?.len();
                assert_eq!(len > 16384, value > 16384);
            }
            _ => {}
        }
    }
    Ok(())
}

#[test]
fn changes() -> io::Result<()> {
    let address = common::serve::<4>(3);
    let rows = [setting(4, 65536), setting(4, 16384)];
    for shift in [false, true] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(1, 4, 1, common::KEEP)?;
        peer.send(8, 0, 1, &(i32::MAX - 65535).to_be_bytes())?;
        if shift {
            peer.send(4, 0, 0, rows.as_flattened())?;
            assert_eq!(peer.take(7, 0, 0)?, [0, 0, 0, 1, 0, 0, 0, 3]);
        } else {
            peer.send(8, 0, 1, &1u32.to_be_bytes())?;
            assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, 3]);
        }
    }
    let mut peer = http2::Peer::dial(address)?;
    peer.get(1, "/fill?5535")?;
    peer.answer(1, &[7; 5535])?;
    peer.get(3, "/big")?;
    peer.take(1, 4, 3)?;
    let mut left = 60000;
    while left > 0 {
        left -= peer.take(0, 0, 3)?.len();
    }
    peer.send(4, 0, 0, rows.as_flattened())?;
    peer.take(4, 1, 0)?;
    peer.send(8, 0, 0, &65535u32.to_be_bytes())?;
    peer.send(8, 0, 3, &43616u32.to_be_bytes())?;
    peer.get(5, "/big")?;
    peer.take(1, 4, 5)?;
    assert_eq!(peer.take(0, 0, 5)?, [12; 16384]);
    peer.ping()?;
    peer.send(8, 0, 3, &1u32.to_be_bytes())?;
    assert_eq!(peer.take(0, 0, 3)?, [12]);
    peer.ping()
}

#[test]
fn model() -> io::Result<()> {
    const TURNS: usize = 8192;
    let address = common::serve::<8>(4);
    let mut dice = dope_test::Dice(1837);
    let mut turns = 0;
    while turns < TURNS {
        let mut peer = http2::Peer::dial(address)?;
        let mut conn = 65535i64;
        let mut window = 0;
        let mut streams = [(0i64, 100_000i64); 3];
        peer.send(4, 0, 0, &setting(4, 0))?;
        peer.take(4, 1, 0)?;
        for id in [1, 3, 5] {
            peer.get(id, "/big")?;
            peer.take(1, 4, id)?;
        }
        for _ in 0..96 {
            if turns == TURNS || streams.iter().all(|&(_, rest)| rest == 0) {
                break;
            }
            turns += 1;
            let word = dice.word();
            let n = (word >> 33) as u32;
            let more = 1024 + n % 16384;
            let at = word as usize % streams.len();
            match word >> 30 & 3 {
                0 => {
                    let new = n % 65536;
                    peer.send(4, 0, 0, &setting(4, new))?;
                    peer.take(4, 1, 0)?;
                    for (cap, _) in &mut streams {
                        *cap += i64::from(new) - window;
                    }
                    window = i64::from(new);
                }
                1 => {
                    peer.send(8, 0, 0, &more.to_be_bytes())?;
                    conn += i64::from(more);
                }
                _ => {
                    let id = 1 + 2 * at as u32;
                    peer.send(8, 0, id, &more.to_be_bytes())?;
                    streams[at].0 += i64::from(more);
                }
            }
            while conn > 0 && streams.iter().any(|&(cap, rest)| cap > 0 && rest > 0) {
                let frame = peer.read()?;
                assert_eq!((frame.kind, frame.id % 2), (0, 1));
                let (cap, rest) = &mut streams[(frame.id / 2) as usize];
                let size = frame.body.len() as i64;
                assert!((1..=16384).contains(&size) && frame.body.iter().all(|&b| b == 12));
                assert!(size <= conn && size <= *cap && size <= *rest);
                *cap -= size;
                *rest -= size;
                conn -= size;
                assert_eq!(frame.bits, u8::from(*rest == 0));
            }
            peer.ping()?;
        }
    }
    Ok(())
}

#[test]
fn half() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(3))?;
    let mut dice = dope_test::Dice(1837);
    let mut conn = 0u32;
    let mut id = 1;
    // what the stream may still send, what may lie here of it, and what its page still takes
    let (mut left, mut window, mut most) = (0, 0, 0);
    for turn in 0..100_000 {
        if turn % 8 == 0 {
            peer.0
                .write_all(&http2::Peer::head(id, 3, "/flow", b"", false))?;
            peer.take(1, 4, id)?;
            peer.send(8, 0, id, &131072u32.to_be_bytes())?;
            (left, window, most) = (65536, 65536, 131_072);
        }
        let word = dice.word();
        let size = match turn {
            0 => 16384,
            1 => 16383,
            2 => 1,
            _ => (word >> 33) as usize % 16385,
        };
        let mut data = vec![42; size];
        let pad = size.min(1 + (word as u8 as usize) % size.max(1));
        let bits = if pad == 0 { 0 } else { 8 };
        if pad > 0 {
            data[0] = (pad - 1) as u8;
        }
        peer.send(0, bits, id, &data)?;
        conn += size as u32;
        left -= size as u32;
        most -= (size - pad) as u32;
        if conn >= 1 << 22 {
            assert_eq!(peer.take(8, 0, 0)?, conn.to_be_bytes());
            conn = 0;
        }
        if pad < size {
            assert_eq!(peer.take(0, 0, id)?, &data[1..=size - pad]);
            peer.send(8, 0, 0, &((size - pad) as u32).to_be_bytes())?;
        }
        if left <= window / 2 {
            if window == 65536 && most > window {
                window = most;
            }
            assert_eq!(peer.take(8, 0, id)?, (window - left).to_be_bytes());
            left = window;
        }
        if turn % 8 == 7 {
            peer.send(0, 1, id, b"")?;
            assert!(peer.take(0, 1, id)?.is_empty());
            id += 2;
        }
    }
    Ok(())
}

/// the bytes of a body count once, whoever keeps it, and also in a place that another body has left
#[test]
fn counted() -> io::Result<()> {
    const COUNT: u32 = 80;
    for path in ["/keep", "/echo", "/stay", "/pour"] {
        use crate::common::{Watch, watched};
        let watch = Watch::default();
        let address = watched::<4>(4, watch.clone());
        let mut peer = http2::Peer::dial(address)?;
        peer.send(8, 0, 0, &(1u32 << 30).to_be_bytes())?;
        peer.ping()?;
        let before = watch.looks();
        for id in (1..).step_by(2).take(COUNT as usize) {
            let mut frames = http2::Peer::head(id, 3, path, b"", false);
            for part in [7; 60_000].chunks(16_000) {
                frames.extend(http2::Peer::frame(0, 0, id, part));
            }
            frames.extend(http2::Peer::frame(0, 1, id, b""));
            peer.0.write_all(&frames)?;
            let mut frame = peer.read()?;
            while frame.id != id || frame.kind > 1 || frame.bits & 1 == 0 {
                frame = peer.read()?;
            }
        }
        let looks = watch.looks() - before;
        // a receive counts as what it may bring at most, less than twice what it brings
        assert!((4..=9).contains(&looks), "{path}: {looks} looks for 4.8 MB");
    }
    Ok(())
}
