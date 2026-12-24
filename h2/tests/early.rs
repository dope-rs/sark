//! what a peer may still say of a stream whose answer is out

pub mod common;

use dope_test::http2;
use std::io;

const DONE: [u8; 4] = [0, 0, 0, 0];
const BAD: [u8; 4] = [0, 0, 0, 1];
const FLOW: [u8; 4] = [0, 0, 0, 3];
const CLOSED: [u8; 4] = [0, 0, 0, 5];
const SIZE: [u8; 4] = [0, 0, 0, 6];
const MOST: u32 = i32::MAX as u32;

/// a request that has not ended is answered, and nothing else is said
fn ask(peer: &mut http2::Peer, id: u32) -> io::Result<()> {
    peer.send(1, 4, id, common::OK)?;
    peer.answer(id, b"ok")?;
    peer.ping()
}

/// it ends with nothing, with a part that nobody reads or with trailers, and what comes then is wrong
#[test]
fn ends() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for (id, kind, bits, body) in [
        (1, 0, 1, &b""[..]),
        (3, 0, 1, b"late"),
        (5, 1, 5, b"\x00\x01x\x01y"),
    ] {
        ask(&mut peer, id)?;
        peer.send(kind, bits, id, body)?;
        peer.ping()?;
        peer.send(0, 1, id, b"")?;
        assert_eq!(peer.take(3, 0, id)?, CLOSED);
    }
    peer.get(7, "/ok")?;
    peer.answer(7, b"ok")
}

/// it goes on: its peer hears once that nobody reads, and not before
#[test]
fn goes() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    ask(&mut peer, 1)?;
    for _ in 0..3 {
        peer.send(0, 0, 1, b"more")?;
    }
    assert_eq!(peer.take(3, 0, 1)?, DONE);
    peer.send(0, 1, 1, b"")?;
    // lines that are no trailers are no end
    ask(&mut peer, 3)?;
    peer.send(1, 5, 3, common::OK)?;
    assert_eq!(peer.take(3, 0, 3)?, BAD);
    peer.ping()
}

/// its peer has given it up, so it has nothing more to say of it: RFC 9113 5.1
#[test]
fn given() -> io::Result<()> {
    let address = common::serve::<4>();
    let mut peer = http2::Peer::dial(address)?;
    ask(&mut peer, 1)?;
    peer.reset(1)?;
    peer.ping()?;
    peer.send(0, 1, 1, b"test")?;
    assert_eq!(peer.take(3, 0, 1)?, CLOSED);
    let mut peer = http2::Peer::dial(address)?;
    ask(&mut peer, 1)?;
    peer.reset(1)?;
    peer.send(1, 5, 1, common::OK)?;
    assert_eq!(peer.take(7, 0, 0)?, [[0, 0, 0, 1], BAD].concat());
    Ok(())
}

/// a step of nothing
#[test]
fn zero() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    ask(&mut peer, 1)?;
    peer.send(8, 0, 1, &[0; 4])?;
    assert_eq!(peer.take(3, 0, 1)?, BAD);
    peer.ping()
}

/// its window counts to the last letter, by its own steps and by those of the settings
#[test]
fn brim() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    // of 65,535 the two of `ok` are gone
    let rest = (MOST - 65_535 + 2).to_be_bytes();
    ask(&mut peer, 1)?;
    peer.send(8, 0, 1, &rest)?;
    peer.ping()?;
    peer.send(8, 0, 1, &[0, 0, 0, 1])?;
    assert_eq!(peer.take(3, 0, 1)?, FLOW);
    ask(&mut peer, 3)?;
    peer.send(8, 0, 3, &rest)?;
    peer.ping()?;
    peer.send(4, 0, 0, &[0, 4, 0, 1, 0, 0])?;
    assert_eq!(peer.take(7, 0, 0)?, [[0, 0, 0, 3], FLOW].concat());
    Ok(())
}

/// so many stay, the next one is cut with its answer; whoever ends, goes on or gives up makes room
#[test]
fn circle() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let mut ids = (1..).step_by(2);
    for round in 0..60 {
        let half: Vec<u32> = ids.by_ref().take(16).collect();
        for &id in &half {
            ask(&mut peer, id)?;
        }
        for id in ids.by_ref().take(round) {
            peer.send(1, 4, id, common::OK)?;
            peer.answer(id, b"ok")?;
            assert_eq!(peer.take(3, 0, id)?, DONE);
        }
        for id in half {
            match round % 3 {
                0 => peer.send(0, 1, id, b"")?,
                1 => peer.reset(id)?,
                _ => {
                    peer.send(0, 0, id, b"more")?;
                    assert_eq!(peer.take(3, 0, id)?, DONE);
                }
            }
        }
        peer.ping()?;
    }
    Ok(())
}

/// they are no way round a limit: who opens and gives up, or sends empty parts, may do it as often as without them
#[test]
fn limits() -> io::Result<()> {
    let address = common::serve::<8>();
    for (count, kind) in [(0, 3), (16, 3), (0, 0), (16, 0)] {
        let mut peer = http2::Peer::dial(address)?;
        let mut ids = (1..).step_by(2);
        for id in ids.by_ref().take(count) {
            ask(&mut peer, id)?;
        }
        let mut last = 0;
        for (n, id) in (0..128).zip(ids) {
            if n == 127 {
                peer.ping()?;
            }
            if n == 0 || kind == 3 {
                peer.send(1, 4, id, common::ECHO)?;
                last = id;
            }
            if kind == 3 {
                peer.reset(id)?;
            } else {
                peer.send(0, 0, last, b"")?;
            }
        }
        let end = [last.to_be_bytes(), [0, 0, 0, 11]].concat();
        assert_eq!(peer.take(7, 0, 0)?, end, "{count} {kind}");
    }
    Ok(())
}

/// what comes for them is counted where all is counted: it is given back, and too much is too much
#[test]
fn counted() -> io::Result<()> {
    let address = common::serve::<4>();
    let part = http2::Peer::frame(0, 0, 1, &[0; 16_384]);
    let mut peer = http2::Peer::dial(address)?;
    ask(&mut peer, 1)?;
    // a long body that somebody reads makes the way wide
    peer.send(1, 4, 3, &[common::ECHO, b"\x0f\x0d\x06131072"].concat())?;
    peer.send(0, 0, 3, &[0; 16_384])?;
    for n in 1..256 {
        use std::io::Write as _;
        peer.0.write_all(&part)?;
        if n == 1 {
            assert_eq!(peer.take(3, 0, 1)?, DONE);
        }
    }
    assert_eq!(peer.take(8, 0, 0)?, (4u32 << 20).to_be_bytes());
    peer.ping()
}

/// a stream that has ended on both sides: a frame of it that is wrong is answered, once
#[test]
fn over() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for (id, kind, code) in [(1, 2, SIZE), (3, 8, BAD)] {
        peer.get(id, "/ok")?;
        peer.answer(id, b"ok")?;
        // good ones do no harm
        peer.send(2, 0, id, &[0; 5])?;
        peer.send(8, 0, id, &[0, 0, 0, 9])?;
        peer.reset(id)?;
        for _ in 0..3 {
            peer.send(kind, 0, id, &[0; 4])?;
        }
        assert_eq!(peer.take(3, 0, id)?, code);
        peer.ping()?;
    }
    Ok(())
}
