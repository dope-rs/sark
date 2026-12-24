pub mod common;

use dope_test::http2;
use std::io;

/// all heads first, then the bodies in any order
#[test]
fn many() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(99))?;
    use dope_test::Dice;
    let mut dice = Dice(0xbad_cafe);
    let mut first = 1;
    for _ in 0..30 {
        let mut asks: Vec<u32> = (0..100).map(|n| first + 2 * n).collect();
        for id in &asks {
            peer.send(1, 4, *id, common::KEEP)?;
        }
        while !asks.is_empty() {
            let id = asks.remove(if dice.roll(2) == 0 {
                0
            } else {
                dice.roll(asks.len())
            });
            peer.send(0, 1, id, &id.to_be_bytes())?;
            peer.answer(id, &id.to_be_bytes())?;
        }
        first += 200;
    }
    Ok(())
}

/// a body that does not move is cut, one that moves gets its time anew
#[test]
fn still() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(2))?;
    use std::time::{Duration, Instant};
    let start = Instant::now();
    let timeout = peer.0.read_timeout()?;
    peer.0.set_read_timeout(Some(Duration::from_secs(1)))?;
    peer.send(1, 4, 1, common::KEEP)?;
    peer.send(1, 4, 3, common::ECHO)?;
    for (kind, bits, id, body) in [(1, 4, 5, common::KEEP), (0, 0, 3, b"a")] {
        use std::io::ErrorKind;
        let Err(err) = peer.0.peek(&mut [0]) else {
            panic!("an early reset");
        };
        assert!(matches!(
            err.kind(),
            ErrorKind::WouldBlock | ErrorKind::TimedOut
        ));
        peer.send(kind, bits, id, body)?;
    }
    peer.0.set_read_timeout(timeout)?;
    let mut told = Vec::new();
    for id in [1, 5, 3] {
        assert_eq!(peer.take(3, 0, id)?, 8u32.to_be_bytes());
        told.push(start.elapsed().as_millis());
    }
    for (told, due) in told.iter().zip([3000, 4000, 5000]) {
        assert!((due - 20..due + 900).contains(told), "{told} {due}");
    }
    peer.get(7, "/ok")?;
    peer.answer(7, b"ok")
}

/// a place is taken by the head and goes back with the stream: places say who is served first
#[test]
fn places() -> io::Result<()> {
    for ask in [common::KEEP, common::ECHO] {
        let mut peer = http2::Peer::dial(common::serve::<4>(8))?;
        peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
        peer.take(4, 1, 0)?;
        for id in [1, 3, 5] {
            peer.send(1, 4, id, ask)?;
        }
        peer.send(3, 0, 1, &[0; 4])?;
        peer.send(1, 4, 7, ask)?;
        for id in [5, 3, 7] {
            peer.send(0, 1, id, b"abc")?;
            peer.take(1, 4, id)?;
        }
        peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 9])?;
        peer.take(4, 1, 0)?;
        for id in [7, 3, 5] {
            assert_eq!(peer.take(0, 1, id)?, b"abc");
        }
    }
    Ok(())
}

/// what the peer grants one stream while its body is on the way
#[test]
fn grants() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(4))?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 2])?;
    peer.take(4, 1, 0)?;
    for (id, ask) in [(1, common::KEEP), (3, common::ECHO)] {
        peer.send(1, 4, id, ask)?;
        peer.send(8, 0, id, &3u32.to_be_bytes())?;
        peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 1])?;
        peer.take(4, 1, 0)?;
        peer.send(0, 1, id, b"abcdefgh")?;
        peer.take(1, 4, id)?;
        assert_eq!(peer.take(0, 0, id)?, b"abcd");
        peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 2])?;
        peer.take(4, 1, 0)?;
        assert_eq!(peer.take(0, 0, id)?, b"e");
        peer.send(8, 0, id, &9u32.to_be_bytes())?;
        assert_eq!(peer.take(0, 1, id)?, b"fgh");
    }
    for ask in [common::KEEP, common::ECHO] {
        let id = if ask == common::KEEP { 5 } else { 7 };
        peer.send(1, 4, id, ask)?;
        peer.send(8, 0, id, &0x7fff_ffffu32.to_be_bytes())?;
        assert_eq!(peer.take(3, 0, id)?, 3u32.to_be_bytes());
        peer.send(0, 1, id, b"late")?;
    }
    peer.ping()
}

/// whoever goes away while bodies lack leaves nobody behind in the place that the next one gets
#[test]
fn gone() -> io::Result<()> {
    let server = common::serve::<4>(8);
    for _ in 0..4 {
        let mut peer = http2::Peer::dial(server)?;
        for id in [1, 3, 5] {
            peer.send(1, 4, id, common::KEEP)?;
        }
        peer.ping()?;
        drop(peer);
        let mut peer = http2::Peer::dial(server)?;
        peer.send(0, 1, 3, b"abc")?;
        assert_eq!(peer.take(7, 0, 0)?, 1u64.to_be_bytes());
    }
    Ok(())
}

/// a row that is opened late, for an early stream, is found like all others
#[test]
fn early() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(8))?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    for ask in [common::KEEP, common::ECHO] {
        let first = if ask == common::KEEP { 1 } else { 7 };
        peer.send(1, 4, first, ask)?;
        for id in [first + 2, first + 4] {
            peer.get(id, "/ok")?;
            peer.take(1, 4, id)?;
        }
        peer.send(0, 1, first, b"abc")?;
        peer.take(1, 4, first)?;
        for (id, body) in [
            (first, b"abc".as_slice()),
            (first + 4, b"ok"),
            (first + 2, b"ok"),
        ] {
            peer.send(8, 0, id, &9u32.to_be_bytes())?;
            assert_eq!(peer.take(0, 1, id)?, body);
        }
    }
    Ok(())
}
