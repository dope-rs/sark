pub mod common;

use dope_test::http2;
use std::{io, io::Write as _};

#[test]
fn preface() -> io::Result<()> {
    use dope_test::Server;
    let address = common::serve::<8>();
    let mut peer = http2::Peer(Server::reach(address)?);
    for byte in http2::Peer::PREFACE {
        peer.0.write_all(&[*byte])?;
    }
    peer.send(6, 0, 0, b"12345678")?;
    let rows = [
        [0, 2, 0, 0, 0, 0],
        [0, 3, 0, 0, 0, 100],
        [0, 4, 0, 1, 0, 0],
        [0, 6, 0, 0, 64, 0],
    ];
    assert_eq!(peer.take(4, 0, 0)?, rows.as_flattened());
    assert_eq!(peer.take(8, 0, 0)?, [0, 127, 0, 1]);
    assert_eq!(peer.take(7, 0, 0)?, 1u64.to_be_bytes());
    let mut peer = http2::Peer(Server::reach(address)?);
    peer.0.write_all(b"GET / HTTP/1.1\r\n\r\n")?;
    peer.take(4, 0, 0)?;
    peer.take(8, 0, 0)?;
    assert_eq!(peer.take(7, 0, 0)?, 1u64.to_be_bytes());
    Ok(())
}

#[test]
fn answers() -> io::Result<()> {
    let mut table = common::table::Table::default();
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.get(1, "/ok")?;
    let block = peer.take(1, 4, 1)?;
    table.read(&block);
    assert!(block.starts_with(b"\x88\x5f\x19text/plain; charset=utf-8\x61\x1d"));
    assert_eq!(block[59..], *b"\x5c\x012");
    assert_eq!(peer.take(0, 1, 1)?, b"ok");
    peer.get(3, "/text")?;
    let block = peer.take(1, 4, 3)?;
    table.read(&block);
    assert!(block.ends_with(b"\x5c\x017\x00\x07x-count\x0242"));
    assert_eq!(peer.take(0, 1, 3)?, b"1234567");
    peer.send(1, 5, 5, b"\x02\x04HEAD\x86\x01\x01a\x04\x03/ok")?;
    // the length of the first answer has its row still, one more behind for each new date
    let block = peer.take(1, 5, 5)?;
    assert!(block.last() >= Some(&128), "{block:?}");
    let length = (b"content-length".to_vec(), b"2".to_vec());
    assert_eq!(table.read(&block).last(), Some(&length));
    peer.get(7, "/wait")?;
    peer.answer(7, b"awake")
}

#[test]
fn head() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.get(1, "/ok")?;
    peer.take(1, 4, 1)?;
    peer.take(0, 1, 1)?;
    let mut asks = http2::Peer::frame(1, 5, 3, b"\x02\x04HEAD\x86\x01\x01a\x04\x04/big");
    asks.extend(http2::Peer::head(5, 2, "/big", b"", true));
    peer.0.write_all(&asks)?;
    let head = peer.take(1, 5, 3)?;
    let get = peer.take(1, 4, 5)?;
    assert!(get.starts_with(b"\x88") && get.ends_with(b"\x0f\x0d\x06100000"));
    assert_eq!(head, get);
    Ok(())
}

#[test]
fn resize() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in [1, 5] {
        if id == 5 {
            peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 16, 0])?;
            peer.take(4, 1, 0)?;
        }
        for n in [id, id + 2] {
            peer.get(n, "/ok")?;
        }
        let block = peer.take(1, 4, id)?;
        if id == 5 {
            assert!(block.starts_with(b"\x20\x3f\xe1\x1f\x88\x5f\x19"));
        }
        peer.take(0, 1, id)?;
        let next = peer.take(1, 4, id + 2)?;
        if next.len() == 4 {
            assert_eq!(next, b"\x88\xc0\xbf\xbe");
        } else {
            // a new second says its date alone
            assert!(next.starts_with(b"\x88\xc0\x61\x1d") && next.ends_with(b"\xbf"));
            assert_eq!(next.len(), 34);
        }
        peer.take(0, 1, id + 2)?;
    }
    peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.get(9, "/ok")?;
    assert!(peer.take(1, 4, 9)?.starts_with(b"\x20\x88\x0f\x10\x19"));
    peer.take(0, 1, 9)?;
    peer.get(11, "/ok")?;
    let block = peer.take(1, 4, 11)?;
    assert!(block.starts_with(b"\x88\x0f\x10\x19") && block.ends_with(b"\x0f\x0d\x012"));
    Ok(())
}

#[test]
fn spill() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.get(1, "/spill")?;
    peer.send(6, 0, 0, b"12345678")?;
    let mut block = peer.take(1, 0, 1)?;
    block.extend(peer.take(9, 4, 1)?);
    assert!(block.starts_with(b"\x88\x5f\x19"));
    let lines = block[59..].strip_prefix(b"\x5c\x014").expect("size");
    assert_eq!(lines, b"\x00\x07x-count\x0242".repeat(1500));
    assert_eq!(peer.take(0, 1, 1)?, b"tail");
    peer.take(6, 1, 0)?;
    Ok(())
}

/// the heads of four answers on one connection, the first and the third have to wait
fn waits() -> io::Result<Vec<Vec<u8>>> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let mut heads = Vec::new();
    for (id, path) in [(1, "/spill"), (3, "/ok"), (5, "/spill"), (7, "/ok")] {
        peer.get(id, path)?;
        if path == "/ok" {
            heads.push(peer.take(1, 4, id)?);
            assert_eq!(peer.take(0, 1, id)?, b"ok");
        } else {
            let mut head = peer.take(1, 0, id)?;
            head.extend(peer.take(9, 4, id)?);
            assert_eq!(peer.take(0, 1, id)?, b"tail");
            heads.push(head);
        }
    }
    Ok(heads)
}

/// a head that has to wait is the next on the wire: what it says stands in the table of its peer
#[test]
fn kept() -> io::Result<()> {
    let is_kept = |heads: &[Vec<u8>]| {
        assert!(heads[0].starts_with(b"\x88\x5f\x19"));
        heads[1] == b"\x88\xc0\xbf\x5c\x012"
            && heads[2].starts_with(b"\x88\xc1\xc0\xbf\x00\x07x-count")
            && heads[3] == b"\x88\xc1\xc0\xbe"
    };
    // a new second writes the date anew
    let mut heads = waits()?;
    for _ in 0..2 {
        if !is_kept(&heads) {
            heads = waits()?;
        }
    }
    let sizes: Vec<_> = heads.iter().map(Vec::len).collect();
    assert!(is_kept(&heads), "{sizes:?}");
    Ok(())
}

#[test]
fn over() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 4, 1, common::ECHO)?;
    for n in 1..=8 {
        peer.send(0, 0, 1, &[n; 16384])?;
        if n == 2 {
            assert_eq!(peer.take(8, 0, 1)?, 65537u32.to_be_bytes());
        }
    }
    peer.send(0, 0, 1, b"x")?;
    assert!(peer.take(1, 4, 1)?.starts_with(b"\x08\x03413"));
    assert_eq!(peer.take(0, 1, 1)?, b"/echo");
    assert_eq!(peer.take(3, 0, 1)?, [0; 4]);
    peer.send(1, 4, 3, &[common::ECHO, b"\x0f\x0d\x06131073"].concat())?;
    assert!(peer.take(1, 4, 3)?.starts_with(b"\x08\x03413"));
    assert_eq!(peer.take(0, 1, 3)?, b"/echo");
    // nothing of this body has come: its peer hears that nobody reads when it sends some
    peer.send(0, 0, 3, b"x")?;
    assert_eq!(peer.take(3, 0, 3)?, [0; 4]);
    Ok(())
}

#[test]
fn trails() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let done = "/done";
    let term = b"\x40\x06x-done\x03yes".as_slice();
    let mut table = common::table::Table::default();
    let mut id = 1;
    let mut ask = |path: &str| {
        peer.get(id, path)?;
        let head = peer.take(1, 4, id)?;
        let mut tail = Vec::new();
        if path == done {
            assert_eq!(peer.take(0, 0, id)?, b"done");
            tail = peer.take(1, 5, id)?;
        } else {
            assert_eq!(peer.take(0, 1, id)?, b"ok");
        }
        id += 2;
        io::Result::Ok((head, tail))
    };
    let (head, tail) = ask(done)?;
    // the page with a line behind its body says no length
    assert!(head.starts_with(b"\x88\x5f\x19") && head.len() == 59);
    assert_eq!(tail, term);
    let end = [(b"x-done".to_vec(), b"yes".to_vec())];
    table.read(&head);
    assert_eq!(table.read(&tail), end);
    table.read(&ask("/ok")?.0);
    for _ in 0..3000 {
        for (path, size) in [("/ok", 4), (done, 3)] {
            let (head, tail) = ask(path)?;
            // 30 more in a new second
            assert!(matches!(head.len() - size, 0 | 30), "{head:?}");
            assert_eq!(table.read(&head).len(), size);
            if path == done {
                assert_eq!(
                    (tail.len(), table.read(&tail).as_slice()),
                    (1, end.as_slice())
                );
            }
        }
    }
    Ok(())
}

#[test]
fn list() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let mut block = common::OK.to_vec();
    block.extend([0x93; 450]);
    block.extend(b"\x40\x01x\x01b");
    peer.send(1, 5, 1, &block)?;
    assert!(peer.take(1, 5, 1)?.starts_with(b"\x08\x03431"));
    peer.send(1, 5, 3, &[common::OK, b"\xbe"].concat())?;
    peer.answer(3, b"ok")
}

#[test]
fn expect() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(
        1,
        4,
        1,
        &[common::ECHO, b"\x0f\x14\x0c100-continue"].concat(),
    )?;
    assert_eq!(peer.take(1, 4, 1)?, b"\x08\x03100");
    peer.send(0, 1, 1, b"abc")?;
    peer.answer(1, b"abc")
}

#[test]
fn drain() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 4, 1, common::ECHO)?;
    peer.send(7, 0, 0, &[0; 8])?;
    peer.get(3, "/ok")?;
    assert_eq!(peer.take(3, 0, 3)?, 7u32.to_be_bytes());
    peer.send(0, 1, 1, b"abc")?;
    peer.answer(1, b"abc")
}

#[test]
fn trailers() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for (id, bits, tail) in [
        (1, 4, &b""[..]),
        (3, 5, b"\x82"),
        (5, 5, b"\x0f\x0d\x013"),
        (7, 5, b"\x00\x01x\x01a"),
    ] {
        peer.send(1, 4, id, common::ECHO)?;
        peer.send(0, 0, id, b"abc")?;
        peer.send(1, bits, id, tail)?;
        if id == 7 {
            peer.answer(id, b"abc")?;
        } else {
            assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes());
        }
    }
    Ok(())
}

#[test]
fn length() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let block = [common::ECHO, b"\x0f\x0d\x013"].concat();
    for (id, body) in [(1, &b""[..]), (3, b"ab"), (5, b"abcd"), (7, b"abc")] {
        peer.send(1, 4 | u8::from(body.is_empty()), id, &block)?;
        if !body.is_empty() {
            peer.send(0, 9, id, &[&[1], body, &[0]].concat())?;
        }
        if id == 7 {
            peer.answer(id, body)?;
        } else {
            assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes());
        }
    }
    Ok(())
}

/// a HEAD ends with its head, also where a long body or trailers would follow
#[test]
fn silent() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let paths = [
        "/ok",
        "/big",
        "/done",
        "/tail?200",
        "/tail?50000",
        "/term?3",
    ];
    for (id, path) in (1..).step_by(2).zip(paths) {
        let head = b"\x02\x04HEAD\x86\x01\x01a\x04";
        let ask = [&head[..], &[path.len() as u8], path.as_bytes()].concat();
        peer.send(1, 5, id, &ask)?;
        assert_eq!(peer.take(1, 5, id)?[0], 0x88, "{path}");
    }
    peer.get(21, "/ok")?;
    peer.answer(21, b"ok")
}

#[test]
fn early() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 4, 1, common::OK)?;
    peer.answer(1, b"ok")?;
    peer.send(0, 0, 1, b"abc")?;
    assert_eq!(peer.take(3, 0, 1)?, [0; 4]);
    peer.send(1, 5, 1, b"\x41\x01a")?;
    peer.send(1, 5, 3, b"\x82\x86\xbe\x04\x03/ok")?;
    peer.answer(3, b"ok")
}

#[test]
fn fields() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for (id, bad) in [
        (1, &b"\x00\x01X\x01a"[..]),
        (3, b"\x82"),
        (5, b"\x00\x02te\x03bad"),
        (7, b"\x40\x01A\x01x\x41\x01a"),
    ] {
        peer.send(1, 1, id, common::OK)?;
        peer.send(9, 4, id, bad)?;
        assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes());
    }
    peer.send(1, 5, 9, b"\x82\x86\xbe\x04\x03/ok")?;
    peer.answer(9, b"ok")?;
    peer.send(1, 5, 11, &[128])?;
    assert_eq!(&peer.take(7, 0, 0)?[4..], &9u32.to_be_bytes());
    Ok(())
}

#[test]
fn bomb() -> io::Result<()> {
    let address = common::serve::<8>();
    let row = [&[64, 127, 161, 30][..], &[b'n'; 4000], b"\x01v"].concat();
    for (id, bits, count) in [
        (3, 5, 13),
        (3, 4, 13),
        (1, 5, 13),
        (3, 1, 13),
        (3, 5, 5),
        (1, 5, 5),
        (3, 5, 0),
    ] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(1, 4, 1, &[common::ECHO, &row].concat())?;
        if count == 0 {
            peer.send(1, bits, id, &[15, 47, 0].repeat(13))?;
        } else {
            peer.send(1, bits, id, &vec![190; count])?;
        }
        if bits == 1 {
            peer.send(9, 4, id, b"\x82\x82")?;
        }
        if count != 5 {
            assert_eq!(peer.take(7, 0, 0)?, [0, 0, 0, 1, 0, 0, 0, 11]);
        } else if id == 1 {
            assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes());
        } else {
            assert!(peer.take(1, 5, id)?.starts_with(b"\x08\x03431"));
        }
    }
    Ok(())
}

#[test]
fn idle() -> io::Result<()> {
    let address = common::serve::<12>();
    for (kind, id, body) in [
        (0, 3, &b"x"[..]),
        (3, 3, &[0; 4]),
        (8, 3, &[0, 0, 0, 1]),
        (1, 2, common::OK),
        (3, 2, &[0; 4]),
    ] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(2, 0, 3, &[0; 5])?;
        peer.send(255, 0, 3, b"anything")?;
        peer.send(kind, 5, id, body)?;
        assert_eq!(peer.take(7, 0, 0)?, 1u64.to_be_bytes());
    }
    Ok(())
}

#[test]
fn closed() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    for id in [3, 5] {
        peer.get(id, "/ok")?;
        peer.take(1, 4, id)?;
        peer.send(2, 0, id, &[0; 5])?;
        if id == 3 {
            peer.send(1, 5, id, b"")?;
        } else {
            peer.send(0, 1, id, b"")?;
        }
        assert_eq!(peer.take(3, 0, id)?, 5u32.to_be_bytes());
    }
    for id in [1, 3, 5] {
        peer.send(2, 0, id, &[0; 5])?;
        peer.send(8, 0, id, &100u32.to_be_bytes())?;
        peer.send(3, 0, id, &[0; 4])?;
        peer.send(8, 0, id, &[0; 4])?;
        peer.send(2, 0, id, &[0; 4])?;
    }
    peer.ping()
}

#[test]
fn refused() -> io::Result<()> {
    use crate::common::NEVER;
    // half of the pool holds the second place, and not the two that come behind it
    for (pool, count, bits, ask) in [
        (4 * common::PLACE, 2, 5, NEVER),
        (1 << 30, 100, 5, NEVER),
        (4 * common::PLACE, 2, 4, common::ECHO),
        (1 << 30, 100, 4, common::ECHO),
        (4 * common::PLACE, 2, 4, common::KEEP),
        (1 << 30, 100, 4, common::KEEP),
    ] {
        let address = common::lends::<4>(pool);
        let mut peer = http2::Peer::dial(address)?;
        for n in 0..=count {
            peer.send(1, bits, 1 + 2 * n, ask)?;
        }
        assert_eq!(peer.take(3, 0, 1 + 2 * count)?, 7u32.to_be_bytes());
        peer.get(203, "/ok")?;
        if count == 100 {
            assert_eq!(peer.take(3, 0, 203)?, 7u32.to_be_bytes());
        } else {
            peer.answer(203, b"ok")?;
        }
        let mut next = http2::Peer::dial(address)?;
        next.get(1, "/ok")?;
        next.answer(1, b"ok")?;
        peer.send(3, 0, 1, &[0; 4])?;
        peer.get(205, "/ok")?;
        peer.answer(205, b"ok")?;
    }
    Ok(())
}

/// a request that waits for its body keeps what its page asks of its head: out of a long one only where there is room
#[test]
fn long() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::lends::<4>(64 << 10))?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    // this text stays, so of the half for gifts some 12 KB are left
    peer.get(1, "/fill?20000")?;
    peer.take(1, 4, 1)?;
    let lines = http2::Peer::field("x-line", &"y".repeat(100)).repeat(93);
    let head = |id| http2::Peer::head(id, 3, "/keep", &lines, false);
    peer.0.write_all(&head(3))?;
    assert_eq!(peer.take(3, 0, 3)?, 7u32.to_be_bytes());
    peer.send(1, 4, 5, common::KEEP)?;
    peer.reset(1)?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 255, 255])?;
    peer.take(4, 1, 0)?;
    peer.0.write_all(&head(7))?;
    for id in [5, 7] {
        peer.send(0, 1, id, b"done")?;
        peer.answer(id, b"done")?;
    }
    Ok(())
}

/// what a peer has a connection remember of its heads is owed: where there is no room for it, it goes, and nobody else
#[test]
fn remembered() -> io::Result<()> {
    let address = common::lends::<4>(4 << 10);
    let mut ask = http2::Peer::dial(address)?;
    let mut peer = http2::Peer::dial(address)?;
    let block = |count: u8| {
        let mut block = common::OK.to_vec();
        for n in 0..count {
            block.extend([b"\x40\x02x", &[b'a' + n][..], b"\x7e", &[b'y'; 126]].concat());
        }
        block
    };
    for id in [1, 3] {
        // its row pays for a few letters
        peer.send(1, 5, id, &block(4))?;
        peer.answer(id, b"ok")?;
        peer.ping()?;
    }
    peer.send(1, 5, 5, &block(24))?;
    peer.answer(5, b"ok")?;
    ask.get(1, "/ok")?;
    ask.answer(1, b"ok")?;
    use std::io::ErrorKind;
    let end = loop {
        match peer.more() {
            Ok(Some(_)) => {}
            Ok(None) => break None,
            Err(error) => break Some(error.kind()),
        }
    };
    assert_ne!(end, Some(ErrorKind::WouldBlock), "it stays");
    ask.get(3, "/ok")?;
    ask.answer(3, b"ok")
}

/// an answer whose head is out ends in the middle if there is no place for its stream; one whose text finds none says so
#[test]
fn processed() -> io::Result<()> {
    const SIZE: u64 = 20_000;
    let mut peer = http2::Peer::dial(common::lends::<4>(2 * SIZE + common::PLACE))?;
    peer.send(1, 4, 1, common::ECHO)?;
    peer.get(5, &format!("/fill?{SIZE}"))?;
    peer.take(1, 4, 5)?;
    assert_eq!(peer.take(3, 0, 5)?, 8u32.to_be_bytes());
    peer.get(7, "/big")?;
    let busy = b"\x08\x03503";
    assert!(peer.take(1, 5, 7)?.starts_with(busy));
    peer.send(0, 1, 1, b"done")?;
    peer.answer(1, b"done")?;
    peer.get(9, "/doze?90000")?;
    assert!(peer.take(1, 5, 9)?.starts_with(busy));
    peer.get(11, "/ok")?;
    peer.answer(11, b"ok")
}

#[test]
fn sparse() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in [1, 257, 513] {
        peer.send(1, 4, id, common::ECHO)?;
        peer.send(0, 0, id, &id.to_be_bytes())?;
    }
    peer.send(3, 0, 257, &[0; 4])?;
    peer.send(1, 4, 0x7fff_ffff, common::ECHO)?;
    peer.send(0, 1, 257, b"gone")?;
    assert_eq!(peer.take(3, 0, 257)?, 5u32.to_be_bytes());
    for id in [513, 1] {
        peer.send(0, 1, id, b"")?;
        peer.answer(id, &id.to_be_bytes())?;
    }
    peer.send(0, 1, 0x7fff_ffff, b"last")?;
    peer.answer(0x7fff_ffff, b"last")
}

#[test]
fn aside() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 4, 1, common::ECHO)?;
    let mut bytes = Vec::new();
    for (kind, bits, id, body) in [
        (8, 0, 1, &[0, 0, 0, 9][..]),
        (1, 5, 3, b""),
        (0, 0, 1, b"still "),
        (1, 5, 5, b""),
        (0, 1, 1, b"here"),
    ] {
        bytes.extend(http2::Peer::frame(kind, bits, id, body));
    }
    peer.0.write_all(&bytes)?;
    for id in [3, 5] {
        assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes());
    }
    peer.answer(1, b"still here")
}

#[test]
fn credit() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.get(1, "/ok")?;
    peer.take(1, 4, 1)?;
    peer.get(3, "/ok")?;
    peer.take(1, 4, 3)?;
    peer.send(8, 0, 3, &2u32.to_be_bytes())?;
    assert_eq!(peer.take(0, 1, 3)?, b"ok");
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 1])?;
    peer.take(4, 1, 0)?;
    assert_eq!(peer.take(0, 0, 1)?, b"o");
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.send(8, 0, 1, &1u32.to_be_bytes())?;
    peer.ping()?;
    peer.send(8, 0, 1, &1u32.to_be_bytes())?;
    assert_eq!(peer.take(0, 1, 1)?, b"k");
    Ok(())
}

#[test]
fn overflow() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 4, 1, common::ECHO)?;
    peer.send(8, 0, 1, &i32::MAX.to_be_bytes())?;
    assert_eq!(peer.take(3, 0, 1)?, 3u32.to_be_bytes());
    peer.send(1, 4, 3, common::ECHO)?;
    peer.send(8, 0, 3, &[0; 4])?;
    assert_eq!(peer.take(3, 0, 3)?, 1u32.to_be_bytes());
    peer.send(8, 0, 0, &i32::MAX.to_be_bytes())?;
    assert_eq!(&peer.take(7, 0, 0)?[4..], &3u32.to_be_bytes());
    Ok(())
}

#[test]
fn flow() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.0
        .write_all(&http2::Peer::head(1, 3, "/flow", b"", false))?;
    peer.take(1, 4, 1)?;
    for i in 1..=4 {
        peer.send(0, 0, 1, &[i; 16384])?;
    }
    assert_eq!(peer.take(8, 0, 1)?, 65536u32.to_be_bytes());
    for i in 5..=8 {
        peer.send(0, 0, 1, &[i; 16384])?;
    }
    peer.ping()?;
    peer.send(0, 0, 1, b"x")?;
    assert_eq!(peer.take(3, 0, 1)?, 3u32.to_be_bytes());
    peer.0
        .write_all(&http2::Peer::head(3, 3, "/flow", b"", false))?;
    peer.take(1, 4, 3)?;
    peer.send(0, 1, 3, b"abc")?;
    peer.send(8, 0, 3, &3u32.to_be_bytes())?;
    assert_eq!(peer.take(0, 0, 3)?, b"abc");
    assert_eq!(peer.take(0, 1, 3)?, b"");
    peer.0
        .write_all(&http2::Peer::head(5, 3, "/lost", b"", true))?;
    peer.take(1, 4, 5)?;
    assert_eq!(peer.take(3, 0, 5)?, 2u32.to_be_bytes());
    Ok(())
}

#[test]
fn consumed() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.0
        .write_all(&http2::Peer::head(1, 3, "/flow", b"", false))?;
    peer.take(1, 4, 1)?;
    for n in 1..=2 {
        peer.send(0, 0, 1, &[n; 16384])?;
    }
    // half of its window is gone: its page takes 128 KiB in all, so much may lie here
    assert_eq!(peer.take(8, 0, 1)?, 65536u32.to_be_bytes());
    let mut body = Vec::new();
    for end in [32640, 32768] {
        peer.ping()?;
        let more = end - body.len() as u32;
        peer.send(8, 0, 1, &more.to_be_bytes())?;
        while body.len() < end as usize {
            body.extend(peer.take(0, 0, 1)?);
        }
        assert_eq!(body.len(), end as usize);
    }
    assert_eq!(body, [[1; 16384], [2; 16384]].concat());
    peer.ping()?;
    peer.send(0, 1, 1, b"")?;
    peer.take(0, 1, 1)?;
    Ok(())
}

#[test]
fn load() -> io::Result<()> {
    let address = common::serve::<4>();
    let mut peer = http2::Peer::dial(address)?;
    peer.get(1, "/big")?;
    peer.take(1, 4, 1)?;
    let mut next = http2::Peer::dial(address)?;
    next.get(1, "/ok")?;
    next.answer(1, b"ok")?;
    let mut seen = 0;
    while seen < 65535 {
        let part = peer.take(0, 0, 1)?;
        assert!(!part.is_empty() && part.len() <= 16384 && part.iter().all(|&x| x == 12));
        seen += part.len();
    }
    assert_eq!(seen, 65535);
    peer.send(8, 0, 1, &50000u32.to_be_bytes())?;
    peer.ping()?;
    peer.send(8, 0, 0, &50000u32.to_be_bytes())?;
    while seen < 100000 {
        let part = peer.take(0, u8::from(100000 - seen <= 16375), 1)?;
        seen += part.len();
        assert!(!part.is_empty() && part.iter().all(|&x| x == 12));
    }
    assert_eq!(seen, 100000);
    Ok(())
}

#[test]
fn floods() -> io::Result<()> {
    let address = common::serve::<12>();
    for kind in [0, 1, 3, 4, 8, 9] {
        let mut peer = http2::Peer::dial(address)?;
        if kind == 0 {
            peer.send(1, 4, 1, common::ECHO)?;
        }
        if kind > 7 {
            peer.get(1, "/big")?;
            peer.take(1, 4, 1)?;
            let mut seen = 0;
            while seen < 65535 {
                seen += peer.take(0, 0, 1)?.len();
            }
            let wide = if kind == 8 { 0 } else { 1 };
            peer.send(8, 0, wide, &50000u32.to_be_bytes())?;
        }
        for n in 0..128 {
            let id = 2 * n + 1;
            match kind {
                0 => peer.send(0, 0, 1, b"")?,
                1 => peer.send(1, 5, id, b"")?,
                3 => {
                    peer.send(1, 4, id, common::ECHO)?;
                    peer.send(3, 0, id, &[0; 4])?;
                }
                4 => peer.send(4, 0, 0, b"")?,
                8 => peer.send(8, 0, 1, &2u32.to_be_bytes())?,
                _ => peer.send(8, 0, 0, &100u32.to_be_bytes())?,
            }
            if n != 127 {
                match kind {
                    1 => assert_eq!(peer.take(3, 0, id)?, 1u32.to_be_bytes()),
                    4 => assert!(peer.take(4, 1, 0)?.is_empty()),
                    8 => assert_eq!(peer.take(0, 0, 1)?, [12; 2]),
                    9 => assert_eq!(peer.take(0, 0, 1)?, [12; 100]),
                    _ => {}
                }
            }
        }
        assert_eq!(&peer.take(7, 0, 0)?[4..], &11u32.to_be_bytes(), "{kind}");
    }
    Ok(())
}

#[test]
fn pings() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for n in 0..600 {
        let id = 2 * n + 1;
        peer.get(id, "/ok")?;
        peer.answer(id, b"ok")?;
        peer.send(8, 0, 0, &2u32.to_be_bytes())?;
        peer.send(3, 0, id, &[0; 4])?;
        peer.ping()?;
    }
    Ok(())
}

#[test]
fn late() -> io::Result<()> {
    let address = common::serve::<4>();
    for (id, path) in [(1, "/late"), (3, "/long")] {
        let mut peer = http2::Peer::dial(address)?;
        peer.0
            .write_all(&http2::Peer::head(id, 3, path, b"", false))?;
        for n in 1..=4 {
            peer.send(0, 0, id, &[n; 16384])?;
        }
        let mut frame = peer.read()?;
        // the page has read nothing yet, but half of its window is gone
        if frame.kind == 8 {
            assert_eq!(frame.body, 65536u32.to_be_bytes());
            frame = peer.read()?;
        }
        if id == 1 {
            assert_eq!((frame.kind, frame.bits), (1, 4));
        } else {
            assert_eq!((frame.kind, frame.bits), (1, 0));
            peer.take(9, 4, id)?;
        }
        assert_eq!(peer.take(8, 0, id)?, 65536u32.to_be_bytes());
        peer.send(0, 1, id, b"end")?;
        assert_eq!(peer.take(0, 0, id)?, b"end");
        assert!(peer.take(0, 1, id)?.is_empty());
    }
    Ok(())
}

#[test]
fn crowd() -> io::Result<()> {
    let address = common::serve::<16>();
    for last in (900..1140).step_by(20) {
        let mut peer = http2::Peer::dial(address)?;
        let mut asks = Vec::new();
        let mut paths = vec!["/fill?16000".to_owned(); 4];
        paths.extend([format!("/fill?{last}"), "/disk".to_owned()]);
        for (id, path) in (1..).step_by(2).zip(&paths) {
            asks.extend(http2::Peer::head(id, 2, path, b"", true));
        }
        peer.0.write_all(&asks)?;
        for (id, size) in [(1, 16000), (3, 16000), (5, 16000), (7, 16000), (9, last)] {
            peer.take(1, 4, id)?;
            let mut left = size;
            while left != 0 {
                let part = peer.read()?;
                assert_eq!((part.kind, part.id), (0, id));
                left -= part.body.len();
            }
        }
        peer.take(1, 4, 11)?;
        assert_eq!(peer.take(0, 0, 11)?, b"12345", "{last}");
        assert!(peer.take(0, 1, 11)?.is_empty());
    }
    Ok(())
}

#[test]
fn tails() -> io::Result<()> {
    let term = b"\x00\x06x-done\x03yes";
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.get(1, "/tail?16385")?;
    peer.take(1, 4, 1)?;
    let mut body = peer.take(0, 0, 1)?;
    body.extend(peer.take(0, 0, 1)?);
    assert_eq!(body, [7; 16385]);
    assert_eq!(peer.take(1, 5, 1)?, term);
    peer.send(4, 0, 0, &[0, 4, 0, 0, 0, 1])?;
    peer.take(4, 1, 0)?;
    peer.get(3, "/tail?2")?;
    peer.take(1, 4, 3)?;
    assert_eq!(peer.take(0, 0, 3)?, [7]);
    peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.send(8, 0, 3, &9u32.to_be_bytes())?;
    assert_eq!(peer.take(0, 0, 3)?, [7]);
    assert_eq!(peer.take(1, 5, 3)?, [b"\x20", term.as_slice()].concat());
    peer.send(4, 0, 0, &[0, 4, 0, 0, 255, 255])?;
    peer.take(4, 1, 0)?;
    for (id, count) in [(5, 3000), (7, 6000)] {
        peer.get(id, &format!("/term?{count}"))?;
        peer.take(1, 4, id)?;
        assert_eq!(peer.take(0, 0, id)?, b"done");
        let mut block = peer.take(1, 1, id)?;
        let count = 12 * count;
        while block.len() < count {
            let rest = count - block.len();
            let part = peer.take(9, if rest > 16384 { 0 } else { 4 }, id)?;
            assert!(!part.is_empty() && part.len() <= 16384);
            block.extend(part);
        }
        assert_eq!(block, b"\x00\x07x-count\x0242".repeat(count / 12));
    }
    Ok(())
}

#[test]
fn budget() -> io::Result<()> {
    room(common::ECHO)?;
    room(common::KEEP)
}

fn room(ask: &[u8]) -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    for id in (1..130).step_by(2) {
        peer.send(1, 4, id, ask)?;
        for _ in 0..2 {
            peer.send(0, 0, id, &[1; 16384])?;
        }
        if id < 127 {
            assert_eq!(peer.take(8, 0, id)?, 65537u32.to_be_bytes());
        }
    }
    peer.ping()?;
    peer.send(0, 1, 1, b"")?;
    peer.take(1, 4, 1)?;
    for bits in [0, 1] {
        assert_eq!(peer.take(0, bits, 1)?, [1; 16384]);
    }
    assert_eq!(peer.take(8, 0, 127)?, 65537u32.to_be_bytes());
    peer.send(3, 0, 5, &[0; 4])?;
    assert_eq!(peer.take(8, 0, 129)?, 65537u32.to_be_bytes());
    for _ in 0..4 {
        peer.send(0, 8, 129, &[&[255], [1; 16383].as_slice()].concat())?;
    }
    peer.send(0, 0, 129, &[1; 2])?;
    assert_eq!(peer.take(8, 0, 129)?, 1024u32.to_be_bytes());
    Ok(())
}

#[test]
fn star() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 5, 1, b"\x02\x07CONNECT\x01\x01*")?;
    assert_eq!(peer.take(1, 5, 1)?[0], 0x8d);
    peer.send(1, 5, 3, b"\x02\x07OPTIONS\x86\x01\x01a\x04\x01*")?;
    assert_eq!(peer.take(1, 5, 3)?[0], 0x89);
    Ok(())
}

#[test]
fn policy() -> io::Result<()> {
    use std::time::{Duration, Instant};
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let start = Instant::now();
    peer.get(1, "/never")?;
    assert_eq!(peer.take(3, 0, 1)?, 8u32.to_be_bytes());
    assert!(start.elapsed() >= Duration::from_secs(3));
    Ok(())
}

#[test]
fn dropped() -> io::Result<()> {
    // half of it holds a head of 18 KB, which lies in 32, and no second place beside that
    let mut peer = http2::Peer::dial(common::lends::<4>(65 << 10))?;
    peer.send(4, 0, 0, &[0, 1, 0, 0, 0, 0])?;
    peer.take(4, 1, 0)?;
    peer.send(1, 4, 1, common::KEEP)?;
    peer.get(3, "/spill")?;
    assert_eq!(peer.take(3, 0, 3)?, 8u32.to_be_bytes());
    peer.get(5, "/ok")?;
    assert!(peer.take(1, 4, 5)?.starts_with(b"\x20\x88\x0f\x10\x19"));
    Ok(())
}

#[test]
fn ended() -> io::Result<()> {
    let address = common::serve::<8>();
    for (kind, bits, id, body, code) in [
        (1, 5, 3, common::OK, 1),
        (1, 5, 1, common::OK, 1),
        (0, 1, 5, b"more", 5),
        (0, 0, 3, b"more", 5),
    ] {
        let mut peer = http2::Peer::dial(address)?;
        peer.get(5, "/ok")?;
        peer.answer(5, b"ok")?;
        peer.send(kind, bits, id, body)?;
        if kind == 1 {
            assert_eq!(peer.take(7, 0, 0)?, [0, 0, 0, 5, 0, 0, 0, code]);
        } else {
            assert_eq!(peer.take(3, 0, id)?, [0, 0, 0, code]);
        }
    }
    Ok(())
}

#[test]
fn answered() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<1>())?;
    for n in 0..300 {
        let id = 2 * n + 1;
        peer.send(1, 4, id, common::OK)?;
        peer.answer(id, b"ok")?;
        peer.send(0, 1, id, b"late")?;
    }
    peer.ping()
}
