pub mod common;

use dope_test::{alloc, http2};
use sark::reply;
use std::io;

#[global_allocator]
static HEAP: alloc::Tracker = alloc::Tracker;

const FRONT: &[u8] = b"\x82\x86\x04\x06/lines";
const LINES: &[u8] = b"\x82\x86\x01\x01h\x04\x06/lines";
const TEXT: &[u8] = b"GET\n/lines\n\nh\nhost:h\n";

fn end(peer: &mut http2::Peer, last: u32, code: u8) -> io::Result<()> {
    let frame = peer.take(7, 0, 0)?;
    assert_eq!(frame, [&last.to_be_bytes(), &[0, 0, 0, code][..]].concat());
    Ok(())
}

fn row(peer: &mut http2::Peer, id: u32, index: usize, expected: &[u8]) -> io::Result<()> {
    let host = expected.strip_prefix(b":authority:");
    let mut wire = reply::Sheet::default();
    wire.run(if host.is_some() { FRONT } else { LINES });
    number(&mut wire, (7, 128), index + 62);
    peer.send(1, 5, id, wire.text())?;
    if expected.is_empty() {
        return end(peer, id.saturating_sub(2), 9);
    }
    if expected.starts_with(b"A:") || expected.starts_with(b":status") {
        assert_eq!(peer.take(3, 0, id)?, [0, 0, 0, 1]);
        return Ok(());
    }
    let text = match host {
        Some(h) => [b"GET\n/lines\n\n".as_slice(), h, b"\nhost:", h, b"\n"].concat(),
        None => [TEXT, expected, b"\n"].concat(),
    };
    peer.answer(id, &text)
}

#[test]
fn empty() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    // the first letters that a worker keeps begin the lists of its purse
    peer.get(1, "/ok")?;
    peer.answer(1, b"ok")?;
    peer.get(3, "/meter")?;
    peer.answer(3, &0usize.to_be_bytes())?;
    peer.send(1, 5, 5, &[130, 134])?;
    assert_eq!(peer.take(3, 0, 5)?, [0, 0, 0, 1]);
    peer.get(7, "/meter")?;
    peer.answer(7, &0usize.to_be_bytes())?;
    peer.send(1, 5, 9, b"\x41\x01a")?;
    assert_eq!(peer.take(3, 0, 9)?, [0, 0, 0, 1]);
    peer.get(11, "/meter")?;
    peer.take(1, 4, 11)?;
    let bytes = peer.take(0, 1, 11)?;
    assert!(usize::from_be_bytes(bytes.try_into().expect("size")) < 1024);
    row(&mut peer, 13, 0, b":authority:a")
}

fn vector(prior: &[&[u8]], bytes: &[u8], ends: &[usize], rows: &[&[u8]]) -> io::Result<()> {
    let address = common::serve::<8>();
    for cut in 0..=bytes.len() {
        let mut peer = http2::Peer::dial(address)?;
        let mut id = 1;
        for &block in prior.iter().chain([&bytes[..cut]].iter()) {
            peer.send(1, 5, id, block)?;
            if id == 1 + 2 * prior.len() as u32
                && cut != bytes.len()
                && cut != 0
                && !ends.contains(&cut)
            {
                end(&mut peer, id.saturating_sub(2), 9)?;
                break;
            }
            if block.starts_with(&[130]) && block.len() >= 4 {
                assert_eq!(peer.take(1, 5, id)?[0], 0x8d);
            } else {
                assert_eq!(peer.take(3, 0, id)?, [0, 0, 0, 1]);
            }
            id += 2;
        }
        if cut == bytes.len() {
            for (i, expected) in rows.iter().enumerate() {
                row(&mut peer, id, i, expected)?;
                id += 2;
            }
            row(&mut peer, id, rows.len(), b"")?;
        }
    }
    Ok(())
}

#[test]
fn fields() -> io::Result<()> {
    let custom = b"\x40\x0acustom-key\x0dcustom-header";
    vector(&[], custom, &[], &[b"custom-key:custom-header"])?;
    let path = b"\x04\x0c/sample/path".as_slice();
    let secret = b"\x10\x08password\x06secret".as_slice();
    for block in [path, secret, b"\x82"] {
        vector(&[], block, &[], &[])?;
    }
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    peer.send(1, 5, 1, &[b"\x82\x86\x01\x01a", path, secret].concat())?;
    peer.answer(1, b"GET\n/sample/path\n\na\nhost:a\npassword:secret\n")
}

#[test]
fn requests() -> io::Result<()> {
    let host = b":authority:www.example.com".as_slice();
    let cache = b"cache-control:no-cache".as_slice();
    for [first, second, third] in [
        [
            b"\x82\x86\x84\x41\x0fwww.example.com".as_slice(),
            b"\x82\x86\x84\xbe\x58\x08no-cache",
            b"\x82\x87\x85\xbf\x40\x0acustom-key\x0ccustom-value",
        ],
        [
            b"\x82\x86\x84\x41\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff",
            b"\x82\x86\x84\xbe\x58\x86\xa8\xeb\x10\x64\x9c\xbf",
            b"\x82\x87\x85\xbf\x40\x88\x25\xa8\x49\xe9\x5b\xa9\x7d\x7f\x89\x25\xa8\x49\xe9\x5b\xb8\xe8\xb4\xbf",
        ],
    ] {
        vector(&[], first, &[1, 2, 3], &[host])?;
        vector(&[first], second, &[1, 2, 3, 4], &[cache, host])?;
        let rows = [b"custom-key:custom-value".as_slice(), cache, host];
        vector(&[first, second], third, &[1, 2, 3, 4], &rows)?;
    }
    Ok(())
}

#[test]
fn replies() -> io::Result<()> {
    let place = b"location:https://www.example.com".as_slice();
    let date = b"date:Mon, 21 Oct 2013 20:13:21 GMT".as_slice();
    let cache = b"cache-control:private".as_slice();
    for (first, second, third, ends, more) in [
        (
            b"\x48\x03302\x58\x07private\x61\x1dMon, 21 Oct 2013 20:13:21 GMT\x6e\x17https://www.example.com".as_slice(),
            b"\x48\x03307\xc1\xc0\xbf".as_slice(),
            b"\x88\xc1\x61\x1dMon, 21 Oct 2013 20:13:22 GMT\xc0\x5a\x04gzip\x77\x38foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1".as_slice(),
            [5, 14, 45],
            [1, 2, 33, 34, 40],
        ),
        (
            b"\x48\x82\x64\x02\x58\x85\xae\xc3\x77\x1a\x4b\x61\x96\xd0\x7a\xbe\x94\x10\x54\xd4\x44\xa8\x20\x05\x95\x04\x0b\x81\x66\xe0\x82\xa6\x2d\x1b\xff\x6e\x91\x9d\x29\xad\x17\x18\x63\xc7\x8f\x0b\x97\xc8\xe9\xae\x82\xae\x43\xd3",
            b"\x48\x83\x64\x0e\xff\xc1\xc0\xbf",
            b"\x88\xc1\x61\x96\xd0\x7a\xbe\x94\x10\x54\xd4\x44\xa8\x20\x05\x95\x04\x0b\x81\x66\xe0\x84\xa6\x2d\x1b\xff\xc0\x5a\x83\x9b\xd9\xab\x77\xad\x94\xe7\x82\x1d\xd7\xf2\xe6\xc7\xb3\x35\xdf\xdf\xcd\x5b\x39\x60\xd5\xaf\x27\x08\x7f\x36\x72\xc1\xab\x27\x0f\xb5\x29\x1f\x95\x87\x31\x60\x65\xc0\x03\xed\x4e\xe5\xb1\x06\x3d\x50\x07",
            [4, 11, 35],
            [1, 2, 26, 27, 32],
        ),
    ] {
        let size = &[63, 225, 1];
        vector(&[size], first, &ends, &[place, date, cache, b":status:302"])?;
        let rows = [b":status:307".as_slice(), place, date, cache];
        vector(&[size, first], second, &[5, 6, 7], &rows)?;
        let rows = [
            b"set-cookie:foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1".as_slice(),
            b"content-encoding:gzip",
            b"date:Mon, 21 Oct 2013 20:13:22 GMT",
        ];
        vector(&[size, first, second], third, &more, &rows)?;
    }
    Ok(())
}

fn number(wire: &mut reply::Sheet<'_>, (bits, first): (u32, u8), number: usize) {
    use sark::pack::Integer;
    let (bytes, size) = Integer::spell(bits, first, number as u64);
    wire.run(&bytes[..size]);
}

fn insert(wire: &mut reply::Sheet<'_>, line: &[u8]) {
    let value = &line[2..];
    wire.run([64, 1, line[0]]);
    number(wire, (7, 0), value.len());
    wire.run(value);
}

#[test]
fn model() -> io::Result<()> {
    use dope_test::Dice;
    use std::collections::VecDeque;
    let address = common::serve::<16>();
    let mut dice = Dice(77);
    let mut rows = VecDeque::<Vec<u8>>::new();
    let mut limit = 4096;
    let mut size = 0;
    let wide = || -> io::Result<http2::Peer> {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(8, 0, 0, &16_000_000u32.to_be_bytes())?;
        Ok(peer)
    };
    let (mut live, mut peer) = (wide()?, wide()?);
    for turn in 0..16_384 {
        let first = 6 * (turn % 16) + 1;
        // a table without room is a new one (RFC 7541, 4.4)
        let mut wire = reply::Sheet::default();
        number(&mut wire, (5, 32), 0);
        number(&mut wire, (5, 32), limit);
        wire.run(LINES);
        let mut text = TEXT.to_vec();
        for line in rows.iter().rev() {
            insert(&mut wire, line);
            text.extend(line);
            text.push(b'\n');
        }
        peer.send(1, 5, first, wire.text())?;
        peer.answer(first, &text)?;
        let n = dice.word() as usize;
        let mut wire = reply::Sheet::default();
        text.truncate(TEXT.len());
        if n.is_multiple_of(17) {
            limit = (n >> 8) % 4097;
            number(&mut wire, (5, 32), limit);
            wire.run(LINES);
        } else {
            let mut line = vec![b'a' + ((n >> 28) & 15) as u8, b':'];
            line.resize(2 + n % 277, b'a' + ((n >> 16) & 15) as u8);
            wire.run(LINES);
            insert(&mut wire, &line);
            text.extend(&line);
            text.push(b'\n');
            size += line.len() + 31;
            rows.push_front(line);
        }
        while size > limit {
            size -= rows.pop_back().expect("oldest").len() + 31;
        }
        for (socket, id) in [(&mut live, 4 * turn + 1), (&mut peer, first + 2)] {
            socket.send(1, 5, id, wire.text())?;
            socket.answer(id, &text)?;
        }
        if !rows.is_empty() {
            let index = (n >> 12) % rows.len();
            row(&mut live, 4 * turn + 3, index, &rows[index])?;
        }
        // a row too far ends the connection: one turn of sixteen asks for it, the others for the oldest
        if turn % 16 == 15 {
            row(&mut peer, first + 4, rows.len(), b"")?;
            peer = wide()?;
        } else if let Some(line) = rows.back() {
            row(&mut peer, first + 4, rows.len() - 1, line)?;
        } else {
            peer.get(first + 4, "/ok")?;
            peer.answer(first + 4, b"ok")?;
        }
    }
    Ok(())
}

#[test]
fn far() -> io::Result<()> {
    const COUNT: usize = 100;
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let mut id = 1;
    for at in 0..COUNT {
        let name = format!("x{at:02}");
        let block = [common::OK, b"\x40\x03", name.as_bytes(), b"\x01v"].concat();
        peer.send(1, 5, id, &block)?;
        peer.answer(id, b"ok")?;
        id += 2;
    }
    for index in 0..COUNT {
        let expected = format!("x{:02}:v", COUNT - 1 - index);
        row(&mut peer, id, index, expected.as_bytes())?;
        id += 2;
    }
    row(&mut peer, id, COUNT, b"")
}

#[test]
fn faults() -> io::Result<()> {
    let address = common::serve::<8>();
    for bad in [
        &[128][..],
        &[190],
        &[130, 32],
        &[63, 226, 31],
        &[0, 129, 255, 0],
        &[1, 129, 255],
    ] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(1, 5, 1, bad)?;
        end(&mut peer, 0, 9)?;
    }
    let mut peer = http2::Peer::dial(address)?;
    let fields = b"\x40\x01x\x81\x1f\x7e\x01b";
    peer.send(1, 5, 1, &[LINES, fields].concat())?;
    peer.answer(1, &[TEXT, b"x:a\nx:b\n"].concat())?;
    row(&mut peer, 3, 0, b"x:b")?;
    row(&mut peer, 5, 1, b"x:a")?;
    peer.send(1, 5, 7, b"\x40\x01A\x01b\x40\x01y\x01z")?;
    assert_eq!(peer.take(3, 0, 7)?, [0, 0, 0, 1]);
    row(&mut peer, 9, 0, b"y:z")?;
    row(&mut peer, 11, 1, b"A:b")?;
    peer.send(1, 5, 13, &[&[32, 63, 225, 31], common::OK].concat())?;
    peer.answer(13, b"ok")?;
    row(&mut peer, 15, 0, b"")
}

#[test]
fn edge() -> io::Result<()> {
    let address = common::serve::<4>();
    for count in [0, 2] {
        let mut peer = http2::Peer::dial(address)?;
        peer.send(1, 5, 1, b"\x3f\x0b\x82\x87\x84\x41\x01a")?;
        assert_eq!(peer.take(1, 5, 1)?[0], 0x8d);
        if count == 0 {
            row(&mut peer, 3, 0, b"")?;
            continue;
        }
        peer.send(1, 5, 3, b"\x40\x01x\x09123456789")?;
        assert_eq!(peer.take(3, 0, 3)?, [0, 0, 0, 1]);
        row(&mut peer, 5, 0, b"x:123456789")?;
        peer.send(1, 5, 7, b"\x40\x01x\x0a1234567890")?;
        assert_eq!(peer.take(3, 0, 7)?, [0, 0, 0, 1]);
        row(&mut peer, 9, 0, b"")?;
    }
    Ok(())
}

fn told(first: u8, path: &str) -> Vec<u8> {
    use sark::pack::Huffman;
    let (coded, bits) = Huffman::code::<128>(path.as_bytes()).expect("short");
    let size = bits.div_ceil(8);
    let mut row = [&[first, 128 | size as u8], &coded[..size]].concat();
    row[size + 1] |= 0xff >> ((bits + 7) % 8 + 1);
    row
}

const POST: &[u8] = b"\x83\x86\x01\x01h";

#[test]
fn paths() -> io::Result<()> {
    let address = common::serve::<8>();
    for path in [
        "/a.B/C",
        "/a.B/D",
        "/a.B/C?q",
        "/a.B/C?*",
        "/benchmark.BenchmarkService/GetSum",
        "/benchmark.BenchmarkService/GetSum?*",
        "/benchmark.BenchmarkService/GetSun",
    ] {
        let (name, query) = path.split_once('?').unwrap_or((path, ""));
        let text = format!("POST\n{name}\n{query}\nh\nhost:h\n");
        for first in [4, 68] {
            let mut peer = http2::Peer::dial(address)?;
            let mut field = told(first, path);
            peer.send(1, 5, 1, &[POST, &field, b"\x0f\x17\x01h"].concat())?;
            peer.answer(1, text.as_bytes())?;
            *field.last_mut().expect("last byte") ^= 1;
            peer.send(1, 5, 3, &[POST, &field].concat())?;
            end(&mut peer, 1, 9)?;
        }
    }
    Ok(())
}

#[test]
fn twice() -> io::Result<()> {
    let address = common::serve::<4>();
    for first in [4, 68] {
        let good = told(first, "/a.B/C?a=1");
        let mut bad = good.clone();
        *bad.last_mut().expect("last byte") ^= 1;
        for (one, two) in [(&good, &good), (&bad, &good), (&good, &bad)] {
            let mut peer = http2::Peer::dial(address)?;
            peer.send(1, 5, 1, &[POST, one, two].concat())?;
            if one == two {
                assert_eq!(peer.take(3, 0, 1)?, [0, 0, 0, 1]);
            } else {
                end(&mut peer, 0, 9)?;
            }
        }
    }
    Ok(())
}
