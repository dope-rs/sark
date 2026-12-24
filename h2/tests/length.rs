//! what a head says of the length behind it, RFC 9110 8.6

pub mod common;

use dope_test::http2;
use std::io;

type Line = (Vec<u8>, Vec<u8>);
/// the lines of a head, whether the stream ends with it, and the body behind it
type Said = (Vec<Line>, bool, Vec<u8>);

fn ask(
    (peer, table): (&mut http2::Peer, &mut common::table::Table),
    id: u32,
    (method, path): (&[u8], &str),
) -> io::Result<Said> {
    let start = [method, b"\x86\x01\x01a\x04", &[path.len() as u8]].concat();
    peer.send(1, 5, id, &[&start, path.as_bytes()].concat())?;
    let head = common::table::Table::frame(peer)?;
    assert_eq!((head.kind, head.id), (1, id), "{path}: {head:?}");
    let (mut lines, mut is_last) = (table.read(&head.body), head.bits & 1 != 0);
    // two answers may be a second apart
    for (_, value) in lines.iter_mut().filter(|line| line.0 == b"date") {
        value.clear();
    }
    let (is_bare, mut body) = (is_last, Vec::new());
    while !is_last {
        let frame = common::table::Table::frame(peer)?;
        is_last = frame.bits & 1 != 0;
        match frame.kind {
            0 => body.extend(frame.body),
            1 => drop(table.read(&frame.body)),
            _ => panic!("{path}: {frame:?}"),
        }
    }
    Ok((lines, is_bare, body))
}

fn told(lines: &[Line]) -> Vec<&[u8]> {
    let lines = lines.iter().filter(|line| line.0 == b"content-length");
    lines.map(|line| &line.1[..]).collect()
}

/// each length whose body is known is said once, and `HEAD` says the same as `GET`; twice, for the first builds a table
#[test]
fn known() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let wide = 0x4000_0000u32.to_be_bytes();
    peer.send(4, 0, 0, &[&[0, 4], &wide[..]].concat())?;
    peer.take(4, 1, 0)?;
    peer.send(8, 0, 0, &wide)?;
    let mut table = common::table::Table::default();
    let sizes = [
        0, 1, 9, 10, 11, 90, 91, 99, 100, 101, 909, 910, 999, 1000, 4096, 4097, 9090, 9091, 9999,
        10_000, 16_383, 16_384, 16_385, 90_909, 90_910, 99_999, 100_000, 999_999, 1_000_000,
    ];
    let mut asks = ["/ok", "/text", "/spill", "/big", "/none"]
        .map(String::from)
        .to_vec();
    for size in sizes {
        asks.push(format!("/fill?{size}"));
        asks.push(format!("/list?{}", size / 11));
        asks.push(format!("/doze?{size}"));
        asks.push(format!("/file?{size}"));
    }
    let mut ids = (1..).step_by(2);
    for path in &asks {
        for _ in 0..2 {
            let both = (&mut peer, &mut table);
            let (lines, _, body) = ask(both, ids.next().expect("a stream"), (b"\x82", path))?;
            let size = body.len().to_string();
            assert_eq!(told(&lines), [size.as_bytes()], "{path}: {lines:?}");
            if path.starts_with("/doze") {
                continue;
            }
            let id = ids.next().expect("a stream");
            let said = ask((&mut peer, &mut table), id, (b"\x02\x04HEAD", path))?;
            assert_eq!(said, (lines, true, Vec::new()), "{path}");
        }
    }
    Ok(())
}

/// nothing is said where nobody knows it yet, where the end says more than the head, and of an answer without a body
#[test]
fn silent() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>())?;
    let mut table = common::table::Table::default();
    let paths = [
        "/done",
        "/tail?5000",
        "/term?3",
        "/flow",
        "/bare?204",
        "/bare?304",
    ];
    for (id, path) in (1..).step_by(2).zip(paths.into_iter().chain(paths)) {
        let (lines, ..) = ask((&mut peer, &mut table), id, (b"\x82", path))?;
        assert_eq!(told(&lines), [b""; 0], "{path}: {lines:?}");
    }
    Ok(())
}
