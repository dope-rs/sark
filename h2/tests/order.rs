pub mod common;

use dope_test::http2;
use std::{collections, io, io::Write as _};

type Line = (Vec<u8>, Vec<u8>);

/// the table of a peer (RFC 7541): it reads each block in the order of the wire
struct Table {
    rows: collections::VecDeque<Line>,
    size: usize,
    limit: usize,
    /// so large a table was asked for
    most: usize,
}

fn number(block: &mut &[u8], bits: u32) -> usize {
    let mask = (1 << bits) - 1;
    let (first, mut rest) = block.split_first().expect("a number");
    let mut n = usize::from(*first) & mask;
    if n == mask {
        let mut shift = 0;
        while let Some((byte, tail)) = rest.split_first() {
            rest = tail;
            n += usize::from(byte & 127) << shift;
            shift += 7;
            if *byte < 128 {
                break;
            }
        }
    }
    *block = rest;
    n
}

fn text(block: &mut &[u8]) -> Vec<u8> {
    assert!(block[0] < 128, "plain letters");
    let size = number(block, 7);
    let (text, rest) = block.split_at(size);
    *block = rest;
    text.to_vec()
}

impl Table {
    fn trim(&mut self) {
        while self.size > self.limit {
            let (name, value) = self.rows.pop_back().expect("a row");
            self.size -= 32 + name.len() + value.len();
        }
    }

    fn row(&self, index: usize) -> Line {
        use sark::pack::hpack::ROWS;
        match ROWS.get(index - 1) {
            Some((name, value)) => (name.to_vec(), value.to_vec()),
            None => self.rows[index - 62].clone(),
        }
    }

    fn read(&mut self, mut block: &[u8]) -> Vec<Line> {
        while let [32..64, ..] = block {
            self.limit = number(&mut block, 5);
            self.trim();
        }
        assert!(self.limit <= self.most, "{} of {}", self.limit, self.most);
        let mut lines = Vec::new();
        while let [first, ..] = *block {
            if first >= 128 {
                lines.push(self.row(number(&mut block, 7)));
                continue;
            }
            let is_new = first >= 64;
            let index = number(&mut block, if is_new { 6 } else { 4 });
            let name = match index {
                0 => text(&mut block),
                index => self.row(index).0,
            };
            let value = text(&mut block);
            if is_new {
                self.size += 32 + name.len() + value.len();
                self.rows.push_front((name.clone(), value.clone()));
                self.trim();
            }
            lines.push((name, value));
        }
        lines
    }
}

/// one more frame, a head with all its pieces: nothing may stand between them
fn frame(peer: &mut http2::Peer) -> io::Result<http2::Frame> {
    let mut frame = peer.read()?;
    while frame.kind == 1 && frame.bits & 4 == 0 {
        let more = peer.read()?;
        assert_eq!((more.kind, more.id), (9, frame.id));
        frame.body.extend(more.body);
        frame.bits |= more.bits;
    }
    Ok(frame)
}

/// whatever the table of a peer holds and however long a head has to wait, it says what it should
#[test]
fn order() -> io::Result<()> {
    use dope_test::Dice;
    const PATHS: [&str; 5] = ["/ok", "/done", "/text", "/spill", "/big"];
    let address = common::serve::<8>(20);
    let mut dice = Dice(0x7541);
    use std::collections::BTreeMap;
    let mut first = BTreeMap::new();
    for _ in 0..20 {
        let mut peer = http2::Peer::dial(address)?;
        let mut table = Table {
            rows: collections::VecDeque::new(),
            size: 0,
            limit: 4096,
            most: 4096,
        };
        let mut named = collections::VecDeque::from([4096]);
        peer.send(4, 0, 0, &[0, 4, 0, 16, 0, 0])?;
        peer.send(8, 0, 0, &0x4000_0000u32.to_be_bytes())?;
        let mut id = 1;
        for _ in 0..12 {
            let mut bytes = Vec::new();
            let mut asks = BTreeMap::new();
            for _ in 0..=dice.roll(9) {
                if dice.roll(6) == 0 {
                    let most = dice.pick(&[0u32, 40, 100, 4095, 4096, 8192]);
                    let row = [&[0, 1], &most.to_be_bytes()[..]].concat();
                    bytes.extend(http2::Peer::frame(4, 0, 0, &row));
                    named.push_back(most as usize);
                }
                let path = dice.pick(&PATHS);
                bytes.extend(http2::Peer::head(id, 2, path, b"", true));
                asks.insert(id, path);
                id += 2;
            }
            peer.0.write_all(&bytes)?;
            while !asks.is_empty() {
                let http2::Frame {
                    kind,
                    bits,
                    id,
                    body,
                } = frame(&mut peer)?;
                match kind {
                    0 => {}
                    1 => {
                        let path = asks[&id];
                        let mut lines = table.read(&body);
                        for (name, value) in &mut lines {
                            if name == b"date" {
                                assert!(value.len() == 29 && value.ends_with(b" GMT"));
                                value.clear();
                            }
                        }
                        let is_end = lines[0].0 != b":status";
                        let known = first.entry((path, is_end)).or_insert_with(|| lines.clone());
                        assert_eq!(*known, lines, "{path}");
                    }
                    4 => table.most = named.pop_front().expect("a word of ours"),
                    kind => panic!("a frame of the kind {kind}"),
                }
                if kind < 2 && bits & 1 != 0 {
                    asks.remove(&id);
                }
            }
        }
    }
    let done = [(b"x-done".to_vec(), b"yes".to_vec())];
    assert_eq!(first[&("/done", true)], done);
    assert_eq!(first[&("/ok", false)].len(), 3);
    assert_eq!(first[&("/spill", false)].len(), 1504);
    Ok(())
}

/// a head that has begun goes to its end before the windows of those who wait for one
#[test]
fn pieces() -> io::Result<()> {
    let mut peer = http2::Peer::dial(common::serve::<4>(100))?;
    for id in (1..130).step_by(2) {
        use crate::common::ECHO;
        peer.send(1, 4, id, ECHO)?;
        for _ in 0..2 {
            peer.send(0, 0, id, &[1; 16384])?;
        }
        if id < 127 {
            peer.take(8, 0, id)?;
        }
    }
    peer.ping()?;
    let mut bytes = http2::Peer::frame(0, 1, 1, b"");
    let last = 141;
    for id in (131..=last).step_by(2) {
        bytes.extend(http2::Peer::head(id, 2, "/spill", b"", true));
    }
    peer.0.write_all(&bytes)?;
    let mut left = 2;
    while left != 0 {
        let frame = frame(&mut peer)?;
        let is_open = (frame.kind, frame.id) == (8, 127);
        let is_last = (frame.kind, frame.bits, frame.id) == (0, 1, last);
        left -= u8::from(is_open || is_last);
    }
    Ok(())
}
