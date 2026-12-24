use dope_test::http2;
use std::{collections, io};

pub type Line = (Vec<u8>, Vec<u8>);

/// the table of a peer (RFC 7541): it reads each block in the order of the wire
pub struct Table {
    rows: collections::VecDeque<Line>,
    size: usize,
    limit: usize,
    /// so large a table was asked for
    pub most: usize,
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

impl Default for Table {
    fn default() -> Self {
        Self {
            rows: collections::VecDeque::new(),
            size: 0,
            limit: 4096,
            most: 4096,
        }
    }
}

impl Table {
    pub fn count(&self) -> usize {
        self.rows.len()
    }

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

    pub fn read(&mut self, mut block: &[u8]) -> Vec<Line> {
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

    /// one more frame, a head with all its pieces: nothing may stand between them
    pub fn frame(peer: &mut http2::Peer) -> io::Result<http2::Frame> {
        let mut frame = peer.read()?;
        while frame.kind == 1 && frame.bits & 4 == 0 {
            let more = peer.read()?;
            assert_eq!((more.kind, more.id), (9, frame.id));
            frame.body.extend(more.body);
            frame.bits |= more.bits;
        }
        Ok(frame)
    }
}
