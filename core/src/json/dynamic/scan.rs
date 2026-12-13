use std::str;

use o3::alloc::Global;

use crate::json::{
    dynamic::{DEPTH, Error, Kind, Node, SAFE},
    input::{Input as _, is_delimiter},
    source::{
        atom::{Atom, NumberState, ValueKind},
        outputs::Decoder,
    },
};

pub(super) struct Scan<'a> {
    input: &'a [u8],
    index: usize,
    pub(super) nodes: Vec<Node>,
    pub(super) children: Vec<u32>,
    pub(super) text: Vec<u8>,
}

pub(super) fn parse(input: &[u8]) -> Result<Scan<'_>, Error> {
    let mut scan = Scan {
        input,
        index: 0,
        nodes: Vec::new(),
        children: Vec::new(),
        text: Vec::new(),
    };
    scan.value(1)?;
    input.finish(&mut scan.index)?;
    Ok(scan)
}

impl Scan<'_> {
    fn value(&mut self, depth: u8) -> Result<u32, Error> {
        let input = self.input;
        input.ws(&mut self.index);
        let Some(&byte) = input.get(self.index) else {
            return Err(Error::Invalid);
        };
        match byte {
            b'{' => self.group::<true>(depth),
            b'[' => self.group::<false>(depth),
            b'"' => self.text(),
            _ => self.atom(byte),
        }
    }

    fn group<const OBJECT: bool>(&mut self, depth: u8) -> Result<u32, Error> {
        if depth > DEPTH {
            return Err(Error::Depth);
        }
        self.index += 1;
        let (kind, close, width) = if OBJECT {
            (Kind::Object, b'}', 2)
        } else {
            (Kind::Array, b']', 1)
        };
        let slot = self.push(kind, 0, 0)?;
        let mut items = Vec::new();
        let input = self.input;
        input.ws(&mut self.index);
        if input.get(self.index).copied() == Some(close) {
            self.index += 1;
        } else {
            loop {
                if OBJECT {
                    let key = self.text()?;
                    input.ws(&mut self.index);
                    input.expect_byte(&mut self.index, b':')?;
                    let value = self.value(depth + 1)?;
                    Global
                        .try_reserve(&mut items, width)
                        .map_err(Error::Allocation)?;
                    items.extend_from_slice(&[key, value]);
                } else {
                    let value = self.value(depth + 1)?;
                    Global
                        .try_reserve(&mut items, 1)
                        .map_err(Error::Allocation)?;
                    items.push(value);
                }
                input.ws(&mut self.index);
                match input.get(self.index).copied() {
                    Some(b',') => {
                        self.index += 1;
                        if OBJECT {
                            input.ws(&mut self.index);
                        }
                    }
                    Some(byte) if byte == close => {
                        self.index += 1;
                        break;
                    }
                    _ => return Err(Error::Invalid),
                }
            }
        }
        let count = items.len() / width;
        if OBJECT && count > 1 {
            self.keys(&items)?;
        }
        let node = self.nodes.get_mut(slot as usize).ok_or(Error::Invalid)?;
        node.first = u32::try_from(self.children.len()).map_err(|_error| Error::Limit)?;
        node.len = u32::try_from(count).map_err(|_error| Error::Limit)?;
        if self.children.is_empty() {
            self.children = items;
        } else {
            Global
                .try_reserve(&mut self.children, items.len())
                .map_err(Error::Allocation)?;
            self.children.extend_from_slice(&items);
        }
        Ok(slot)
    }

    fn text(&mut self) -> Result<u32, Error> {
        let input = self.input;
        let span = input.string_span(&mut self.index)?;
        let start = self.text.len();
        Global
            .try_reserve(&mut self.text, span.decoded_len)
            .map_err(Error::Allocation)?;
        if span.escaped {
            self.text.extend(Decoder::new(span.content));
        } else {
            self.text.extend_from_slice(span.content.bytes());
        }
        let first = u32::try_from(start).map_err(|_error| Error::Limit)?;
        let len = u32::try_from(span.decoded_len).map_err(|_error| Error::Limit)?;
        self.push(Kind::Text, first, len)
    }

    fn atom(&mut self, first: u8) -> Result<u32, Error> {
        let start = self.index;
        let mut atom = Atom::new(first, true)?;
        let mut next = start + 1;
        while let Some(&byte) = self.input.get(next) {
            if is_delimiter(byte) {
                break;
            }
            atom = atom.step(byte)?;
            next += 1;
        }
        self.index = next;
        if let Atom::Number {
            state: NumberState::Fraction | NumberState::ExponentDigits,
            ..
        } = atom
        {
            return self.fraction(start, next);
        }
        match atom.finish::<()>()? {
            ValueKind::True => self.push(Kind::True, 0, 0),
            ValueKind::False => self.push(Kind::False, 0, 0),
            ValueKind::Null => self.push(Kind::Null, 0, 0),
            ValueKind::Unsigned(amount) if amount <= SAFE => self.integer(amount as i64),
            ValueKind::Negative(amount) if amount <= SAFE => self.integer(-(amount as i64)),
            _ => Err(Error::Invalid),
        }
    }

    fn integer(&mut self, signed: i64) -> Result<u32, Error> {
        let bits = signed as u64;
        self.push(Kind::Int, bits as u32, (bits >> 32) as u32)
    }

    fn fraction(&mut self, start: usize, end: usize) -> Result<u32, Error> {
        let bytes = self.input.get(start..end).ok_or(Error::Invalid)?;
        let text = str::from_utf8(bytes).map_err(|_error| Error::Invalid)?;
        let value = text.parse::<f64>().map_err(|_error| Error::Invalid)?;
        if !value.is_finite() {
            return Err(Error::Invalid);
        }
        let bits = value.to_bits();
        self.push(Kind::Float, bits as u32, (bits >> 32) as u32)
    }

    fn keys(&self, pairs: &[u32]) -> Result<(), Error> {
        let mut keys = Global
            .try_vec::<&[u8]>(pairs.len() / 2)
            .map_err(Error::Allocation)?;
        let text = self.text.as_slice();
        for &at in pairs.iter().step_by(2) {
            let node = self.nodes.get(at as usize).ok_or(Error::Invalid)?;
            let begin = node.first as usize;
            let end = begin.checked_add(node.len as usize).ok_or(Error::Limit)?;
            let Some(key) = text.get(begin..end) else {
                return Err(Error::Invalid);
            };
            keys.push(key);
        }
        keys.sort_unstable();
        for pair in keys.windows(2) {
            if matches!(pair, [left, right] if left == right) {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }

    fn push(&mut self, kind: Kind, first: u32, len: u32) -> Result<u32, Error> {
        let at = u32::try_from(self.nodes.len()).map_err(|_error| Error::Limit)?;
        Global
            .try_reserve(&mut self.nodes, 1)
            .map_err(Error::Allocation)?;
        self.nodes.push(Node { kind, first, len });
        Ok(at)
    }
}
