use std::str;

use crate::json::{
    dynamic::{DEPTH, Document, Error, Span, Value},
    input::{Input as _, Taken},
    source::string::{Checked, String},
};
use o3::alloc::Global;

pub(super) struct Scan<'a> {
    pub(super) input: &'a [u8],
    pub(super) at: usize,
    pub(super) k: u32,
    pub(super) tape: Document,
    pub(super) keys: Vec<Span>,
}

impl Scan<'_> {
    pub(super) fn value(&mut self, depth: usize) -> Result<(), Error> {
        let input = self.input;
        input.ws(&mut self.at);
        let value = match input.get(self.at).ok_or(Error::Invalid)? {
            b'{' => return self.group::<true>(depth),
            b'[' => return self.group::<false>(depth),
            b'"' => Value::String(self.string()?),
            b't' | b'f' => {
                if input.parse_bool(&mut self.at)? {
                    Value::True
                } else {
                    Value::False
                }
            }
            b'n' if matches!(input.take_null(&mut self.at), Taken::Yes) => Value::Null,
            b'0'..=b'9' | b'-' => number(input, &mut self.at)?,
            _ => return Err(Error::Invalid),
        };
        self.tape.nodes.push(value);
        Ok(())
    }

    fn group<const OBJECT: bool>(&mut self, depth: usize) -> Result<(), Error> {
        if depth == DEPTH {
            return Err(Error::Depth);
        }
        let input = self.input;
        let close = if OBJECT { b'}' } else { b']' };
        let pos = self.tape.nodes.len();
        let start = self.tape.index.get(depth).ok_or(Error::Depth)?.len() as u32;
        let mark = self.keys.len();
        self.tape.nodes.push(Value::Null);
        self.at += 1;
        input.ws(&mut self.at);
        if input.get(self.at) != Some(&close) {
            loop {
                let id = self.tape.nodes.len() as u32;
                if OBJECT {
                    let name = self.string()?;
                    Global
                        .try_reserve(&mut self.keys, 1)
                        .map_err(Error::Allocation)?;
                    self.keys.push(name);
                    self.tape.nodes.push(Value::String(name));
                    input.ws(&mut self.at);
                    input.expect_byte(&mut self.at, b':')?;
                }
                self.value(depth + 1)?;
                let ids = self.tape.index.get_mut(depth).ok_or(Error::Depth)?;
                Global.try_reserve(ids, 1).map_err(Error::Allocation)?;
                ids.push(id);
                input.ws(&mut self.at);
                match input.get(self.at) {
                    Some(b',') => {
                        self.at += 1;
                        if OBJECT {
                            input.ws(&mut self.at);
                        }
                    }
                    Some(&byte) if byte == close => break,
                    _ => return Err(Error::Invalid),
                }
            }
        }
        self.at += 1;
        let end = self.tape.index.get(depth).ok_or(Error::Depth)?.len() as u32;
        let n = end - start;
        let node = if OBJECT {
            if n > 1 {
                let keys = self.keys.get_mut(mark..).ok_or(Error::Invalid)?;
                let bytes = &self.tape.text;
                keys.sort_unstable_by_key(|name| bytes.get(name.start as usize..name.end as usize));
                for pair in keys.windows(2) {
                    if let [a, b] = pair
                        && a.bytes(&self.tape.text)? == b.bytes(&self.tape.text)?
                    {
                        return Err(Error::Invalid);
                    }
                }
            }
            self.keys.truncate(mark);
            Value::Object { start, end }
        } else {
            let mid = if n < 2 { 0 } else { self.k % n };
            Value::Array { start, mid, end }
        };
        *self.tape.nodes.get_mut(pos).ok_or(Error::Invalid)? = node;
        Ok(())
    }

    fn string(&mut self) -> Result<Span, Error> {
        let input = self.input;
        input.expect_byte(&mut self.at, b'"')?;
        let out = &mut self.tape.text;
        let start = out.len() as u32;
        let mut escaped = false;
        let mut string = String::<Checked>::new();
        let mut tail = input.get(self.at..).ok_or(Error::Invalid)?;
        loop {
            let (run, rest) = string.split(tail);
            let Some((&byte, next)) = rest.split_first() else {
                return Err(Error::Invalid);
            };
            out.extend_from_slice(run);
            let Some(decoded) = string.step(byte)? else {
                self.at = input.len() - next.len();
                return Ok(Span {
                    start,
                    end: out.len() as u32,
                    escaped,
                });
            };
            let bytes = decoded.as_slice();
            escaped |= matches!(bytes, [0..=31 | b'"' | b'\\']);
            out.extend_from_slice(bytes);
            tail = next;
        }
    }
}

fn digits(input: &[u8], at: &mut usize, mut v: u64) -> u64 {
    while let Some(&b @ b'0'..=b'9') = input.get(*at) {
        v = v.wrapping_mul(10).wrapping_add(u64::from(b - b'0'));
        *at += 1;
    }
    v
}

fn number(input: &[u8], at: &mut usize) -> Result<Value, Error> {
    const SAFE: u64 = (1 << 53) - 1;
    const POWERS: [f64; 23] = [
        1., 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
        1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
    ];
    let start = *at;
    let neg = input.get(start) == Some(&b'-');
    *at += usize::from(neg);
    let first = *at;
    let mut v = match input.get(first) {
        Some(b'0') => {
            *at += 1;
            0
        }
        Some(b'1'..=b'9') => digits(input, at, 0),
        _ => return Err(Error::Invalid),
    };
    let mut places = 0;
    if input.get(*at) == Some(&b'.') {
        *at += 1;
        let point = *at;
        v = digits(input, at, v);
        places = *at - point;
        if places == 0 {
            return Err(Error::Invalid);
        }
    }
    if matches!(input.get(*at), Some(b'e' | b'E')) {
        *at += 1;
        if matches!(input.get(*at), Some(b'+' | b'-')) {
            *at += 1;
        }
        let exp = *at;
        digits(input, at, 0);
        if exp == *at {
            return Err(Error::Invalid);
        }
    } else if places == 0 {
        if *at - first > 16 || v > SAFE {
            return Err(Error::Invalid);
        }
        return Ok(Value::Integer(if neg { -(v as i64) } else { v as i64 }));
    } else if *at - first <= 20
        && v <= SAFE
        && let Some(&scale) = POWERS.get(places)
    {
        let value = v as f64 / scale;
        return Ok(Value::Real(if neg { -value } else { value }));
    }
    let bytes = input.get(start..*at).ok_or(Error::Invalid)?;
    let text = str::from_utf8(bytes).map_err(|_error| Error::Invalid)?;
    let value = text.parse::<f64>().map_err(|_error| Error::Invalid)?;
    if !value.is_finite() {
        return Err(Error::Invalid);
    }
    Ok(Value::Real(value))
}
