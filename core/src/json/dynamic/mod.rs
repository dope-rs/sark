use o3::{
    alloc::{self, Global},
    buffer::write::Sink as _,
};

use crate::json::{self, Plain, Text, input::Input as _, writing::Write as _};

mod scan;

const DEPTH: usize = 32;

#[derive(Debug)]
pub enum Error {
    Invalid,
    Depth,
    Limit,
    Allocation(alloc::Error),
    Internal,
}

impl From<json::Error> for Error {
    fn from(error: json::Error) -> Self {
        match error {
            json::Error::Depth => Self::Depth,
            json::Error::Allocation(cause) => Self::Allocation(cause),
            _ => Self::Invalid,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Span {
    start: u32,
    end: u32,
    escaped: bool,
}

#[derive(Clone, Copy, Debug)]
enum Value {
    Array { start: u32, mid: u32, end: u32 },
    Object { start: u32, end: u32 },
    String(Span),
    Integer(i64),
    Real(f64),
    True,
    False,
    Null,
}

#[derive(Debug)]
pub struct Document {
    nodes: Vec<Value>,
    index: [Vec<u32>; DEPTH],
    text: Vec<u8>,
}

impl Document {
    pub fn reorder(input: &[u8], k: u32) -> Result<Vec<u8>, Error> {
        u32::try_from(input.len()).map_err(|_error| Error::Limit)?;
        let tape = Self {
            nodes: Global
                .try_vec((input.len() + DEPTH).div_ceil(2))
                .map_err(Error::Allocation)?,
            index: Default::default(),
            text: Global.try_vec(input.len()).map_err(Error::Allocation)?,
        };
        let mut parser = scan::Scan {
            input,
            at: 0,
            tape,
            keys: Vec::new(),
            k,
        };
        parser.value(0)?;
        input.finish(&mut parser.at)?;
        let mut out = Global.try_vec(input.len()).map_err(Error::Allocation)?;
        parser.tape.write(0, &parser.tape.index, &mut out)?;
        Ok(out)
    }
}

impl Span {
    fn bytes(self, text: &[u8]) -> Result<&[u8], Error> {
        text.get(self.start as usize..self.end as usize)
            .ok_or(Error::Internal)
    }

    fn quote(self, text: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
        let value = self.bytes(text)?;
        if self.escaped {
            out.put_str(&Text::admitted(value))
        } else {
            out.put_plain(&Plain::admitted(value))
        }
        .map_err(Error::Allocation)
    }
}

impl Document {
    fn write(&self, at: usize, levels: &[Vec<u32>], out: &mut Vec<u8>) -> Result<(), Error> {
        match *self.nodes.get(at).ok_or(Error::Internal)? {
            Value::Array { start, mid, end } => {
                let (index, lower) = levels.split_first().ok_or(Error::Internal)?;
                let items = index
                    .get(start as usize..end as usize)
                    .ok_or(Error::Internal)?;
                let (left, right) = items
                    .split_at_checked(mid as usize)
                    .ok_or(Error::Internal)?;
                out.write_slice(b"[").map_err(Error::Allocation)?;
                for (i, &child) in left.iter().rev().chain(right.iter().rev()).enumerate() {
                    if i != 0 {
                        out.write_slice(b",").map_err(Error::Allocation)?;
                    }
                    self.write(child as usize, lower, out)?;
                }
                out.write_slice(b"]")
            }
            Value::Object { start, end } => {
                let (index, lower) = levels.split_first().ok_or(Error::Internal)?;
                let items = index
                    .get(start as usize..end as usize)
                    .ok_or(Error::Internal)?;
                out.write_slice(b"{").map_err(Error::Allocation)?;
                for (i, &key) in items.iter().enumerate() {
                    if i != 0 {
                        out.write_slice(b",").map_err(Error::Allocation)?;
                    }
                    let Some(Value::String(name)) = self.nodes.get(key as usize) else {
                        return Err(Error::Internal);
                    };
                    name.quote(&self.text, out)?;
                    out.write_slice(b":").map_err(Error::Allocation)?;
                    self.write(key as usize + 1, lower, out)?;
                }
                out.write_slice(b"}")
            }
            Value::String(s) => return s.quote(&self.text, out),
            Value::Integer(v) => out.put_i64(v),
            Value::Real(v) => out.put_f64(v),
            Value::True => out.write_slice(b"true"),
            Value::False => out.write_slice(b"false"),
            Value::Null => out.write_slice(b"null"),
        }
        .map_err(Error::Allocation)
    }
}
