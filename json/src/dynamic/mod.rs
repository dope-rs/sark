use std::convert::Infallible;

use o3::alloc;

use crate::Text;

mod scan;

const DEPTH: u8 = 32;
const SAFE: u64 = (1 << 53) - 1;

#[derive(Debug)]
pub enum Error<E = Infallible> {
    Invalid,
    Depth,
    Limit,
    Allocation(alloc::Error),
    Write(E),
}

impl From<crate::Error> for Error {
    fn from(error: crate::Error) -> Self {
        match error {
            crate::Error::Depth => Self::Depth,
            _ => Self::Invalid,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Object,
    Array,
    Int,
    Float,
    Text,
    True,
    False,
    Null,
}

#[derive(Clone, Copy, Debug)]
struct Node {
    kind: Kind,
    first: u32,
    len: u32,
}

#[derive(Debug)]
pub struct Document {
    nodes: Vec<Node>,
    children: Vec<u32>,
    text: Text<Vec<u8>>,
}

impl Document {
    pub fn parse(input: &[u8]) -> Result<Self, Error> {
        let scan = scan::parse(input)?;
        Ok(Self {
            nodes: scan.nodes,
            children: scan.children,
            text: Text::admitted(scan.text),
        })
    }

    pub fn reorder(&mut self, k: u32) -> Result<(), Error> {
        let shift = k as usize;
        for node in &self.nodes {
            if node.kind != Kind::Array || node.len < 2 {
                continue;
            }
            let start = node.first as usize;
            let end = start.checked_add(node.len as usize).ok_or(Error::Limit)?;
            let Some(items) = self.children.get_mut(start..end) else {
                return Err(Error::Invalid);
            };
            let (head, tail) = items.split_at_mut(shift % items.len());
            head.reverse();
            tail.reverse();
        }
        Ok(())
    }

    pub fn try_write<W: crate::writing::Write>(&self, out: &mut W) -> Result<(), Error<W::Error>> {
        self.write(0, out)
    }

    fn write<W: crate::writing::Write>(&self, at: u32, out: &mut W) -> Result<(), Error<W::Error>> {
        let node = *self.nodes.get(at as usize).ok_or(Error::Invalid)?;
        match node.kind {
            Kind::Object => self.pairs(&node, out),
            Kind::Array => self.items(&node, out),
            Kind::Text => self.quoted(&node, out),
            Kind::Int => {
                let bits = (u64::from(node.len) << 32) | u64::from(node.first);
                out.put_i64(bits as i64).map_err(Error::Write)
            }
            Kind::Float => {
                let bits = (u64::from(node.len) << 32) | u64::from(node.first);
                out.put_f64(f64::from_bits(bits)).map_err(Error::Write)
            }
            Kind::True => out.write_slice(b"true").map_err(Error::Write),
            Kind::False => out.write_slice(b"false").map_err(Error::Write),
            Kind::Null => out.write_slice(b"null").map_err(Error::Write),
        }
    }

    fn pairs<W: crate::writing::Write>(
        &self,
        node: &Node,
        out: &mut W,
    ) -> Result<(), Error<W::Error>> {
        let start = node.first as usize;
        let len = (node.len as usize).checked_mul(2).ok_or(Error::Limit)?;
        let end = start.checked_add(len).ok_or(Error::Limit)?;
        let Some(items) = self.children.get(start..end) else {
            return Err(Error::Invalid);
        };
        out.write_slice(b"{").map_err(Error::Write)?;
        for (index, [key, value]) in items.as_chunks::<2>().0.iter().enumerate() {
            if index != 0 {
                out.write_slice(b",").map_err(Error::Write)?;
            }
            self.write(*key, out)?;
            out.write_slice(b":").map_err(Error::Write)?;
            self.write(*value, out)?;
        }
        out.write_slice(b"}").map_err(Error::Write)
    }

    fn items<W: crate::writing::Write>(
        &self,
        node: &Node,
        out: &mut W,
    ) -> Result<(), Error<W::Error>> {
        let start = node.first as usize;
        let end = start.checked_add(node.len as usize).ok_or(Error::Limit)?;
        let Some(values) = self.children.get(start..end) else {
            return Err(Error::Invalid);
        };
        out.write_slice(b"[").map_err(Error::Write)?;
        for (index, at) in values.iter().enumerate() {
            if index != 0 {
                out.write_slice(b",").map_err(Error::Write)?;
            }
            self.write(*at, out)?;
        }
        out.write_slice(b"]").map_err(Error::Write)
    }

    fn quoted<W: crate::writing::Write>(
        &self,
        node: &Node,
        out: &mut W,
    ) -> Result<(), Error<W::Error>> {
        let start = node.first as usize;
        let end = start.checked_add(node.len as usize).ok_or(Error::Limit)?;
        let Some(value) = self.text.as_slice().get(start..end) else {
            return Err(Error::Invalid);
        };
        out.put_str(&Text::admitted(value)).map_err(Error::Write)
    }
}
