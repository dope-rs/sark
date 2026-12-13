use std::{cell::Cell, iter};

use o3::buffer::write::Sink;
use sark_core::json::writing::{Size, TryEncode};

pub const SPELLING: [&str; 32] = [
    "\\u0000", "\\u0001", "\\u0002", "\\u0003", "\\u0004", "\\u0005", "\\u0006", "\\u0007", "\\b",
    "\\t", "\\n", "\\u000b", "\\f", "\\r", "\\u000e", "\\u000f", "\\u0010", "\\u0011", "\\u0012",
    "\\u0013", "\\u0014", "\\u0015", "\\u0016", "\\u0017", "\\u0018", "\\u0019", "\\u001a",
    "\\u001b", "\\u001c", "\\u001d", "\\u001e", "\\u001f",
];

#[sark_core::json(encode)]
pub struct Widths {
    pub head: u64,
    pub maybe: Option<u64>,
    pub tail: u64,
}

impl Widths {
    pub fn cases() -> impl Iterator<Item = u64> {
        decades().chain([u64::MAX])
    }
}

fn decades() -> impl Iterator<Item = u64> {
    iter::successors(Some(1u64), |n| n.checked_mul(10)).flat_map(|n| [n - 1, n, n + 1])
}

#[sark_core::json(encode)]
pub struct Signed {
    pub head: i64,
    pub maybe: Option<i64>,
    pub tail: i64,
}

impl Signed {
    pub fn cases() -> impl Iterator<Item = i64> {
        decades()
            .map_while(|n| i64::try_from(n).ok())
            .chain([i64::MAX])
    }
}

pub struct Quoted {
    pub plain: String,
    pub wire: Vec<u8>,
}

impl Quoted {
    pub fn new(value: char, offset: usize) -> Self {
        let (head, tail) = "aaaaaaaaaaaaaaaaaaaaaaa".split_at(offset);
        let mut bytes = [0; 4];
        let scalar: &str = value.encode_utf8(&mut bytes);
        let escape = match value {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\0'..='\u{1f}' => SPELLING[value as usize],
            _ => scalar,
        };
        Self {
            plain: [head, scalar, tail].concat(),
            wire: ["\"", head, escape, tail, "\""].concat().into_bytes(),
        }
    }
}

pub struct Value<'a> {
    pub len: usize,
    pub sizes: &'a Cell<usize>,
    pub drops: &'a Cell<usize>,
}

impl Size for Value<'_> {
    fn json_size(&self) -> usize {
        self.sizes.set(self.sizes.get() + 1);
        self.len
    }
}

impl TryEncode for Value<'_> {
    fn try_write<W: Sink>(&self, out: &mut W) -> Result<(), W::Error> {
        out.write_slice(if self.len == 0 { b"" } else { b"true" })
    }
}

impl Drop for Value<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[sark_core::json(try_encode)]
pub struct Document<'a> {
    #[field(nested)]
    pub value: Value<'a>,
}
