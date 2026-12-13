use std::{cell::Cell, iter, slice};

use sark_core::json::writing::{TryEncode, TrySize};

#[derive(Clone, Copy)]
#[sark_core::json(try_encode)]
pub struct Row<'__w> {
    pub name: &'__w [u8],
}

impl<'a> From<&'a str> for Row<'a> {
    fn from(name: &'a str) -> Self {
        Self { name: name.into() }
    }
}

#[sark_core::json(encode)]
pub struct Document<r#__W>
where
    for<'a> &'a r#__W: IntoIterator,
    for<'a> <&'a r#__W as IntoIterator>::Item: TryEncode + TrySize,
{
    #[field(seq, nested)]
    pub rows: r#__W,
}

#[sark_core::json(try_encode)]
pub struct Containers<'a> {
    #[field(seq, nested)]
    pub array: [Row<'a>; 1],
    #[field(seq, nested)]
    pub vector: Vec<Row<'a>>,
    #[field(seq, nested)]
    pub borrowed: &'a Vec<Row<'a>>,
}

#[sark_core::json(try_encode)]
pub struct Slice<'a, T: self::TryEncode + self::TrySize> {
    #[field(seq, nested)]
    pub rows: &'a [T],
}

#[sark_core::json(try_encode)]
pub struct Borrowed<'a> {
    #[field(seq, nested)]
    pub rows: &'a Rows<'a>,
}

pub struct Rows<'a> {
    next: Cell<&'a [Row<'a>]>,
    second: &'a [Row<'a>],
}

impl<'a> Rows<'a> {
    pub fn new(first: &'a [Row<'a>], second: &'a [Row<'a>]) -> Self {
        Self {
            next: Cell::new(first),
            second,
        }
    }
}

impl<'a> iter::IntoIterator for &'a Rows<'_> {
    type Item = Row<'a>;
    type IntoIter = iter::Copied<slice::Iter<'a, Row<'a>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.next.replace(self.second).iter().copied()
    }
}
