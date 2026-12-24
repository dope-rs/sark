use crate::json::{self, doc};
use std::cell;

/// a list in a [`Document`](json::Document) whose items change their places or go
///
/// ```
/// use sark::json;
///
/// let mut page: json::Document = json::Reader::parse(br#"{"items":[1,2,3,4,5]}"#)?;
/// if let Some(mut items) = page.array("/items") {
///     items.reverse();
///     items.rotate_left(1);
///     items.swap(0, 3)?;
///     items.truncate(4);
/// }
/// assert_eq!(json::Writer::text(&page)?, r#"{"items":[1,3,2,4]}"#);
/// # Ok::<(), sark::Error>(())
/// ```
pub struct Array<'a> {
    rows: &'a mut [doc::row::Row],
    size: &'a cell::Cell<usize>,
    first: usize,
    is_turned: bool,
}

impl<'a> Array<'a> {
    #[inline]
    pub(super) const fn new(rows: &'a mut [doc::row::Row], size: &'a cell::Cell<usize>) -> Self {
        Self {
            rows,
            size,
            first: 0,
            is_turned: false,
        }
    }

    #[inline]
    pub fn reverse(&mut self) {
        self.turn(self.len().saturating_sub(1));
        self.is_turned = !self.is_turned;
    }

    /// the first `count` items go to the end; more than there are go round again
    pub fn rotate_left(&mut self, count: usize) {
        let len = self.len();
        if len != 0 {
            self.turn(count % len);
        }
    }

    /// the last `count` items come to the front; more than there are go round again
    #[inline]
    pub fn rotate_right(&mut self, count: usize) {
        let len = self.len();
        if len != 0 {
            self.turn(len - count % len);
        }
    }

    /// two items change their places; an error says which of them is not there
    pub fn swap(&mut self, a: usize, b: usize) -> Result<(), json::Misfit> {
        let (last, len) = (a.max(b), self.len());
        if last >= len {
            use crate::json::doc::misfit::Why;
            return Err((&*format!("/{last}"), Why::Behind(len)).into());
        }
        self.settle();
        self.rows.swap(a, b);
        for at in [a, b] {
            let sign = if at == 0 { b'[' } else { b',' };
            self.rows[at] = self.rows[at].signed(sign);
        }
        Ok(())
    }

    /// as `Vec::truncate`: only the first `len` items stay, and a list that is no longer stays whole
    pub fn truncate(&mut self, len: usize) {
        use std::mem::take;
        if len >= self.len() {
            return;
        }
        self.settle();
        self.size.set(0);
        let (kept, gone) = take(&mut self.rows).split_at_mut(len);
        for row in gone {
            *row = doc::row::Row::VOID.signed(row.sign());
        }
        self.rows = kept;
    }

    /// by as many items as there are at the most
    #[inline]
    const fn turn(&mut self, count: usize) {
        let len = self.len();
        let first = if self.is_turned {
            self.first + len - count
        } else {
            self.first + count
        };
        self.first = if first < len { first } else { first - len };
    }

    /// moves the items to where they were turned
    #[inline]
    fn settle(&mut self) {
        let (first, len) = (self.first, self.len());
        if len < 2 || first == 0 && !self.is_turned {
            return;
        }
        let old = if self.is_turned {
            let (head, tail) = self.rows.split_at_mut(first + 1);
            head.reverse();
            tail.reverse();
            first
        } else {
            self.rows.rotate_left(first);
            len - first
        };
        self.rows[old] = self.rows[old].signed(b',');
        self.rows[0] = self.rows[0].signed(b'[');
        (self.first, self.is_turned) = (0, false);
    }

    pub const fn len(&self) -> usize {
        self.rows.len()
    }

    pub const fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

impl Drop for Array<'_> {
    #[inline]
    fn drop(&mut self) {
        self.settle();
    }
}
