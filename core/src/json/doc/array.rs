use crate::json::doc::row;

/// a list of numbers, texts or anything in a document, turned round where it stands
pub struct Array<'a> {
    rows: &'a mut [row::Row],
    first: usize,
    is_turned: bool,
}

impl<'a> Array<'a> {
    #[inline]
    pub(super) const fn new(rows: &'a mut [row::Row]) -> Self {
        Self {
            rows,
            first: 0,
            is_turned: false,
        }
    }

    #[inline]
    pub fn reverse(&mut self) {
        self.turn(self.len().saturating_sub(1));
        self.is_turned = !self.is_turned;
    }

    #[inline]
    pub fn rotate_right(&mut self, count: usize) {
        let len = self.len();
        if len != 0 {
            self.turn(len - count % len);
        }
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
    }
}
