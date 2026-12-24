use crate::json::{
    self,
    doc::{row, tape, view},
};
use o3::data::bytes::write;
use std::ops;

type Piece<'a> = ([u8; 1], write::Block<'a, 32>);

/// a document for who writes it
pub(super) struct Print<'a>(pub(super) view::View<'a>);

impl<'a> Print<'a> {
    /// what four pieces may touch, however short they are
    pub(super) const SLACK: usize = 4 * size_of::<([u8; 1], [u8; 32])>();

    pub(super) fn run(&self, count: usize, out: &mut json::Writer<'_>) {
        let Some(out) = out.plain() else {
            return;
        };
        if count == 1 {
            self.long([], self.0.rows[0], out);
        } else if self.0.lists.is_empty() {
            self.write(&self.0.rows[1..count], out);
        } else {
            let mut order = Vec::with_capacity(count + tape::SPARE);
            self.place(1..count, 0, &mut order);
            self.write(&order, out);
        }
    }

    /// the list or the object with this bracket
    #[cold]
    pub(super) fn part(&self, open: usize, out: &mut json::Writer<'_>) {
        if let Some(out) = out.plain() {
            let mut rows = Vec::new();
            self.0.order(open, &mut rows);
            self.write(&rows, out);
        }
    }

    fn place(&self, span: ops::Range<usize>, mut at: usize, to: &mut Vec<row::Row>) -> usize {
        let mut from = span.start;
        while let Some(list) = self.0.lists.get(at)
            && (list.open as usize) < span.end
        {
            take(self.0.rows, from, list.open as usize, to);
            at += 1;
            for item in &self.0.rows[list.first as usize..][..list.count as usize] {
                let (row, start) = (item.from(), to.len());
                let end = row + item.len();
                let content = self.0.rows[row];
                let inner = self.0.lists.get(content.from());
                if content.len() == 0 && inner.is_some_and(|list| (list.open as usize) < end) {
                    at = at.max(self.place(row..end, content.from(), to));
                } else {
                    take(self.0.rows, row, end, to);
                }
                to[start] = to[start].signed(item.sign());
            }
            from = list.close as usize;
        }
        take(self.0.rows, from, span.end, to);
        at
    }

    fn write(&self, rows: &[row::Row], out: &mut json::Writer<'_>) {
        let (fours, rest) = rows.as_chunks::<4>();
        for four in fours {
            if let Some(a) = self.piece(four[0])
                && let Some(b) = self.piece(four[1])
                && let Some(c) = self.piece(four[2])
                && let Some(d) = self.piece(four[3])
            {
                out.run([a, b, c, d]);
            } else {
                self.each(four, out);
            }
        }
        self.each(rest, out);
    }

    fn each(&self, rows: &[row::Row], out: &mut json::Writer<'_>) {
        for row in rows {
            if let Some(piece) = self.piece(*row) {
                out.run(piece);
            } else {
                self.long([row.sign()], *row, out);
            }
        }
    }

    #[inline(always)]
    fn piece(&self, row: row::Row) -> Option<Piece<'a>> {
        use o3::proof::range::Fitted;
        let len = Fitted::try_from(row.len()).ok()?;
        let text = self.0.text.as_bytes();
        let block = text.get(row.from()..row.from() + 32)?.first_chunk()?;
        (!row.is_coded()).then_some(([row.sign()], write::Block(block, len)))
    }

    fn long<const N: usize>(&self, sign: [u8; N], row: row::Row, out: &mut json::Writer<'_>) {
        let (from, end) = (row.from(), row.from() + row.len());
        if row.is_coded() {
            use o3::data::bytes::json::Quote;
            out.run((sign, Quote(&self.0.text[from + 1..end - 1])));
        } else if let Some(text) = self.0.text.as_bytes().get(from..end) {
            out.run((sign, text));
        } else {
            out.run(sign);
        }
    }
}

#[inline(always)]
fn take(rows: &[row::Row], mut from: usize, end: usize, to: &mut Vec<row::Row>) {
    let count = to.len() + end - from;
    loop {
        to.extend_from_slice(&rows[from..][..tape::SPARE]);
        from += tape::SPARE;
        if from >= end {
            break;
        }
    }
    to.truncate(count);
}
