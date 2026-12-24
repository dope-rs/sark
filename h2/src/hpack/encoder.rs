use o3::data::bytes::write;
use sark::{pack::rows, reply};
use std::{cell, ptr};

/// the size of the peer's table, as long as it asks for no other
const TABLE: u16 = rows::Entry::TABLE as u16;
/// a line `date` in that table: 32, its name and its value
const DATE: u16 = 32 + 4 + 29;

/// how the peer's table is used
#[derive(Clone, Copy)]
enum Mode {
    Table,
    /// it is too small for us: the next block empties it
    Clear,
    Off,
    /// it is large again: the next block empties it and says so
    Reset,
}

/// a head of 200 and the front of its body, where the lines stand in the table
type Front = [u8; 32];

/// the lines of a kind of answer that stand in the table, and how many came after them
#[derive(Clone, Copy)]
struct Block {
    kind: &'static reply::Kind,
    fronts: &'static [Front; 2],
    after: u8,
}

impl Block {
    fn new(kind: &'static reply::Kind, after: u8) -> Option<Self> {
        let fronts = FRONTS.get(usize::from(kind.lines))?;
        Some(Self {
            kind,
            fronts: &fronts[usize::from(after != 0)],
            after,
        })
    }
}

/// a kind has fewer lines than this
const LINES: usize = 4;

/// by the number of lines, whether one row came after them, and whether the body is the end
static FRONTS: [[[Front; 2]; 2]; LINES] = {
    let mut fronts = [[[[0; 32]; 2]; 2]; LINES];
    let mut at = 0;
    while at < 4 * LINES {
        let [after, last] = [at / 2 % 2, at % 2];
        fronts[at / 4][after][last] = front(at / 4, after as u8, last != 0);
        at += 1;
    }
    fronts
};

const fn front(lines: usize, after: u8, is_last: bool) -> Front {
    let mut front = [0; 32];
    let (head, rest) = front.split_at_mut(crate::Frame::HEAD);
    head.copy_from_slice(&crate::Frame::lines(0, 2 + lines, false));
    let (block, rest) = rest.split_at_mut(2 + lines);
    block[0] = 0x88;
    let mut line = 0;
    while line <= lines {
        block[1 + line] = 0xbe + after + (lines - line) as u8;
        line += 1;
    }
    rest.split_at_mut(crate::Frame::HEAD)
        .0
        .copy_from_slice(&crate::Frame::data(0, 0, is_last));
    front
}

/// the line behind a body that stands in the table, and what came after it
#[derive(Clone, Copy)]
struct Tail {
    line: &'static reply::Line,
    after: u8,
    bytes: u16,
}

/// what the answer that is being written adds to the table, if it goes out
#[derive(Clone, Copy, Default)]
struct Next {
    block: Option<&'static reply::Kind>,
    line: Option<&'static reply::Line>,
    /// the size of the table was told in front
    told: bool,
}

/// writes the heads of answers, and knows what of them the peer's table holds
pub(crate) struct Encoder {
    mode: Mode,
    second: u64,
    block: Option<Block>,
    tail: Option<Tail>,
    next: cell::Cell<Option<Next>>,
}

impl Default for Encoder {
    fn default() -> Self {
        Self {
            mode: Mode::Table,
            second: 0,
            block: None,
            tail: None,
            next: cell::Cell::new(None),
        }
    }
}

impl Tail {
    fn behind(self, kind: &reply::Kind) -> Option<Self> {
        let after = self.after + kind.lines + 1;
        let bytes = self.bytes + kind.weight + DATE;
        (after < 64 && bytes + self.line.weight <= TABLE).then_some(Self {
            after,
            bytes,
            ..self
        })
    }
}

impl Encoder {
    /// the peer named a size for its table, `low` the smallest on the way and `end` the last
    pub(crate) fn limit(&mut self, low: u32, end: u32) {
        if low < TABLE.into() {
            self.mode = match (self.mode, end < TABLE.into()) {
                (_, false) => Mode::Reset,
                (Mode::Off, true) => Mode::Off,
                _ => Mode::Clear,
            };
            self.forget();
        } else if matches!(self.mode, Mode::Clear | Mode::Off) && end >= TABLE.into() {
            self.mode = Mode::Reset;
        }
    }

    /// a line `date` is right for one second
    pub(crate) fn at(&mut self, second: u64) {
        if self.second != second {
            self.second = second;
            self.block = None;
        }
    }

    fn forget(&mut self) {
        self.block = None;
        self.tail = None;
    }

    /// what a block says of the table in front of its lines, if that has another size now
    pub(crate) fn update(&self) -> Option<&'static write::Fixed<16>> {
        const CLEAR: &write::Fixed<16> = &write::Fixed::new(b"\x20");
        const RESET: &write::Fixed<16> = &write::Fixed::new(b"\x20\x3f\xe1\x1f");
        let next = self.next.get().unwrap_or_default();
        let text = match self.mode {
            Mode::Clear if !next.told => CLEAR,
            Mode::Reset if !next.told => RESET,
            _ => return None,
        };
        self.next.set(Some(Next { told: true, ..next }));
        Some(text)
    }

    /// the front of the everyday answer, if all of its lines stand in the table
    #[inline(always)]
    pub(crate) fn usual(
        &self,
        kind: &'static reply::Kind,
        is_last: bool,
    ) -> Option<write::Block<'static, 32>> {
        use o3::proof::range::Degree;
        let block = self.block?;
        if !ptr::eq(block.kind, kind) {
            return None;
        }
        let size = 2 * crate::Frame::HEAD + 2 + usize::from(kind.lines);
        let front = &block.fronts[usize::from(is_last)];
        Some(write::Block(front, Degree::<31>::mask(size).fit()))
    }

    /// the row of this line behind the body of an everyday answer
    pub(crate) fn ends(&self, line: &'static reply::Line) -> Option<u8> {
        let tail = self.tail.filter(|tail| ptr::eq(tail.line, line))?;
        Some(0x80 | (62 + tail.after))
    }

    /// the rows of the lines of this kind, or a note that they are written out now
    pub(crate) fn knows(&self, kind: &'static reply::Kind) -> Option<&'static [u8]> {
        let is_known = |block: &Block| kind.lines == 0 || ptr::eq(block.kind, kind);
        let block = self.block.filter(is_known);
        let next = Next {
            block: Some(kind),
            ..Next::default()
        };
        self.next.set(block.is_none().then_some(next));
        let Block { fronts, .. } = Block::new(kind, block?.after)?;
        fronts[1].get(crate::Frame::HEAD + 1..crate::Frame::HEAD + 2 + usize::from(kind.lines))
    }

    /// the row of this line behind a body, or a note that it is written out now
    pub(crate) fn finds(&self, line: &'static reply::Line) -> Option<u8> {
        let next = self.next.get().unwrap_or_default();
        let tail = self.tail.filter(|tail| ptr::eq(tail.line, line));
        let tail = match next.block {
            Some(kind) => tail.and_then(|tail| tail.behind(kind)),
            None => tail,
        };
        if tail.is_none() {
            self.next.set(Some(Next {
                line: Some(line),
                ..next
            }));
        }
        tail.map(|tail| 62 + tail.after)
    }

    /// the line behind this body is written out and stands in no table
    pub(crate) fn skip(&self) {
        if let Some(next) = self.next.get() {
            self.next.set(Some(Next { line: None, ..next }));
        }
    }

    /// the answer goes nowhere
    pub(crate) fn lost(&mut self) {
        self.next = cell::Cell::new(None);
    }

    /// the answer goes out, and its head before any other
    #[inline(always)]
    pub(crate) fn sent(&mut self) {
        if let Some(next) = self.next.get_mut().take() {
            self.turn(next);
        }
    }

    #[inline(never)]
    fn turn(&mut self, next: Next) {
        if next.told {
            self.mode = match self.mode {
                Mode::Clear => Mode::Off,
                Mode::Reset => Mode::Table,
                mode => mode,
            };
        }
        if !matches!(self.mode, Mode::Table) {
            return self.forget();
        }
        if let Some(kind) = next.block {
            self.tail = self.tail.and_then(|tail| tail.behind(kind));
            self.block = Block::new(kind, 0);
        }
        if let Some(line) = next.line {
            self.tail = Some(Tail {
                line,
                after: 0,
                bytes: 0,
            });
            let block = self.block.filter(|block| block.after == 0);
            self.block = block.and_then(|block| Block::new(block.kind, 1));
        }
    }
}
