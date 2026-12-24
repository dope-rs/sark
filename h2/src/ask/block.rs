use dope::queue;
use o3::data::bytes::write;
use sark::reply;
use std::num;

const HEAD: usize = crate::Frame::HEAD;
/// the longest head with its frame: an empty page has room for it, in the clear and in one record of TLS
const MOST: usize = 16 << 10;

/// the head of one request in its frame, row by row
pub struct Block<'a> {
    sheet: reply::Sheet<'a>,
    stream: num::NonZeroU32,
}

impl<'a> Block<'a> {
    pub(super) fn new(
        space: queue::Space<'a>,
        stream: num::NonZeroU32,
        update: Option<&'static write::Fixed<16>>,
    ) -> Self {
        let mut sheet = reply::Sheet::from(space);
        sheet.run(([0; HEAD], update));
        Self { sheet, stream }
    }

    /// whom it asks, and for what; no table may keep a path, for it may name somebody
    pub fn front(&mut self, verb: sark::Verb, base: &crate::Base, path: &[u8]) {
        use crate::ask::base::text;
        const METHOD: u8 = 2;
        const PATH: u8 = 0x10 | 4;
        match verb {
            sark::Verb::Get => self.sheet.run([0x80 | METHOD]),
            sark::Verb::Post => self.sheet.run([0x80 | (METHOD + 1)]),
            _ => {
                self.sheet.run([METHOD]);
                text(&mut self.sheet, [verb.as_str().as_bytes(), b""]);
            }
        }
        self.sheet.run((base.front.as_slice(), [PATH]));
        text(&mut self.sheet, [base.path.as_bytes(), path]);
    }

    /// its lines, each in the code of a block
    pub fn lines(&mut self, lines: impl write::Phrase) {
        self.sheet.run(lines);
    }

    /// `is_last`: it has no body; a head that does not fit goes nowhere
    pub fn end(mut self, is_last: bool) -> Result<(), queue::Full> {
        let size = self.sheet.size();
        if size > MOST {
            return Err(queue::Full);
        }
        let head = crate::Frame::lines(self.stream.get(), size - HEAD, is_last);
        self.sheet.text()[..HEAD].copy_from_slice(&head);
        match self.sheet.finish() {
            None => Ok(()),
            Some(_) => Err(queue::Full),
        }
    }
}
