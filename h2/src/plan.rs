use o3::data::bytes::write;
use sark::{
    pack::{self, hpack},
    reply,
};
use std::num;

/// how an answer is written in HTTP/2
pub(crate) struct Plan<'a> {
    pub encoder: &'a crate::Encoder,
    pub date: &'a sark::Date,
    pub stream: num::NonZeroU32,
    /// so much of its body one frame may bring
    pub most: usize,
    /// its head has gone out before
    pub is_open: bool,
}

const HEAD: usize = crate::Frame::HEAD;
/// `content-length` in the fixed table, in front of a value that goes into no other
const NAME: [u8; 2] = [15, 13];

/// the places of the statuses in the fixed table
static PLACES: pack::Places = pack::Places::new(&hpack::ROWS);

/// a line `content-length`
#[inline(always)]
fn length(size: reply::Size) -> Option<impl write::Phrase> {
    Some((NAME, pack::Length::new(size)?.text()))
}

/// what was guessed of a size becomes what it is, by the end of its figures; where that is now
#[inline(always)]
fn settle(sheet: &mut reply::Sheet<'_>, lead: reply::Lead, (end, size): (usize, usize)) -> usize {
    match pack::Length::new(lead.size) {
        Some(length) => length.settle(sheet, end, size),
        None => end,
    }
}

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::Two;
    const EXACT: bool = true;
    const LONG: usize = HEAD + crate::Settings::INITIAL.frame as usize;

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        let kind = lead.media.kind(reply::Wire::Two, lead.coding);
        let known = self.encoder.knows(kind);
        let index = PLACES.find(lead.status).map(|at| [0x81 + at]);
        let digits = index.is_none().then(|| (b"\x08\x03", lead.status.digits()));
        let fresh = known.is_none().then(|| {
            (
                kind.text.prefix(kind.size),
                (b"\x61\x1d", self.date.as_bytes()),
            )
        });
        (
            ([0; HEAD], self.encoder.update()),
            ((index, digits), ((known, fresh), length(lead.size))),
        )
    }

    #[inline(always)]
    fn usual<'s>(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
        [few, ..]: &'s mut [reply::Few; 3],
    ) -> Option<(
        impl write::Phrase + use<'a, 's>,
        impl write::Phrase + use<'a, 's>,
    )> {
        use o3::data::bytes::write::Phrase as _;
        let kind = lead.media.kind(Self::WIRE, lead.coding);
        let rows = self.encoder.usual(kind)?;
        let (mut block, mut length) = (rows.size(), None);
        if !matches!(lead.size, reply::Size::None) {
            let (word, count) = pack::Length::word(lead.size)?;
            block += NAME.len() + count;
            length = Some((NAME, few.lay((word, count))));
        }
        let (id, size) = (self.stream.get(), lead.size.guess() as usize);
        let head = crate::Frame::lines(id, block, false);
        let data = crate::Frame::data(id, size, line.is_none());
        let end = match line {
            Some(line) => {
                let index = [self.encoder.ends(line)?];
                Some((crate::Frame::lines(id, 1, true), index))
            }
            None => None,
        };
        Some(((head, (rows, (length, data))), end))
    }

    /// a body whose size nobody could tell has one now
    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        if matches!(lead.size, reply::Size::Known(_)) {
            return at;
        }
        let (size, had) = (sheet.size() - at, at - HEAD);
        let end = settle(sheet, lead, (had, size));
        let text = sheet.text();
        if end != had {
            text[2] = (end - HEAD) as u8;
        }
        if let Some(long) = text.get_mut(end..).and_then(<[u8]>::first_chunk_mut) {
            *long = ((size as u32) << 8).to_be_bytes();
        }
        end + HEAD
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place, _: u64) -> impl write::Phrase + use<'a> {
        (place == reply::Place::Near).then_some([0; HEAD])
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        let id = self.stream.get();
        let front = settle(sheet, lead, (seal.front, seal.size));
        let mut at = seal.at + front - seal.front;
        if seal.place == reply::Place::Near {
            let data = crate::Frame::data(id, seal.size, seal.is_last);
            at -= HEAD;
            sheet.text()[at..at + HEAD].copy_from_slice(&data);
        }
        let is_over = seal.place == reply::Place::None && seal.is_last;
        let head = crate::Frame::lines(id, at - HEAD, is_over);
        sheet.text()[..HEAD].copy_from_slice(&head);
    }

    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        let start = sheet.size();
        sheet.run(([0; HEAD], self.encoder.update()));
        let mut line = None;
        trailers.write(&mut reply::Lines::new(reply::Wire::Two, sheet).aside(&mut line));
        if let Some(line) = line {
            match self.encoder.finds(line) {
                Some(index) => sheet.run([0x80 | index]),
                None => sheet.run(&line.keep),
            }
        }
        let block = sheet.size() - start - HEAD;
        let head = crate::Frame::lines(self.stream.get(), block, true);
        sheet.text()[start..start + HEAD].copy_from_slice(&head);
    }

    fn after(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        self.encoder.skip();
        trailers.write(&mut reply::Lines::new(reply::Wire::Two, sheet));
    }

    #[inline(always)]
    fn most(&self) -> Option<usize> {
        Some(self.most)
    }

    #[inline(always)]
    fn is_open(&self) -> bool {
        self.is_open
    }
}
