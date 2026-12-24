use o3::data::bytes::write;
use sark::{
    head,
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

/// the places of the statuses in the fixed table
static PLACES: pack::Places = pack::Places::new(&hpack::ROWS);

/// a line `content-length`
fn length(size: u64) -> impl write::Phrase {
    use o3::proof::decimal::Printer;
    let size = Printer::new(size);
    ([15, 13, size.width().get() as u8], size)
}

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::Two;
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
        let size = match lead.size {
            reply::Size::Known(size) => Some(length(size)),
            reply::Size::Later | reply::Size::Open | reply::Size::None => None,
        };
        (
            ([0; HEAD], self.encoder.update()),
            ((index, digits), ((known, fresh), size)),
        )
    }

    #[inline(always)]
    fn usual(
        &self,
        (media, coding): (&'static reply::Media, Option<head::Coding>),
        line: Option<&'static reply::Line>,
    ) -> Option<(impl write::Phrase + use<'a>, impl write::Phrase + use<'a>)> {
        let kind = media.kind(Self::WIRE, coding);
        let front = self.encoder.usual(kind, line.is_none())?;
        let end = match line {
            Some(line) => {
                let index = [self.encoder.ends(line)?];
                Some((crate::Frame::lines(self.stream.get(), 1, true), index))
            }
            None => None,
        };
        Some((front, end))
    }

    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, at: usize) -> usize {
        let text = sheet.text();
        let size = ((text.len() - at) as u32) << 8;
        let id = self.stream.get().to_be_bytes();
        let Some(front) = text.get_mut(..at) else {
            return at;
        };
        if let Some([_, _, _, _, _, first @ .., _, _, _]) = front.first_chunk_mut::<12>() {
            *first = id;
        }
        if let Some([long @ .., _, a, b, c, d]) = front.last_chunk_mut::<HEAD>() {
            [*a, *b, *c, *d] = id;
            *long = size.to_be_bytes();
        }
        at
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place) -> impl write::Phrase + use<'a> {
        (place == reply::Place::Near).then_some([0; HEAD])
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        let id = self.stream.get();
        let mut at = seal.at;
        if seal.place == reply::Place::Near {
            let data = crate::Frame::data(id, seal.size, seal.is_last);
            at -= HEAD;
            sheet.text()[at..at + HEAD].copy_from_slice(&data);
        } else if lead.size == reply::Size::Later {
            sheet.run(length(seal.size as u64));
            at = sheet.size();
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
