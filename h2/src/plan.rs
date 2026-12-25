use crate::hpack;
use o3::data::bytes::write;
use sark::{head, pack, reply};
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
/// the places of four names in the fixed table
const LENGTH: u8 = 28;
const DATE: u8 = 33;
const TAG: u8 = 34;
const CHANGED: u8 = 44;

/// a part of a file may be asked for
static UNIT: reply::Line = reply::Line::new(head::Name::new("accept-ranges"), "bytes");

/// the places of the statuses in the fixed table
static PLACES: pack::Places = {
    use sark::pack::hpack::ROWS;
    pack::Places::new(&ROWS)
};

/// a constant line in the way that it goes
#[inline(always)]
fn say(sheet: &mut reply::Sheet<'_>, way: hpack::Way, line: &'static reply::Line) {
    match way {
        hpack::Way::Row(row) => sheet.run([row]),
        hpack::Way::Keep => sheet.run(&line.keep),
        hpack::Way::Plain => sheet.run(line.on(reply::Wire::Two)),
    }
}

/// a line `content-length`
#[inline(always)]
fn told(way: hpack::Way, length: pack::Length) -> impl write::Phrase {
    (way.front(LENGTH), (!way.is_row()).then(|| length.text()))
}

/// a length goes in another form than was laid for it, and all behind it moves; where it ends now
#[cold]
#[inline(never)]
fn shift(
    sheet: &mut reply::Sheet<'_>,
    (laid, places): (hpack::Way, reply::Places),
    way: hpack::Way,
    (end, size): (usize, usize),
) -> usize {
    use o3::data::bytes::write::Phrase as _;
    use std::mem::take;
    let (had, was) = (told(laid, pack::Length::Guess(places)).size(), sheet.size());
    let line = told(way, pack::Length::Known(size as u64));
    *sheet = take(sheet).put((end - had, end), line);
    end + sheet.size() - was
}

impl Plan<'_> {
    /// the lines of a head by their rows, if each has one: those that most often have none are asked first
    #[inline(always)]
    fn rows(&self, lead: reply::Lead) -> Option<[hpack::Rows; 2]> {
        let held = &self.encoder.far.held;
        held.date.get().row()?;
        let mut back = hpack::Rows::NONE;
        let mark = match lead.mark {
            Some(mark) => Some((held.tag(mark.tag).ok()?, held.time(mark.changed).ok()?)),
            None => None,
        };
        match (lead.size, self.encoder.last.get()) {
            (reply::Size::Known(size), _) => back = back.and(held.size(size).ok()?),
            (reply::Size::Later(_), hpack::Way::Row(row)) => back = back.and(row),
            (reply::Size::Later(_), _) => return None,
            (reply::Size::Open | reply::Size::None, _) => {}
        }
        if let Some((tag, time)) = mark {
            back = back.and(tag).and(time).and(held.line(&UNIT)?);
        }
        let status = 0x81 + PLACES.find(lead.status)?;
        Some([held.usual(status, lead.two())?, back])
    }

    /// what was laid for a length that only its body tells becomes what it is, up to `end`; where that is now
    #[inline(always)]
    fn settle(
        &self,
        sheet: &mut reply::Sheet<'_>,
        lead: reply::Lead,
        (end, size): (usize, usize),
    ) -> usize {
        let Some(length @ pack::Length::Guess(places)) = pack::Length::new(lead.size) else {
            return end;
        };
        let laid = self.encoder.last.get();
        let way = self.encoder.length(size as u64);
        self.encoder.last.set(way);
        match (laid, way) {
            (hpack::Way::Row(_), hpack::Way::Row(row)) => {
                sheet.text()[end - 1] = row;
                end
            }
            (hpack::Way::Keep, hpack::Way::Keep) | (hpack::Way::Plain, hpack::Way::Plain) => {
                length.settle(sheet, end, size)
            }
            _ => shift(sheet, (laid, places), way, (end, size)),
        }
    }
}

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::Two;
    const EXACT: bool = true;
    const LINES: bool = true;
    const LONG: usize = HEAD + crate::Settings::INITIAL.frame as usize;

    /// each asks the table in the order of the block, for one that enters moves all before it
    fn lines(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead) {
        let encoder = self.encoder;
        encoder.open();
        if let Some([front, back]) = self.rows(lead) {
            sheet.run(([0; HEAD], (front.block(), back.block())));
            return;
        }
        sheet.run(([0; HEAD], encoder.update()));
        match PLACES.find(lead.status) {
            Some(at) => sheet.run([0x81 + at]),
            None => sheet.run((b"\x08\x03", lead.status.digits())),
        }
        for line in lead.two().iter().flatten() {
            say(sheet, encoder.line(line), line);
        }
        match encoder.date() {
            hpack::Way::Row(row) => sheet.run([row]),
            way => {
                sheet.run((way.front(DATE), ([29], self.date.as_bytes())));
                if let Some(line) = encoder.alt {
                    say(sheet, encoder.line(line), line);
                }
            }
        }
        match pack::Length::new(lead.size) {
            Some(length @ pack::Length::Known(size)) => {
                sheet.run(told(encoder.length(size), length));
            }
            Some(length) => sheet.run(told(encoder.last.get(), length)),
            None => {}
        }
        if let Some(mark) = lead.mark {
            match encoder.tag(mark.tag) {
                hpack::Way::Row(row) => sheet.run([row]),
                way => sheet.run((way.front(TAG), ([18], mark.tag.spell()))),
            }
            match encoder.changed(mark.changed) {
                hpack::Way::Row(row) => sheet.run([row]),
                way => {
                    let date = sark::Date::new(mark.changed);
                    sheet.run((way.front(CHANGED), ([29], *date.as_bytes())));
                }
            }
            say(sheet, encoder.line(&UNIT), &UNIT);
        }
    }

    /// nothing is said before a line behind the body, as nowhere on HTTP/2; the table hears of a length last
    #[inline(always)]
    fn usual<'s>(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
        [rows, figures, _]: &'s mut [reply::Few; 3],
    ) -> Option<(
        impl write::Phrase + use<'a, 's>,
        impl write::Phrase + use<'a, 's>,
    )> {
        self.encoder.open();
        let held = &self.encoder.far.held;
        let mut head = held.usual(0x88, lead.two())?;
        let mut text = ([0; 8], 0);
        if line.is_none() {
            let row = match lead.size {
                reply::Size::Known(size) => held.size(size).map(hpack::Way::Row),
                _ => Ok(self.encoder.last.get()),
            };
            let way = match row {
                Ok(way) if way.is_row() => way,
                way => {
                    // before the table hears of it: a longer one is said by `front`
                    let (word, count) = pack::Length::word::<99_999>(lead.size)?;
                    let way = way.unwrap_or_else(|place| self.encoder.tell(place));
                    text = match way.front(LENGTH).1 {
                        Some([name]) => {
                            let word = u64::from_le_bytes(word) << 8 | u64::from(name);
                            (word.to_le_bytes(), 1 + count)
                        }
                        None => (word, count),
                    };
                    way
                }
            };
            head = head.and(way.front(LENGTH).0[0]);
        }
        let (id, size) = (self.stream.get(), lead.size.guess() as usize);
        let (word, count) = head.text();
        let head = crate::Frame::lines(id, count + text.1, false);
        let data = crate::Frame::data(id, size, line.is_none());
        let end = match line {
            Some(line) => {
                let row = [self.encoder.ends(line)?];
                Some((crate::Frame::lines(id, 1, true), row))
            }
            None => None,
        };
        let block = (rows.lay((word, count)), figures.lay(text));
        Some(((head, (block, data)), end))
    }

    /// a body whose size nobody could tell has one now
    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        if matches!(lead.size, reply::Size::Known(_)) {
            return at;
        }
        let (size, had) = (sheet.size() - at, at - HEAD);
        let end = self.settle(sheet, lead, (had, size));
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
        let front = self.settle(sheet, lead, (seal.front, seal.size));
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
        if self.is_open {
            self.encoder.open();
        }
        let start = sheet.size();
        sheet.run(([0; HEAD], self.encoder.update()));
        let mut line = None;
        trailers.write(&mut reply::Lines::new(reply::Wire::Two, sheet).aside(&mut line));
        if let Some(line) = line {
            say(sheet, self.encoder.tail(line), line);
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
