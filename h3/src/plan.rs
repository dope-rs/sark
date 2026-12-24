use dope_manifold::io;
use dope_quic::codec;
use o3::data::bytes::write::{self, Phrase as _};
use sark::{
    pack::{self, qpack},
    reply,
};

const DATA: u8 = 0;
const HEADERS: u8 = 1;
/// the two zeros in front of a section, a 200, and the name of a date
const OK: &write::Fixed<16> = &write::Fixed::new(b"\0\0\xd9\x56\x1d");
const DATE: &[u8; 2] = b"\x56\x1d";
/// the name of `content-length`
const SIZE: u8 = 0x54;

/// the places of the statuses in the fixed table
static PLACES: pack::Places = pack::Places::new(&qpack::ROWS);

/// how an answer is spelled in HTTP/3
pub(crate) struct Plan<'a> {
    date: &'a sark::Date,
    /// its head has gone out before
    pub(crate) is_open: bool,
}

impl<'a> Plan<'a> {
    pub(crate) fn pen(
        offer: reply::Offer,
        ink: &'a mut reply::Ink,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, Self> {
        let reply::Ink { press, clock } = ink;
        reply::Pen {
            terms: None,
            press: Some(press),
            carrier: Self {
                date: clock.date(),
                is_open: false,
            },
            offer,
            seen,
        }
    }

    /// for an answer that no page gives
    pub(crate) fn bare(
        offer: reply::Offer,
        ink: &'a mut reply::Ink,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, Self> {
        let offer = reply::Offer {
            packs: false,
            ..offer
        };
        Self::pen(offer, ink, seen)
    }

    /// the lines of a head but for the one of its length
    #[inline(always)]
    fn lines(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        use sark::Status;
        let is_ok = lead.status == Status::OK;
        let ok = is_ok.then_some(OK);
        let other = (!is_ok).then(|| {
            let index = PLACES.find(lead.status).map(row);
            let digits = index
                .is_none()
                .then(|| (b"\x5f\x0a\x03", lead.status.digits()));
            (b"\0\0", ((index, digits), DATE))
        });
        let kind = lead.kind(reply::Wire::Three);
        ((ok, other), (self.date.as_bytes(), kind))
    }
}

/// a line that stands in the fixed table
const fn row(at: u8) -> ([u8; 1], Option<[u8; 1]>) {
    use sark::pack::Integer;
    match Integer::spell(6, 0xc0, at as u64) {
        ([first, ..], 1) => ([first], None),
        ([first, more, ..], _) => ([first], Some([more])),
    }
}

/// the line of a length, a whole row of the fixed table if there is nothing
#[inline(always)]
fn line(size: reply::Size) -> impl write::Phrase {
    match size {
        reply::Size::Known(0) => (Some(b"\xc4"), None),
        size => {
            let length = pack::Length::new(size);
            (None, length.map(|length| ([SIZE], length.text())))
        }
    }
}

/// the head of a frame of so many bytes as one word, and how many bytes of it count
#[inline(always)]
fn frame(kind: u8, size: u64) -> ([u8; 8], usize) {
    let (word, wide) = codec::Varint::most(size).word();
    let word = u64::from_le_bytes(word) << 8 | u64::from(kind);
    (word.to_le_bytes(), 1 + wide)
}

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::Three;
    const EXACT: bool = true;
    const FRAMES: bool = true;

    #[inline(always)]
    fn begin(&self, size: usize) -> impl write::Phrase + use<'a> {
        ([HEADERS], codec::Varint::most(size as u64).text())
    }

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        (self.lines(lead), line(lead.size))
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place, size: u64) -> impl write::Phrase + use<'a> {
        matches!(place, reply::Place::Near | reply::Place::Far)
            .then(|| ([DATA], codec::Varint::most(size).text()))
    }

    #[inline(always)]
    fn frame(
        &self,
        sheet: &mut reply::Sheet<'_>,
        (place, size): (reply::Place, u64),
        front: usize,
    ) -> usize {
        let (had, end) = (sheet.size(), sheet.size() - self.gap(place, size).size());
        tell(sheet, 1, end);
        front + sheet.size() - had
    }

    #[inline(always)]
    fn usual<'s>(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
        [begin, length, data]: &'s mut [reply::Few; 3],
    ) -> Option<(
        impl write::Phrase + use<'a, 's>,
        impl write::Phrase + use<'a, 's>,
    )> {
        let word = pack::Length::word(lead.size)?;
        let lines = (self.lines(lead), [SIZE]);
        let head = (lines.size() + word.1) as u64;
        let front = (begin.lay(frame(HEADERS, head)), lines);
        let data = data.lay(frame(DATA, lead.size.guess()));
        let end = match line.map(|line| line.on(Self::WIRE)) {
            Some(line) if line.len() < 62 => Some(([HEADERS, 2 + line.len() as u8, 0, 0], line)),
            Some(_) => return None,
            None => None,
        };
        Some(((front, (length.lay(word), data)), end))
    }

    #[inline(always)]
    fn close(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, at: usize) -> usize {
        let place = reply::Place::Near;
        let (gap, had) = (self.gap(place, lead.size.guess()).size(), sheet.size());
        let seal = reply::Seal {
            front: at - gap,
            gap,
            at,
            size: had - at,
            place,
            is_last: true,
        };
        self.seal(sheet, lead, seal);
        at + sheet.size() - had
    }

    /// what a guess has laid becomes what it is; a body is told how long it is though its head says nothing
    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        let end = match lead.size {
            reply::Size::Known(_) => return,
            reply::Size::Later(guess) => {
                use sark::reply::Places;
                let length = pack::Length::Guess(Places::of(guess));
                length.settle(sheet, seal.front, seal.size)
            }
            reply::Size::Open | reply::Size::None => seal.front,
        };
        let head = seal.at - seal.gap + end - seal.front;
        if seal.place == reply::Place::Near {
            tell(sheet, head + 1, sheet.size());
        }
        if end != seal.front {
            tell(sheet, 1, head);
        }
    }

    fn is_open(&self) -> bool {
        self.is_open
    }

    #[cold]
    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        use sark::reply::Lines;
        let start = sheet.size();
        sheet.run([HEADERS, 0, 0, 0]);
        trailers.write(&mut Lines::new(reply::Wire::Three, sheet));
        tell(sheet, start + 1, sheet.size());
    }
}

/// says at `at`, over another length, how long the frame up to `end` is, and moves what is behind if it must
#[inline(always)]
fn tell(sheet: &mut reply::Sheet<'_>, at: usize, end: usize) {
    match sheet.text().get_mut(at..) {
        Some([one @ ..0x40, ..]) if end - at <= 0x40 => *one = (end - at - 1) as u8,
        Some([high @ 0x40..0x80, low, ..]) if (0x42..0x4002).contains(&(end - at)) => {
            [*high, *low] = (0x4000 | (end - at - 2) as u16).to_be_bytes();
        }
        Some([a @ 0x80..0xc0, b, c, d, ..]) if (0x4004..0x4000_0004).contains(&(end - at)) => {
            [*a, *b, *c, *d] = (0x8000_0000 | (end - at - 4) as u32).to_be_bytes();
        }
        Some([first, ..]) => {
            use std::mem::take;
            let old = 1 << (*first >> 6);
            let size = codec::Varint::most((end - at - old) as u64);
            *sheet = take(sheet).put((at, at + old), size.text());
        }
        Some([]) | None => {}
    }
}
