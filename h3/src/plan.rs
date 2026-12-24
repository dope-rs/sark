use o3::data::bytes::write;
use sark::{
    pack::{self, qpack},
    reply,
};

const HEAD: usize = 5;
const DATA: usize = 9;
const DATE: &[u8; 2] = b"\x56\x1d";
const OK: &write::Fixed<16> = &write::Fixed::new(reply::Media::THREE);

/// the places of the statuses in the fixed table
static PLACES: pack::Places = pack::Places::new(&qpack::ROWS);

/// how an answer is spelled in HTTP/3
pub(crate) struct Plan<'a> {
    date: &'a sark::Date,
    /// its head has gone out before
    pub(crate) is_open: bool,
}

impl<'a> Plan<'a> {
    pub(crate) fn pen(offer: reply::Offer, ink: &'a mut reply::Ink) -> reply::Pen<'a, Self> {
        let reply::Ink { press, clock } = ink;
        reply::Pen {
            terms: None,
            press: Some(press),
            carrier: Self {
                date: clock.date(),
                is_open: false,
            },
            offer,
        }
    }

    /// for an answer that no page gives
    pub(crate) fn bare(offer: reply::Offer, ink: &'a mut reply::Ink) -> reply::Pen<'a, Self> {
        let offer = reply::Offer {
            packs: false,
            ..offer
        };
        Self::pen(offer, ink)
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

impl<'a> reply::Plan for Plan<'a> {
    const WIRE: reply::Wire = reply::Wire::Three;

    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a> {
        use sark::Status;
        let is_ok = lead.status == Status::OK;
        let ok = is_ok.then_some(OK);
        let other = (!is_ok).then(|| {
            let index = PLACES.find(lead.status).map(row);
            let digits = index
                .is_none()
                .then(|| (b"\x5f\x0a\x03", lead.status.digits()));
            (b"\x01\0\0\0\0\0\0", ((index, digits), DATE))
        });
        let kind = lead.kind(Self::WIRE);
        let known = match lead.size {
            reply::Size::Known(size @ 1..) => {
                use o3::proof::decimal::Printer;
                let size = Printer::new(size);
                Some(([0x54, size.width().get() as u8], size))
            }
            reply::Size::Known(0)
            | reply::Size::Later(_)
            | reply::Size::Open
            | reply::Size::None => None,
        };
        let zero = (lead.size == reply::Size::Known(0)).then_some(b"\xc4");
        ((ok, other), (self.date.as_bytes(), (kind, (known, zero))))
    }

    fn usual(
        &self,
        lead: reply::Lead,
        line: Option<&'static reply::Line>,
    ) -> Option<(impl write::Phrase + use<'a>, impl write::Phrase + use<'a>)> {
        line.is_none()
            .then_some((lead.media.three(lead.coding), ""))
    }

    fn close(&self, sheet: &mut reply::Sheet<'_>, _: reply::Lead, at: usize) -> usize {
        let size = sheet.size() - at;
        let few = reply::Sheet::few::<b'0'>(size);
        let Some(front) = sheet.text().get_mut(..at) else {
            return at;
        };
        let date = front.get_mut(reply::Media::THREE.len()..);
        if let Some(date) = date.and_then(<[u8]>::first_chunk_mut) {
            *date = *self.date.as_bytes();
        }
        let ends: Option<&mut [u8; 4 + DATA]> = front.last_chunk_mut();
        if let (Some(few), Some([figures @ .., _, _, _, _, _, _, _, high, low])) = (few, ends) {
            *figures = *few;
            [*high, *low] = (size as u16).to_be_bytes();
            return at;
        }
        let at = at + number(sheet, at - DATA, size);
        lengths(sheet, at - DATA, Some(size));
        at
    }

    fn is_open(&self) -> bool {
        self.is_open
    }

    fn gap(&self, place: reply::Place) -> impl write::Phrase + use<'a> {
        matches!(place, reply::Place::Near | reply::Place::Far).then_some([0; DATA])
    }

    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        let mut at = seal.at;
        if matches!(lead.size, reply::Size::Later(_)) {
            at += number(sheet, seal.front, seal.size);
        }
        let has_data = matches!(seal.place, reply::Place::Near | reply::Place::Far);
        let end = if has_data { at - DATA } else { at };
        lengths(sheet, end, has_data.then_some(seal.size));
    }

    #[cold]
    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        use sark::reply::Lines;
        let start = sheet.size();
        sheet.run([1, 0, 0, 0, 0, 0, 0]);
        trailers.write(&mut Lines::new(reply::Wire::Three, sheet));
        let block = sheet.size() - start - HEAD;
        length::<4>(&mut sheet.text()[start + 1..], block);
    }
}

/// the length of a body in its header, and the digits it takes beside the five
fn number(sheet: &mut reply::Sheet<'_>, front: usize, size: usize) -> usize {
    let more = sheet.number::<b'0'>(front, size);
    if more != 0 {
        sheet.text()[front - 6] += more as u8;
    }
    more
}

/// the lengths of the two frames, the second begins at `end`
fn lengths(sheet: &mut reply::Sheet<'_>, end: usize, data: Option<usize>) {
    let text = sheet.text();
    if let Some(size) = data {
        length::<8>(&mut text[end + 1..], size);
    }
    length::<4>(&mut text[1..], end - HEAD);
}

fn length<const N: usize>(place: &mut [u8], size: usize) {
    use dope_quic::codec::Varint;
    let size = Varint::most(size as u64).wide::<N>();
    if let (Some(place), Some(size)) = (place.first_chunk_mut(), size) {
        *place = size;
    }
}
