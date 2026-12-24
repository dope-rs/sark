use crate::reply;
use o3::data::bytes::write;
use std::cell;

/// a carrier that writes lines of its own beside those of the answer, and notes how it ended
pub struct Along<'a, C, L> {
    pub(super) carrier: C,
    pub(super) lines: L,
    pub(super) note: &'a cell::Cell<Option<reply::Note>>,
}

impl<'a, C: reply::Carrier, L: write::Phrase + Copy> reply::Carrier for Along<'a, C, L> {
    type Plan = Along<'a, C::Plan, L>;
    type Room = C::Room;

    #[inline(always)]
    fn part(self) -> (Self::Plan, C::Room) {
        let (plan, room) = self.carrier.part();
        let plan = Along {
            carrier: plan,
            lines: self.lines,
            note: self.note,
        };
        (plan, room)
    }

    #[inline(always)]
    fn open<'r>(room: C::Room, most: usize) -> reply::Sheet<'r>
    where
        Self: 'r,
    {
        C::open(room, most)
    }
}

impl<'a, C: reply::Plan, L: write::Phrase + Copy> reply::Plan for Along<'a, C, L> {
    const WIRE: reply::Wire = C::WIRE;
    const EXACT: bool = C::EXACT;
    const FRAMES: bool = C::FRAMES;
    const LINES: bool = C::LINES;
    const LONG: usize = C::LONG;

    #[inline(always)]
    fn begin(&self, size: usize) -> impl write::Phrase + use<'a, C, L> {
        self.carrier.begin(size + self.lines.size())
    }

    #[inline(always)]
    fn front(&self, lead: reply::Lead) -> impl write::Phrase + use<'a, C, L> {
        self.carrier.front(lead)
    }

    fn lines(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead) {
        self.carrier.lines(sheet, lead);
    }

    #[inline(always)]
    fn gap(&self, place: reply::Place, size: u64) -> impl write::Phrase + use<'a, C, L> {
        (self.lines, self.carrier.gap(place, size))
    }

    #[inline(always)]
    fn frame(
        &self,
        sheet: &mut reply::Sheet<'_>,
        body: (reply::Place, u64),
        front: usize,
    ) -> usize {
        self.carrier.frame(sheet, body, front)
    }

    #[inline(always)]
    fn seal(&self, sheet: &mut reply::Sheet<'_>, lead: reply::Lead, seal: reply::Seal) {
        self.note.set(Some(reply::Note {
            status: lead.status,
            size: match seal.place {
                reply::Place::None => Some(0),
                reply::Place::Near | reply::Place::Far => Some(seal.size as u64),
                reply::Place::Open => None,
            },
        }));
        let gap = seal.gap - self.lines.size();
        self.carrier.seal(sheet, lead, reply::Seal { gap, ..seal });
    }

    fn echo(&self, bytes: &[u8]) -> Option<u64> {
        self.carrier.echo(bytes)
    }

    fn trail(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        self.carrier.trail(sheet, trailers);
    }

    fn after(&self, sheet: &mut reply::Sheet<'_>, trailers: &impl reply::Headers) {
        self.carrier.after(sheet, trailers);
    }

    #[inline(always)]
    fn most(&self) -> Option<usize> {
        self.carrier.most()
    }

    #[inline(always)]
    fn is_open(&self) -> bool {
        self.carrier.is_open()
    }

    #[inline(always)]
    fn is_plain(&self) -> bool {
        self.carrier.is_plain()
    }

    #[inline(always)]
    fn plain(self) -> Self {
        Self {
            carrier: self.carrier.plain(),
            ..self
        }
    }
}
