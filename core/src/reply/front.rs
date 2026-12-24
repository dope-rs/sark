use crate::reply::{self, Plan as _};
use o3::data::bytes::write::{self, Phrase as _};

/// the front of a head, and what its wire says before it; the lines of a page are taken for some 64 bytes
#[inline(always)]
pub(super) fn front<P: reply::Plan, H: reply::Headers>(
    plan: &P,
    lead: reply::Lead,
) -> impl write::Phrase + use<P, H> {
    let front = plan.front(lead);
    let lines = if const { H::NONE } { 0 } else { 64 };
    (plan.begin(front.size() + lines), front)
}

/// a sheet that begins with this front, and has room for `most` behind it
#[inline(always)]
pub(super) fn begin<'x, C: reply::Carrier + 'x, H: reply::Headers>(
    room: C::Room,
    (plan, lead): (&C::Plan, reply::Lead),
    most: usize,
) -> reply::Sheet<'x> {
    if const { <C::Plan as reply::Plan>::LINES } {
        let mut sheet = C::open(room, usize::MAX);
        plan.lines(&mut sheet, lead);
        return sheet;
    }
    let front = front::<C::Plan, H>(plan, lead);
    let mut sheet = C::open(room, most.saturating_add(front.most()));
    sheet.run(front);
    sheet
}
