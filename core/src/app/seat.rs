use dope_manifold::io;

/// the work that is lent to a page for one turn, and what the turn is told
pub struct Seat<'w, 'd, W> {
    pub work: &'w mut W,
    pub seen: &'w io::Seen<'w, 'd>,
}

impl<'d, W> Seat<'_, 'd, W> {
    #[inline(always)]
    pub fn again(&mut self) -> Seat<'_, 'd, W> {
        Seat {
            work: &mut *self.work,
            seen: self.seen,
        }
    }
}
