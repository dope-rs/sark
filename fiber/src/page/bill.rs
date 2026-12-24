use dope_manifold::{conn, io};
use sark::request;

/// so much of them has its room in the place of the page
const BESIDE: usize = 1 << 10;

/// what the values of a page that waits take of memory: they are read within so much
pub struct Bill(usize);

impl Bill {
    pub fn new(seen: &io::Seen<'_, '_>) -> Self {
        Self(seen.pass.purse.spare().max(BESIDE))
    }

    /// the same in a page that runs already
    pub fn here() -> Self {
        dope_fiber::Turn::space(|_space, seen| Self::new(seen)).unwrap_or(Self(0))
    }

    /// the request, whose body is read within what may be lent
    pub fn on<'a>(&self, req: &request::Request<'a>) -> request::Request<'a> {
        use std::cell::Cell;
        request::Request {
            room: Cell::new(self.0),
            ..*req
        }
    }

    /// a loan for what they have taken and for the letters that they have copied; `Err`: there is none
    pub fn pay(
        &self,
        req: &request::Request<'_>,
        seen: &io::Seen<'_, '_>,
    ) -> Result<Option<conn::Loan>, sark::Refusal> {
        let letters = req.body.len() + req.head.text.len();
        let size = self.0 - req.room.get() + letters;
        if size <= BESIDE {
            return Ok(None);
        }
        let size = size.min(u32::MAX as usize) as u32;
        seen.lend(size).map(Some).ok_or(sark::Refusal::Busy)
    }

    /// the same in a page that runs already
    pub fn owe(&self, req: &request::Request<'_>) -> Result<Option<conn::Loan>, sark::Refusal> {
        match dope_fiber::Turn::space(|_space, seen| self.pay(req, seen)) {
            Some(paid) => paid,
            None => Err(sark::Refusal::Busy),
        }
    }
}
