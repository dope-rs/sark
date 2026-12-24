use dope::queue;
use sark::reply;

/// the place of one request to this origin
pub struct Out<'a> {
    sheet: reply::Sheet<'a>,
    origin: &'a crate::Origin,
}

impl<'a> Out<'a> {
    pub(crate) fn new(space: queue::Space<'a>, origin: &'a crate::Origin) -> Self {
        Self {
            sheet: space.into(),
            origin,
        }
    }

    pub fn head(self, verb: sark::Verb, path: &str) -> Result<crate::Lines<'a>, crate::Wrong> {
        crate::Lines::open(self.sheet, &self.origin.base, verb, path)
    }

    pub fn start(self, head: &crate::Head) -> crate::Lines<'a> {
        crate::Lines::start(self.sheet, &self.origin.base, head)
    }
}
