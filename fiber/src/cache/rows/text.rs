use crate::cache;
use dope::timer;
use sark::reply;
use std::rc;

/// a text, good for its time
pub(crate) struct Text {
    pub(crate) text: rc::Rc<reply::Made>,
    pub(crate) end: timer::Due,
}

impl cache::Kept for Text {
    fn is_good(&self, now: timer::Tick) -> bool {
        !self.end.is_past(now)
    }

    fn is_out(&self) -> bool {
        reply::Made::is_out(&self.text)
    }

    fn weight(&self) -> usize {
        const HEAD: usize = 16;
        size_of::<Vec<u8>>() + 2 * size_of::<usize>() + 2 * HEAD
    }
}
