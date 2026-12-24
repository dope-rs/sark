use crate::head;
use dope::timer;
use std::rc;

/// until when a page waits, and its request if the answer will ask for it
pub struct Wait {
    pub due: timer::Due,
    pub kept: Option<rc::Rc<head::Kept>>,
}

impl Wait {
    pub const NONE: Self = Self {
        due: timer::Due::NONE,
        kept: None,
    };
}
