use crate::{files, reply};
use std::rc;

/// the text of a file, or where it lies on the disk
pub enum Body {
    Here(rc::Rc<reply::Made>),
    Far(files::Far),
}
