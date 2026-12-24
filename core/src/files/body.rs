use crate::files;
use std::rc;

/// the text of a file, or where it lies on the disk
pub enum Body {
    Here(rc::Rc<Vec<u8>>),
    Far(files::Far),
}
