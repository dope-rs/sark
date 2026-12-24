use crate::reply;
use std::rc;

/// a text that goes out by itself, with its place: as small as a pointer
pub struct Own(rc::Rc<reply::Made>);

impl From<Own> for reply::Owed {
    fn from(text: Own) -> Self {
        Self(reply::Load::Own(text.0))
    }
}

impl TryFrom<reply::Owed> for Own {
    type Error = reply::Owed;

    fn try_from(text: reply::Owed) -> Result<Self, reply::Owed> {
        use crate::reply::load::owed::Owed;
        match text.0 {
            reply::Load::Own(text) | reply::Load::Shelf(text) => Ok(Self(text)),
            text => Err(Owed(text)),
        }
    }
}
