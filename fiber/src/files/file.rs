use sark::{files, reply};
use std::rc;

/// a file of a folder, answered from memory or from the disk
pub struct File(pub(crate) rc::Rc<files::Asset>);

impl sark::Response for File {
    const ASKS: bool = true;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.0.send(out)
    }
}
