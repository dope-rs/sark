use crate::{files, head, reply};
use dope::file;
use std::rc;

/// an answer of which nothing is said yet, for its file has still to be opened
pub struct Later {
    pub(crate) asset: rc::Rc<files::Asset>,
    pub(crate) coding: head::Coding,
    pub(crate) status: crate::Status,
    /// what its author says beside it, spelled for its wire
    pub(crate) lines: Vec<u8>,
    pub(crate) file: Option<rc::Rc<file::File>>,
}

impl Later {
    /// where its file lies
    pub fn far(&self) -> Option<&files::Far> {
        self.asset.far(self.coding).map(|(_shown, far)| far)
    }

    /// its file stands open: the answer is of what is there now
    pub fn open(mut self, file: rc::Rc<file::File>) -> crate::Result<Self> {
        use crate::files::Tag;
        use dope_sys::file::Kind;
        let facts = file.facts()?;
        if facts.kind != Kind::File {
            return Err(crate::Status::NOT_FOUND.into());
        }
        let (shown, far) = self
            .asset
            .far(self.coding)
            .ok_or(crate::Status::NOT_FOUND)?;
        if Tag::from(&facts) == shown.form.tag {
            self.file = Some(far.share(file));
        } else {
            let far = far.again(facts.size);
            self.file = Some(far.share(file));
            self.asset = self.asset.again(self.coding, &facts, far).into();
        }
        Ok(self)
    }
}

impl reply::Headers for Later {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.text(&self.lines);
    }
}

impl reply::Response for Later {
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        self.asset.clone().send(out.status(self.status).with(self))
    }
}
