use crate::{
    files::{self, spelled},
    head, reply,
};
use std::{borrow, rc};

const TYPE: &reply::Field = &reply::Field::new(head::Name::new("content-type"));
const LENGTH: &reply::Field = &reply::Field::new(head::Name::new("content-length"));
const CODING: &reply::Field = &reply::Field::new(head::Name::new("content-encoding"));
const VARY: &reply::Field = &reply::Field::new(head::Name::new("vary"));
const TAG: &reply::Field = &reply::Field::new(head::Name::new("etag"));
const CHANGED: &reply::Field = &reply::Field::new(head::Name::new("last-modified"));
const UNIT: &reply::Field = &reply::Field::new(head::Name::new("accept-ranges"));

/// a coding of a file that is there, with what its answers say of it
pub(super) struct Shown {
    pub(super) form: files::Form,
    pub(super) coding: head::Coding,
    pub(super) whole: spelled::Spelled,
    /// what one is told who gets no text, too
    pub(super) known: spelled::Spelled,
}

/// what an answer says of the text that follows it
pub(super) struct Kind {
    pub(super) media: &'static str,
    pub(super) size: u64,
    pub(super) coding: head::Coding,
}

impl reply::Headers for Kind {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.field(TYPE, self.media);
        lines.field(LENGTH, &self.size);
        if self.coding != head::Coding::Plain {
            lines.field(CODING, self.coding.name());
        }
    }
}

/// what holds of a file whether its text follows or not
struct Known<'a> {
    varies: bool,
    tag: &'a files::Tag,
    changed: crate::Date,
}

impl reply::Headers for Known<'_> {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        if self.varies {
            lines.field(VARY, "accept-encoding");
        }
        lines.field(TAG, self.tag);
        lines.field(CHANGED, &self.changed);
        lines.field(UNIT, "bytes");
    }
}

impl Shown {
    /// one form of a file, its heads spelled for every wire
    pub(super) fn new(
        (media, changed): (&'static str, u64),
        varies: bool,
        (coding, form): (head::Coding, files::Form),
    ) -> Self {
        let kind = Kind {
            media,
            size: form.size(),
            coding,
        };
        let known = spelled::Spelled::new(&Known {
            varies,
            tag: &form.tag,
            changed: crate::Date::new(changed),
        });
        Self {
            whole: spelled::Spelled::new(&(kind, &known)),
            known,
            form,
            coding,
        }
    }

    /// what it holds of memory: its text, if that lies here, and its heads
    pub(super) fn weight(&self) -> usize {
        self.form.weight() + self.whole.weight() + self.known.weight()
    }

    /// all of the file
    pub(super) fn send<C: reply::Carrier, H: reply::Headers>(
        &self,
        asset: &rc::Rc<files::Asset>,
        out: reply::Out<'_, C, H>,
    ) -> reply::Sent {
        use crate::{files::Body, reply::Load};
        match &self.form.body {
            Body::Here(text) => out.with(&self.whole).page().file(Load::Own(text.clone())),
            Body::Far(far) => self.far((far, asset), out),
        }
    }

    /// from the disk, where nothing is opened for whom the head is enough
    #[cold]
    fn far<C: reply::Carrier, H: reply::Headers>(
        &self,
        (far, asset): (&files::Far, &rc::Rc<files::Asset>),
        out: reply::Out<'_, C, H>,
    ) -> reply::Sent {
        use crate::files::Rest;
        if out.wants().0.is_silent {
            use crate::reply::{BLANK, Size};
            return out.with(&self.whole).page().bare(&BLANK, Size::None);
        }
        let Some(file) = far.held() else {
            return out.later(asset.clone(), self.coding);
        };
        let range = 0..far.size;
        out.with(&self.whole).page().goes(Rest { file, range })
    }
}

impl borrow::Borrow<head::Coding> for Shown {
    fn borrow(&self) -> &head::Coding {
        &self.coding
    }
}
