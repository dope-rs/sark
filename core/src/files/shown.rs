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
    media: &'static reply::Media,
    mark: files::Mark,
    varies: bool,
    pub(super) whole: spelled::Spelled,
    /// what one is told who gets no text, too
    pub(super) known: spelled::Spelled,
}

/// what an answer says of the text that follows it, if its lead does not
pub(super) struct Kind {
    pub(super) media: &'static str,
    pub(super) size: u64,
    pub(super) coding: head::Coding,
}

impl reply::Headers for Kind {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        if lines.wire.has_rows() {
            return;
        }
        lines.field(TYPE, self.media);
        lines.field(LENGTH, &self.size);
        if self.coding != head::Coding::Plain {
            lines.field(CODING, self.coding.name());
        }
    }
}

/// what holds of a file whether its text follows or not
struct Known {
    varies: bool,
    mark: files::Mark,
}

impl reply::Headers for Known {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        use crate::Date;
        if self.varies {
            lines.field(VARY, "accept-encoding");
        }
        lines.field(TAG, &self.mark.tag);
        lines.field(CHANGED, &Date::new(self.mark.changed));
        lines.field(UNIT, "bytes");
    }
}

impl Shown {
    /// one form of a file, its heads spelled for every wire
    pub(super) fn new(
        (media, changed): (&'static reply::Media, u64),
        varies: bool,
        (coding, form): (head::Coding, files::Form),
    ) -> Self {
        let kind = Kind {
            media: media.name,
            size: form.size(),
            coding,
        };
        let tag = form.tag;
        let mark = files::Mark { tag, changed };
        let known = spelled::Spelled::new(&Known { varies, mark });
        Self {
            whole: spelled::Spelled::new(&(kind, &known)),
            known,
            form,
            coding,
            media,
            mark,
            varies,
        }
    }

    /// what a wire says line by line if its peers keep them: with so many bytes, or of a file that has not changed
    pub(super) fn lead(&self, wire: reply::Wire, size: Option<u64>) -> reply::Lead {
        use crate::{
            Status,
            reply::{BLANK, Size},
        };
        let blank = reply::Lead::new(Status::OK, &BLANK, Size::None);
        if !wire.has_rows() {
            return blank;
        }
        let (media, coding, size) = match size {
            Some(size) => (self.media, self.coding, Size::Known(size)),
            None => (&BLANK, head::Coding::Plain, Size::None),
        };
        reply::Lead {
            media,
            coding: self.varies.then_some(coding),
            size,
            mark: Some(self.mark),
            ..blank
        }
    }

    /// what its heads hold of memory
    pub(super) fn weight(&self) -> usize {
        self.whole.weight() + self.known.weight()
    }

    /// all of the file
    pub(super) fn send<C: reply::Carrier, H: reply::Headers>(
        &self,
        asset: &rc::Rc<files::Asset>,
        out: reply::Out<'_, C, H>,
    ) -> reply::Sent {
        use crate::files::Body;
        match &self.form.body {
            Body::Here(text) => {
                use crate::reply::Load;
                let lead = self.lead(C::WIRE, Some(self.form.size()));
                let load = Load::Shelf(text.clone());
                out.with(&self.whole).page().file(lead, load)
            }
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
        let lead = self.lead(C::WIRE, Some(far.size));
        if out.wants().0.is_silent {
            return out.with(&self.whole).page().told(lead);
        }
        let Some(file) = far.held() else {
            return out.later(asset.clone(), self.coding);
        };
        let range = 0..far.size;
        let rest = Rest { file, range };
        out.with(&self.whole).page().goes(lead, rest)
    }
}

impl borrow::Borrow<head::Coding> for Shown {
    fn borrow(&self) -> &head::Coding {
        &self.coding
    }
}
