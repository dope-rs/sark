use sark_http::payload::response::{Method, status::Code};

use crate::manifold::requests::{Id, entries};

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(super) entry: entries::Detached<'a, 'd, A, M, ID>,
}

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Reserved<'_, 'd, A, M, ID>
{
    pub(in crate::manifold::requests) fn id(&self) -> Id {
        let entry = &self.entry.owner.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold::requests) fn admit(&mut self, method: Method) {
        self.entry.owner.entry.get_mut().method = method;
    }

    pub(in crate::manifold::requests) fn discard(self) {
        self.entry.owner.entry.discard();
    }

    pub(in crate::manifold::requests) fn respond(mut self, code: Code) {
        self.entry.owner.entry.get_mut().entry = entries::Entry::Responding(code);
        self.entry.push::<false>();
    }
}
