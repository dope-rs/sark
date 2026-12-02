use sark_http::payload::response::Method;

use crate::manifold::requests::{Id, entries};

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(super) entry: entries::Occupied<'a, 'd, A, M, ID>,
}

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Reserved<'_, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> Id {
        let entry = &self.entry.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold) fn admit(&mut self, method: Method) {
        self.entry.entry.get_mut().method = method;
    }

    pub(in crate::manifold) fn discard(self) {
        self.entry.entry.discard();
    }
}
