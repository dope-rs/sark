use dope_quic::{conn::id, stream, wire::stream::Id};
use o3::buffer::segments::source::Sequence;
use sark_core::{life, manifold::stream::Boundary};

use crate::manifold::{
    Phase,
    requests::{self, book::Book},
    server,
};

pub(in crate::manifold) enum Push {
    Consumed,
    Building,
    Queued,
    Handled,
    Rejected(requests::Error),
    Inactive { phase: Phase },
    Failed(requests::Error),
}

impl<'d, A: crate::manifold::server::Application<'d, ID>, M: stream::release::Mode, const ID: u8>
    Book<'d, A, M, ID>
{
    pub(in crate::manifold) fn push<'scope, O, D, B, const RECONCILE: bool>(
        &mut self,
        id: requests::Id,
        data: Sequence<'d>,
        boundary: Boundary,
        native: server::Head<'_, 'scope, 'd, A::Plan, O, D, B, ID, RECONCILE>,
    ) -> Push
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: stream::Recv,
    {
        let request = self.limits.request();
        let connection = self.limits.connection();
        let feed = match self.entries.identify(id) {
            Ok(feed) => feed,
            Err(error) => return Push::Rejected(error),
        };
        self.body_credit.scope(|mut ledger| {
            // SAFETY: the slot and its issuing account are exclusively borrowed from this book.
            unsafe { ledger.bind(feed) }.push(
                &mut ledger,
                native,
                data,
                boundary,
                request,
                connection,
            )
        })
    }
}
