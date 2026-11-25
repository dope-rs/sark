use o3::buffer::{resident, segments::Shape};
use sark_core::manifold::task::app;
use sark_core::{
    body::credit,
    manifold::stream::Boundary,
};

use crate::manifold::{
    Phase,
    requests::{self, book::Book},
};

pub(in crate::manifold) enum Error<E> {
    Request(requests::Error),
    Build(E),
}

pub(in crate::manifold) enum Push<E> {
    Consumed,
    Building,
    Queued,
    Rejected(requests::Error),
    Inactive { phase: Phase },
    Failed(Error<E>),
}

impl<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Book<'d, A, M> {
    pub(in crate::manifold) fn push<E: credit::Evidence>(
        &mut self,
        id: requests::Id,
        data: Shape<resident::Shared<'d>>,
        boundary: Boundary,
        proof: E,
    ) -> Push<A::PushError> {
        let request = self.limits.request();
        let conn = self.limits.connection();
        let feed = match self.entries.identify(id) {
            Ok(feed) => feed,
            Err(error) => return Push::Rejected(error),
        };
        self.body_credit.scope(|mut ledger| {
            // SAFETY: the slot and its issuing account are exclusively borrowed from this book.
            unsafe { ledger.bind(feed) }.push(&mut ledger, proof, data, boundary, request, conn)
        })
    }
}
