use core::marker::PhantomData;
use dope_quic::{conn::id, stream, wire::stream::Id as StreamId};
use o3::buffer::segments::source::ContiguousPool;
use sark_core::{body::credit, life};

use sark_core::manifold::stream::Boundary;
use sark_http::payload::response::{Method, status::Code};

use crate::manifold::requests::{Id, entries::Reserved};

pub(in crate::manifold) enum Head<R> {
    Reserved(R),
    Stopped,
}

/// One reserved slot under its issuing account's exclusive loan.
#[must_use = "a reserved request head must be committed or discarded"]
pub(in crate::manifold) struct Claim<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
    K = (),
> {
    pub(in crate::manifold) reserved: Reserved<'a, 'd, A, M, ID>,
    account: &'a mut credit::raw::Account,
    segments: &'a ContiguousPool<'d>,
    method: PhantomData<K>,
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Claim<'a, 'd, A, M, ID>
{
    pub(super) fn new(
        reserved: Reserved<'a, 'd, A, M, ID>,
        account: &'a mut credit::raw::Account,
        segments: &'a ContiguousPool<'d>,
    ) -> Self {
        Self {
            reserved,
            account,
            segments,
            method: PhantomData,
        }
    }

    pub(in crate::manifold) fn admit(mut self, method: Method) -> Claim<'a, 'd, A, M, ID, Method> {
        self.reserved.admit(method);
        Claim {
            reserved: self.reserved,
            account: self.account,
            segments: self.segments,
            method: PhantomData,
        }
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    K,
    const ID: u8,
> Claim<'a, 'd, A, M, ID, K>
{
    pub(in crate::manifold) fn id(&self) -> Id {
        self.reserved.id()
    }

    pub(in crate::manifold) fn discard(self) {
        self.reserved.discard();
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Claim<'a, 'd, A, M, ID, Method>
{
    pub(in crate::manifold) fn begin<'scope, O, D, B, const RECONCILE: bool>(
        self,
        app: &A,
        head: A::Head,
        native: crate::manifold::server::Head<'_, 'scope, 'd, A::Plan, O, D, B, ID, RECONCILE>,
        limit: usize,
        boundary: Boundary,
    ) -> crate::manifold::server::Outcome
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, StreamId, Retention = M>
            + crate::manifold::server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: crate::manifold::server::deadline::state::State<'d>,
        B: stream::Recv,
    {
        let Self {
            reserved,
            account,
            segments,
            ..
        } = self;
        account.scope(|mut ledger| {
            let (root, input) =
                crate::manifold::requests::entries::live::Input::reserved(reserved, &ledger);
            A::h3_begin(
                app,
                head,
                root,
                input,
                &mut ledger,
                native,
                segments,
                limit,
                boundary,
            )
        })
    }

    pub(in crate::manifold) fn respond(self, code: Code) {
        self.reserved.respond(code);
    }
}
