use crate::client::receive::assemble::Assembler;
use dope::core::driver::schedule::ready::wake::table;
use sark_h2::stream;

use crate::{
    Status,
    client::{receive, state::calls},
};

pub(in crate::client) trait Ticket<'d>: Copy {
    type Ready<'a>
    where
        'd: 'a;

    fn consumed<const SEND: bool>() -> crate::Reason;

    fn reserve(ingress: &mut receive::Claims<'d>) -> Result<(Self, calls::Target), Status>;

    fn poll<'a, 'wait, const LIVE: bool>(
        self,
        ingress: &'a mut Assembler<'d>,
        waiters: &'wait table::Table<'d>,
    ) -> Result<receive::Progress<'wait, 'd, Self::Ready<'a>>, Status>;
}

pub(in crate::client) trait Consume<'d, D = ()>: Ticket<'d> {
    type Output;

    fn consume(
        ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        decoder: D,
    ) -> Result<Self::Output, Status>;
}
