use sark_h2::stream;

use crate::{
    Status,
    client::{receive, state::calls},
};

pub(in crate::client) trait Ticket<'d>: Copy {
    type Ready<'a>
    where
        'd: 'a;

    fn reserve(ingress: &mut receive::Claims<'d>) -> Result<(Self, calls::Target), Status>;

    fn poll<'a>(
        self,
        ingress: &'a mut receive::Claims<'d>,
        fault: &mut receive::Fault,
    ) -> Result<receive::Progress<Self::Ready<'a>>, Status>;
}

pub(in crate::client) trait Consume<'d, D = ()>: Ticket<'d> {
    type Output;

    fn consume(
        ready: Self::Ready<'_>,
        call: &mut Option<(stream::Key, Self)>,
        decoder: D,
    ) -> Result<Self::Output, Status>;
}
