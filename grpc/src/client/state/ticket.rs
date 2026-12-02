use sark_h2::stream;

use crate::{
    Status,
    client::{receive, state::calls},
};

pub(in crate::client) trait Ticket<'d, D = ()>: Copy {
    type Output;

    fn reserve(ingress: &mut receive::Claims<'d>) -> Result<(Self, calls::Target), Status>;

    fn take(
        self,
        ingress: &mut receive::Claims<'d>,
        fault: &mut receive::Fault,
        call: &mut Option<(stream::Key, Self)>,
        decoder: D,
    ) -> Result<receive::Progress<Result<Self::Output, Status>>, Status>;
}
