use crate::{session, wire};
use core::{
    ptr::{self, NonNull},
    task::Poll,
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use sark_core::{
    body::{self, flow},
    decode,
    life::{exchange, sequence},
    route,
};
use sark_http::payload::fixed;

pub(super) unsafe fn poll<'d, Tag: Copy, R: route::Own<'d>, ID: Identity, L>(
    selected: *mut session::raw::TaskFinished<'d, Tag, R, conn::Id<'d, ID>>,
    empty: Tag,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
) -> Result<Poll<R::Ready>, fixed::Body<'d>>
where
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    let session::raw::Input {
        tag,
        request,
        account,
        ..
    } = unsafe { &mut *selected };
    account.scope(|mut ledger| {
        let mut event = life.body(exchange);
        let mut loan = unsafe { ledger.bind_mut(request).into_slot() };
        let part = match flow::raw::Codec::step_closed(
            decode::raw::Buffered::body(loan.reborrow()),
            &mut ledger,
            &mut event,
            body::DEFAULT_BUILD_STEP_BUDGET,
        ) {
            Poll::Pending => {
                drop(loan.into_uninit());
                return Ok(Poll::Pending);
            }
            Poll::Ready(Ok(part)) => part,
            Poll::Ready(Err(error)) => {
                let reason = wire::Failure::Route(
                    <<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject(&error),
                )
                .body();
                *tag = empty;
                let pointer = loan.as_mut_ptr().as_ptr();
                let fields = unsafe { ptr::addr_of_mut!((*pointer).head) };
                let body = unsafe {
                    loan.project(NonNull::new_unchecked(ptr::addr_of_mut!((*pointer).body)))
                };
                return Err(unsafe {
                    session::raw::abandon_task(fields, body, &mut ledger, event, reason)
                });
            }
        };
        *tag = empty;
        let request =
            decode::raw::Buffered::request::<R, _, _>(loan, part, &mut ledger, &mut event);
        drop(event);
        Ok(Poll::Ready(request))
    })
}
