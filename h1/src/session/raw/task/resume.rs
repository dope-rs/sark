use crate::{
    server::deadline,
    session,
    wire::{self, body::Complete},
};
use core::{
    ptr::{self, NonNull},
    task::Poll,
};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    decode,
    life::{self, exchange, sequence},
    route,
};
use sark_http::payload::fixed;

pub(super) unsafe fn poll<'d, const BUILD: bool, R, Tag, ID, B, Frame, E, D, W, L>(
    progress: Result<Option<Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    scope: &mut session::Scope<'_, '_, 'd, D, ID, W, L>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    empty: Tag,
    work_tag: Tag,
    done_tag: Tag,
) -> Result<Poll<(usize, R::Ready)>, fixed::Body<'d>>
where
    R: route::Own<'d>,
    Tag: Copy,
    ID: Identity,
    B: admit::Extent,
    E: From<ingress::Error>,
    wire::Failure: From<E>,
    D: session::Dispatch<'d, ID, W, L>,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    use dope::core::BranchError::{First, Second};
    let selected = scope
        .state
        .cast::<session::raw::TaskInput<'d, Tag, R, conn::Id<'d, ID>, B, Frame>>();
    let turn = unsafe { &mut *scope.turn };
    let life = &mut *scope.life;
    let target = unsafe {
        ptr::addr_of_mut!(
            (*selected.cast::<session::raw::TaskFinished<'d, Tag, R, conn::Id<'d, ID>>>()).request
        )
    };
    let account = unsafe { &mut *ptr::addr_of_mut!((*selected).account) };
    account.scope(|mut ledger| {
        let tag = unsafe { &mut *ptr::addr_of_mut!((*selected).tag) };
        let fields = unsafe { ptr::addr_of_mut!((*selected).request.head) };
        let body = unsafe { &mut *ptr::addr_of_mut!((*selected).request.body) };
        let ingress = unsafe { &mut *ptr::addr_of_mut!((*selected).ingress) };
        let mut event;
        let error = 'wire: {
            let complete = match progress {
                Ok(complete) => complete,
                Err(error) => {
                    event = life.body(exchange);
                    break 'wire wire::Failure::from(error);
                }
            };
            if complete.is_none() {
                turn.progress.body = deadline::Body::Progress;
                input.consume_max(usize::MAX);
            }
            event = life.body(exchange);
            let limits = credit::Limits::new(body.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            let mut loan = unsafe { ledger.bind_mut(&mut *body) };
            let pushed = match complete {
                Some(_) => {
                    // SAFETY: the parser completed this exact ingress/ranges pair.
                    let outcome = match unsafe {
                        <<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::flush(
                            &mut loan,
                            ingress,
                            &mut turn.receive.ranges,
                            &mut ledger,
                            &mut event,
                            limits,
                            limits,
                        )
                    } {
                        Ok(()) => Ok(()),
                        Err(First(error)) => {
                            break 'wire wire::Failure::from(E::from(error));
                        }
                        Err(Second(error)) => Err(error),
                    };
                    turn.progress.body = deadline::Body::Progress;
                    outcome
                }
                None => flow::raw::Ingress::<
                    'd,
                    <<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer,
                >::push_to(
                    ingress, &mut loan, &mut ledger, &mut event, limits, limits
                )
                .map_err(flow::PushError::discard),
            };
            'pushed: {
                let reason = match pushed {
                    Err(flow::PushError::Body(error)) => wire::Failure::task_body(error),
                    Err(flow::PushError::Codec(rejected)) => {
                        let ((), error) = rejected.into_parts();
                        wire::Failure::Route(<<R as route::Own<'d>>::Codec as flow::raw::Codec<
                            'd,
                        >>::reject_push(&error))
                        .body()
                    }
                    Ok(()) => {
                        if BUILD {
                            let loan = unsafe { ledger.bind_mut(&mut *body) };
                            match flow::raw::Codec::poll_open(
                                loan,
                                &mut ledger,
                                &mut event,
                                body::DEFAULT_BUILD_STEP_BUDGET,
                            ) {
                                Poll::Pending => {
                                    if complete.is_none() {
                                        *tag = work_tag;
                                    }
                                    break 'pushed;
                                }
                                Poll::Ready(Ok(())) => break 'pushed,
                                Poll::Ready(Err(error)) => wire::Failure::Route(
                                    <<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject(
                                        &error,
                                    ),
                                )
                                .body(),
                            }
                        } else {
                            break 'pushed;
                        }
                    }
                };
                *tag = empty;
                let loan = unsafe { ledger.bind_mut(body).into_slot() };
                let reason =
                    unsafe { session::raw::abandon_task(fields, loan, &mut ledger, event, reason) };
                life.reject(exchange);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                turn.receive.ranges.clear();
                return Err(reason);
            }
            drop(event);
            let Some(complete) = complete else {
                return Ok(Poll::Pending);
            };
            life.observe(life::Event::InputFinished(exchange));
            let mut event = life.body(exchange);
            *tag = empty;
            unsafe {
                ptr::drop_in_place(ingress);
            }

            // SAFETY: the whole state supplies this field; no narrow owner crosses the transition.
            let pointer = unsafe { ptr::addr_of_mut!((*selected).request.body) };
            if let Err(error) =
                unsafe { flow::raw::Receiver::close_exact(pointer, complete.body_len) }
            {
                let loan = unsafe { ledger.bind_mut(&mut *pointer).into_slot() };
                let reason = wire::Failure::task_body(error);
                let reason =
                    unsafe { session::raw::abandon_task(fields, loan, &mut ledger, event, reason) };
                exchange.retire(life, life::Outcome::Rejected);
                turn.writer.capture = Default::default();
                return Err(reason);
            }
            let mut loan = unsafe { ledger.bind_mut(&mut *target).into_slot() };
            let part = match flow::raw::Codec::step_closed(
                decode::raw::Buffered::body(loan.reborrow()),
                &mut ledger,
                &mut event,
                body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                Poll::Pending => {
                    loan.into_uninit();
                    unsafe {
                        ptr::addr_of_mut!(
                            (*selected
                                .cast::<session::raw::TaskFinished<'d, Tag, R, conn::Id<'d, ID>>>(
                                ))
                            .frame
                        )
                        .write(());
                    }
                    *tag = done_tag;
                    drop(event);
                    input.consume_max(complete.consumed);
                    turn.receive.ranges.clear();
                    turn.writer.capture = Default::default();
                    return Ok(Poll::Pending);
                }
                Poll::Ready(Ok(part)) => part,
                Poll::Ready(Err(error)) => {
                    let reason =
                        wire::Failure::Route(<<R as route::Own<'d>>::Codec as flow::raw::Codec<
                            'd,
                        >>::reject(&error))
                        .body();
                    let pointer = loan.as_mut_ptr().as_ptr();
                    let body = unsafe {
                        loan.project(NonNull::new_unchecked(ptr::addr_of_mut!((*pointer).body)))
                    };
                    let reason = unsafe {
                        session::raw::abandon_task(fields, body, &mut ledger, event, reason)
                    };
                    exchange.retire(life, life::Outcome::Rejected);
                    turn.writer.capture = Default::default();
                    return Err(reason);
                }
            };
            let request =
                decode::raw::Buffered::request::<R, _, _>(loan, part, &mut ledger, &mut event);
            drop(event);
            return Ok(Poll::Ready((complete.consumed, request)));
        };
        *tag = empty;
        let loan = unsafe { ledger.bind_mut(body).into_slot() };
        let release = loan.release();
        unsafe {
            ptr::drop_in_place(fields);
        }
        release.discard(event);
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ingress);
        }
        turn.receive.ranges.clear();
        life.diagnostic(&error);
        Err(error.body())
    })
}
