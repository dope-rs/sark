use std::{convert::Infallible, marker::PhantomData, mem::ManuallyDrop, ops::ControlFlow, ptr};

use dope::core::BranchError;
use o3::buffer::resident;
use sark_core::{
    body::credit,
    life,
    manifold::{schedule, stream::Boundary, task::response::State},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine, outputs},
    frame::numbers,
    server::{
        self, response::{self, Count, Encoder, Head},
        sync::{self, Budget, Dispatch, book::{phase::{self, Entry, Phase}, ingress::Input}},
    },
    stream,
};

type Connection<'d, R> = machine::Connection<
    'd, crate::ServerRole, <R as sark_core::decode::Decode<'d>>::Plan,
    resident::Shared<'d>, rules::RejectPush, event::Ignore,
>;

pub fn guarded<'a, 'head, 'd, R: Dispatch<'d>>(
    vacant: Option<super::phase::Vacancy<'_, 'd, R>>,
    staged: response::Staged<'a, 'd, R::Plan, event::Ignore>,
    head: o3::mem::slot::Occupied<'head, Head<'d>>,
    progress: ControlFlow<outputs::Full>,
) -> Result<(), numbers::ErrorCode> {
    match progress {
        ControlFlow::Break(_) => {
            let Some(vacant) = vacant else {
                drop(staged);
                drop(head);
                return Err(numbers::ErrorCode::EnhanceYourCalm);
            };
            schedule::ControlTurn::blocked(conn::DataBlock::Egress)
                .apply(vacant.insert(Phase::Head(head.into_inner())));
            std::mem::forget(staged);
        }
        ControlFlow::Continue(()) => {
            std::mem::forget(staged);
            if head.pending.is_empty() {
                drop(head);
            } else {
                let pending = response::raw::into_pending(head);
                let Some(vacant) = vacant else {
                    drop(pending);
                    return Err(numbers::ErrorCode::EnhanceYourCalm);
                };
                schedule::ControlTurn::<conn::DataBlock>::progress(schedule::WorkClass::Data)
                    .apply(vacant.insert(Phase::Body(pending)));
            }
        }
    }
    Ok(())
}

pub fn removed<'d, R: Dispatch<'d>, C: Copy, P: server::app::Diagnostic<Infallible, C>>(
    connection: &mut Connection<'d, R>,
    key: stream::Key,
    error: BranchError<conn::Error, numbers::ErrorCode>,
    owner: C,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock> {
    let error = sync::response(error, owner, report);
    connection.streams().cancel(key, error);
    schedule::ControlTurn::idle()
}

fn body<'d, R: Dispatch<'d>, C: Copy, P: server::app::Diagnostic<Infallible, C>>(
    connection: &mut Connection<'d, R>,
    entry: Entry<'_, 'd, R>,
    mut pending: ptr::NonNull<response::Pending<'d>>,
    owner: C,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock> {
    let key = entry.key();
    match unsafe { pending.as_mut() }.turn(connection, key) {
        Ok(schedule::Turn::Complete) => {
            entry.discard();
            schedule::ControlTurn::fused(schedule::Turn::Complete, schedule::WorkClass::Data)
        }
        Ok(schedule::Turn::Idle) => {
            entry.discard();
            schedule::ControlTurn::fused(schedule::Turn::Idle, schedule::WorkClass::Data)
        }
        Ok(turn) => schedule::ControlTurn::fused(turn, schedule::WorkClass::Data).apply(entry),
        Err(error) => {
            entry.discard();
            removed::<R, _, _>(connection, key, BranchError::First(error), owner, report)
        }
    }
}

/// # Safety
/// The selected entry contains its initialized Head in the final response slot.
pub unsafe fn committed<'d, R: Dispatch<'d>, C: Copy, P: server::app::Diagnostic<Infallible, C>>(
    connection: &mut Connection<'d, R>,
    mut entry: Entry<'_, 'd, R>,
    progress: ControlFlow<outputs::Full>,
    owner: C,
    report: &mut P,
) -> schedule::ControlTurn<conn::DataBlock> {
    if let ControlFlow::Break(_) = progress {
        return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry);
    }
    let place = ptr::NonNull::from(entry.get_mut());
    let mut head: ptr::NonNull<Head<'d>> = unsafe { response::raw::head_ptr(place) };
    let head = unsafe { head.as_mut() };
    if head.pending.is_empty() {
        entry.discard();
        return schedule::ControlTurn::complete();
    }
    let pending = ptr::NonNull::from(&mut head.pending);
    // Both variants keep Pending at the same repr(u8) field offset.
    unsafe { place.as_ptr().cast::<u8>().write(phase::BODY) };
    body(connection, entry, pending, owner, report)
}

pub(in crate::server::sync) struct Driver<'a, 'd: 'a, R: Dispatch<'d>, B, C, P> {
    pub(super) connection: &'a mut Connection<'d, R>,
    pub(super) router: &'a R,
    pub(super) limits: server::Config,
    pub(super) credit: &'a mut credit::raw::Account,
    pub(super) permit: B,
    pub(super) owner: C,
    pub(super) report: &'a mut P,
}

impl<'a, 'd: 'a, R: Dispatch<'d>, B: Budget, C: Copy, P: server::app::Diagnostic<Infallible, C>>
    Driver<'a, 'd, R, B, C, P>
{
    pub(super) fn permit(&mut self) -> Option<B::Permit> {
        if self.connection.output().len() >= self.limits.max_outbound_bytes { return None; }
        self.permit.permit()
    }

    pub(super) fn turn(
        &mut self,
        _: B::Permit,
        mut entry: Entry<'_, 'd, R>,
        _: schedule::WorkClass,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let key = entry.key();
        let place = ptr::NonNull::from(entry.get_mut());
        match unsafe { &mut *place.as_ptr() } {
            Phase::Input(_) => {
                let mut entry = ManuallyDrop::new(entry);
                self.credit.scope(|mut ledger| {
                    let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
                    let mut native = Input {
                        connection: self.connection,
                        limits: self.limits,
                        origin: PhantomData,
                    };
                    self.router.respond(
                        input, &mut ledger, &mut native, self.owner, self.report,
                    )
                })
            }
            Phase::Status(_) if !self.connection.streams().headers().is_ready() => {
                schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry)
            }
            Phase::Status(status) => {
                let status = *status;
                let mut vacant = entry.into_uninit();
                let target = unsafe { response::raw::destination(&mut vacant) };
                let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
                    self.connection, key, target,
                    State::Complete(life::Outcome::Rejected), Count::Pending, (), (),
                );
                let ready = match writer.status(status, Boundary::End) {
                    Ok((staged, head)) => match staged.connection.streams().headers().try_commit(key) {
                        Ok(progress) => {
                            let entry = vacant.insert(Phase::Head(head.into_inner()));
                            std::mem::forget(staged);
                            Ok((entry, progress))
                        }
                        Err(error) => { drop(head); drop(staged); Err(error) }
                    },
                    Err(error) if error.is_pressure() => {
                        return schedule::ControlTurn::blocked(conn::DataBlock::Egress)
                            .apply(vacant.insert(Phase::Status(status)));
                    }
                    Err(error) => Err(error),
                };
                match ready {
                    Ok((entry, progress)) => unsafe {
                        committed(self.connection, entry, progress, self.owner, self.report)
                    },
                    Err(error) => removed::<R, _, _>(
                        self.connection, key, BranchError::First(error), self.owner, self.report,
                    ),
                }
            }
            Phase::Head(_) => {
                match self.connection.streams().headers().try_commit(key) {
                    Ok(progress) => unsafe {
                        committed(self.connection, entry, progress, self.owner, self.report)
                    },
                    Err(error) => {
                        entry.discard();
                        removed::<R, _, _>(self.connection, key, BranchError::First(error), self.owner, self.report)
                    }
                }
            }
            Phase::Body(pending) => body(self.connection, entry, ptr::NonNull::from(pending), self.owner, self.report),
        }
    }
}
