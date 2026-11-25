use std::{ops::ControlFlow, ptr};

use dope::core::BranchError;
use o3::buffer::resident;
use sark_core::{
    body::credit,
    decode::{self, request, state},
    life,
    manifold::{schedule, stream::Boundary, task::response::State},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine, outputs},
    frame::numbers,
    server::{
        self, response::{self, Count, Encoder, Head},
        state::exchange::{Accepted, Deferred, Routed, receive},
        sync::{self, book::{self, phase::{self, Entry, Phase, Vacancy}, ingress::head::Begin}},
    },
    stream,
};

pub(in crate::server::sync) struct Driver<'a, 'd: 'a, R: decode::Decode<'d>, B, O, D> {
    pub(super) connection: &'a mut machine::Connection<
        crate::ServerRole, R::Plan, resident::Shared<'d>, rules::RejectPush, event::Ignore,
    >,
    pub(super) router: &'a R,
    pub(super) limits: server::Config,
    pub(super) credit: &'a mut credit::raw::Account,
    pub(super) permit: B,
    pub(super) owner: O,
    pub(super) report: &'a mut D,
}

impl<'a, 'd: 'a, R, B, O, D> Driver<'a, 'd, R, B, O, D>
where
    O: Copy,
    D: crate::server::app::Diagnostic<std::convert::Infallible, O>,
    R: decode::Decode<'d>,
    R::Prepared: request::Synchronous<'d>,
    book::Delayed<'d, R>: Deferred<'d, R>,
{
    fn removed(
        &mut self,
        stream: stream::Key,
        error: BranchError<conn::Error, numbers::ErrorCode>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let error = sync::response(error, self.owner, self.report);
        self.connection.streams().cancel(stream, error);
        schedule::ControlTurn::idle()
    }

    fn body(
        &mut self,
        entry: Entry<'_, 'd, R>,
        mut pending: ptr::NonNull<response::Pending<'d>>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = entry.key();
        match unsafe { pending.as_mut() }.turn(self.connection, stream) {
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
                self.removed(stream, BranchError::First(error))
            }
        }
    }

    fn committed(
        &mut self,
        mut entry: Entry<'_, 'd, R>,
        progress: ControlFlow<outputs::Full>,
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
        // repr(u8) gives both variants the identical Head/Pending field offset.
        unsafe { place.as_ptr().cast::<u8>().write(phase::BODY) };
        self.body(entry, pending)
    }

    fn request(
        &mut self,
        mut vacant: Vacancy<'_, 'd, R>,
        stream: stream::Key,
        ready: state::Ready<'d, R::Prepared>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let target = unsafe { response::raw::destination(&mut vacant) };
        let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
            self.connection, stream, target,
            State::Complete(life::Outcome::Completed), Count::Pending, (), (),
        );
        let result = match self.router.try_dispatch(ready, writer) {
            Ok((staged, head)) => match staged.connection.streams().headers().try_commit(stream) {
                Ok(progress) => {
                    let entry = vacant.insert(Phase::Head(head.into_inner()));
                    std::mem::forget(staged);
                    Ok((entry, progress))
                }
                Err(error) => {
                    drop(head);
                    drop(staged);
                    Err((BranchError::First(error), stream))
                }
            },
            Err(error) => Err(error),
        };
        match result {
            Ok((entry, progress)) => self.committed(entry, progress),
            Err((error, stream)) => self.removed(stream, error),
        }
    }

    pub(super) fn routed(
        &mut self,
        mut vacant: Vacancy<'_, 'd, R>,
        stream: stream::Key,
        routed: Routed<'d, R>,
    ) -> schedule::ControlTurn<conn::DataBlock>
    where
        R: decode::Guarded<'d>,
    {
        let next = 'admission: {
            let target = unsafe { response::raw::destination(&mut vacant) };
            let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
                self.connection, stream, target,
                State::Complete(life::Outcome::Rejected), Count::Pending, (), (),
            );
            let (reply, input) = match self.router.try_admit::<_, _, Accepted<'d>>(routed, writer) {
                ControlFlow::Continue(prepared) =>
                    break 'admission ControlFlow::Continue((vacant, receive::<R::Prepared>(prepared))),
                ControlFlow::Break((reply, input)) => (reply, input),
            };
            let reply = match reply {
                Ok((staged, head)) => match staged.connection.streams().headers().try_commit(stream) {
                    Ok(progress) => Ok((staged, head, progress)),
                    Err(error) => {
                        drop(head);
                        drop(staged);
                        Err((sync::response(BranchError::First(error), self.owner, self.report), stream))
                    }
                },
                Err((error, failed)) => Err((sync::response(error, self.owner, self.report), failed)),
            };
            if let Err(error) = unsafe { book::raw::discard(input, self.credit) } {
                if let Ok((staged, head, progress)) = reply {
                    match progress {
                        ControlFlow::Break(_) => drop(staged),
                        ControlFlow::Continue(()) => std::mem::forget(staged),
                    }
                    drop(head);
                }
                break 'admission ControlFlow::Break(Err((error.code(), stream)));
            }
            ControlFlow::Break(match reply {
                Ok((staged, head, progress)) => {
                    let entry = vacant.insert(Phase::Head(head.into_inner()));
                    std::mem::forget(staged);
                    Ok((entry, progress))
                }
                Err(error) => Err(error),
            })
        };
        match next {
            ControlFlow::Continue((vacant, input)) => match input {
                request::Body::Finished(input) => {
                    match unsafe { book::raw::try_body::<R>(input, self.credit) } {
                        Ok(ready) => self.request(vacant, stream, ready),
                        Err(code) => self.removed(stream, BranchError::Second(code)),
                    }
                }
                request::Body::Open(input) => {
                    vacant.insert(Phase::Receiving(input));
                    schedule::ControlTurn::idle()
                }
            },
            ControlFlow::Break(Ok((entry, progress))) => self.committed(entry, progress),
            ControlFlow::Break(Err((error, failed))) => self.removed(failed, BranchError::Second(error)),
        }
    }
}

impl<'a, 'd: 'a, R, B, O, D> schedule::Driver<Phase<'d, R>> for Driver<'a, 'd, R, B, O, D>
where
    O: Copy,
    D: crate::server::app::Diagnostic<std::convert::Infallible, O>,
    B: crate::server::sync::Budget,
    R: decode::Decode<'d>,
    R::Prepared: request::Synchronous<'d>,
    <R::Head as request::Head<'d>>::Start: Begin<'d, R>,
    book::Delayed<'d, R>: Deferred<'d, R>,
{
    type Key = stream::Key;
    type Block = conn::DataBlock;
    type Permit = B::Permit;

    fn permit(&mut self) -> Option<B::Permit> {
        if self.connection.output().len() >= self.limits.max_outbound_bytes { return None; }
        self.permit.permit()
    }

    fn turn(
        &mut self,
        _: B::Permit,
        mut entry: Entry<'_, 'd, R>,
        _: schedule::WorkClass,
    ) -> schedule::ControlTurn<Self::Block> {
        let stream = entry.key();
        let place = ptr::NonNull::from(entry.get_mut());
        match unsafe { &mut *place.as_ptr() } {
            Phase::Routed(_) | Phase::Request(_) | Phase::Status(_)
                if !self.connection.streams().headers().is_ready() =>
            {
                schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry)
            }
            Phase::Routed(routed) => {
                let routed = ptr::NonNull::from(routed);
                let vacant = entry.into_uninit();
                let routed = unsafe { routed.as_ptr().read() };
                <<R::Head as request::Head<'d>>::Start as Begin<'d, R>>::resume(
                    self, vacant, stream, routed,
                )
            }
            Phase::Request(ready) => {
                let ready = ptr::NonNull::from(ready);
                let vacant = entry.into_uninit();
                self.request(vacant, stream, unsafe { ready.as_ptr().read() })
            }
            Phase::Status(status) => {
                let status = *status;
                let mut vacant = entry.into_uninit();
                let target = unsafe { response::raw::destination(&mut vacant) };
                let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
                    self.connection, stream, target,
                    State::Complete(life::Outcome::Rejected), Count::Pending, (), (),
                );
                let ready = match writer.status(status, Boundary::End) {
                    Ok((staged, head)) => match staged.connection.streams().headers().try_commit(stream) {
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
                    Ok((entry, progress)) => self.committed(entry, progress),
                    Err(error) => self.removed(stream, BranchError::First(error)),
                }
            }
            Phase::Head(_) => {
                match self.connection.streams().headers().try_commit(stream) {
                    Ok(progress) => self.committed(entry, progress),
                    Err(error) => {
                        entry.discard();
                        self.removed(stream, BranchError::First(error))
                    }
                }
            }
            Phase::Body(pending) => self.body(entry, ptr::NonNull::from(pending)),
            Phase::Receiving(_) => schedule::ControlTurn::idle().apply(entry),
        }
    }
}
