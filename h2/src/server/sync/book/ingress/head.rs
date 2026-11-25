use std::{mem::{self, MaybeUninit}, ops::ControlFlow};

use o3::{mem::slot};
use sark_core::{
    decode::{self, request, state},
    life,
    manifold::{schedule, stream::Boundary, task::response::State},
};
use sark_http::{
    field::metadata::section::{
        self,
        state::{RetainedHead, Selected},
    },
    payload::response::status::Code,
};

use crate::{
    conn,
    frame::numbers,
    server::{
        self, payload,
        response::{self, Count, Encoder, Head},
        state::exchange::{Accepted, Deferred, Routed, receive},
        sync::{
            self,
            book::{self, Delayed, driver::Driver, ingress::Ingress, phase::{Phase, Vacancy}},
        },
    },
    stream,
};

type Retained<P> = RetainedHead<<P as section::Policy>::Block, Selected<P>>;

pub(in crate::server::sync) trait Begin<'d, R>:
    request::Selection
where
    R: decode::Decode<'d, Prepared: request::Synchronous<'d>, Head: request::Head<'d, Start = Self>>,
{
    fn begin<O: Copy>(
        self,
        ingress: &mut Ingress<'_, 'd, R>,
        router: &R,
        stream: stream::Key,
        limits: server::Config,
        owner: O,
        report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    );

    fn resume<B, O: Copy, D: crate::server::app::Diagnostic<std::convert::Infallible, O>>(
        driver: &mut Driver<'_, 'd, R, B, O, D>,
        vacant: Vacancy<'_, 'd, R>,
        stream: stream::Key,
        routed: Delayed<'d, R>,
    ) -> schedule::ControlTurn<conn::DataBlock>;
}

impl<'a, 'd: 'a, R> Ingress<'a, 'd, R>
where
    R: decode::Decode<'d>,
    R::Prepared: request::Synchronous<'d>,
    <<R::Head as request::Head<'d>>::Start as request::Selection>::Deferred<
        Routed<'d, R>,
    >: Deferred<'d, R>,
{
    fn try_route(
        &mut self,
        stream: stream::Key,
        route: Routed<'d, R>,
    ) -> Result<(), Routed<'d, R>>
    where
        <R::Head as request::Head<'d>>::Start: request::Selection<Deferred<Routed<'d, R>> = Routed<'d, R>>,
    {
        let Some(slot) = self.book.runtime.vacant(stream) else {
            return Err(route);
        };
        slot.insert(Phase::Routed(route), Some(conn::DataBlock::Egress));
        Ok(())
    }

    fn guard<O: Copy>(
        &mut self,
        router: &R,
        stream: stream::Key,
        routed: request::Guarded<R::Guarded<state::Routed>>,
        owner: O,
        report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    ) -> Option<request::Body<crate::server::state::exchange::Buffered<'d, R::Prepared>>>
    where
        R: decode::Guarded<'d>,
    {
        // A fresh guard can finish empty even when Book has no free slot.
        // The original late admission therefore retains one local destination.
        let mut storage = MaybeUninit::<Head<'d>>::uninit();
        let next = 'admission: {
            let writer = Encoder::<_, _, life::mode::Disabled, _, _>::new(
                self.connection, stream, slot::Vacant::new(&mut storage),
                State::Complete(life::Outcome::Rejected), Count::Pending, (), (),
            );
            let (reply, input) =
                match router.try_admit::<_, _, Accepted<'d>>(routed, writer) {
                    ControlFlow::Continue(plan) => break 'admission Ok(Some(receive::<R::Prepared>(plan))),
                    ControlFlow::Break((reply, input)) => (reply, input),
                };
            let reply = match reply {
                Ok((staged, head)) =>
                    match staged.connection.streams().headers().try_commit(stream) {
                        Ok(progress) => Ok((staged, head, progress)),
                        Err(error) => {
                            drop(head);
                            drop(staged);
                            Err((sync::response(dope::core::BranchError::First(error), owner, report), stream))
                        }
                    },
                Err((error, failed)) => Err((sync::response(error, owner, report), failed)),
            };
            // Release rejected input after guard/header commit and before late admission.
            if let Err(error) = unsafe { book::raw::discard(input, &mut self.book.credit) } {
                if let Ok((staged, head, progress)) = reply {
                    match progress {
                        ControlFlow::Break(_) => drop(staged),
                        ControlFlow::Continue(()) => mem::forget(staged),
                    }
                    drop(head);
                }
                break 'admission Err(dope::core::BranchError::First((error.code(), stream)));
            }
            match reply {
                Ok((staged, head, ControlFlow::Break(_))) => {
                    let Some(slot) = self.book.runtime.vacant(stream) else {
                        drop(staged);
                        drop(head);
                        break 'admission Err(dope::core::BranchError::First((numbers::ErrorCode::EnhanceYourCalm, stream)));
                    };
                    slot.insert(Phase::Head(head.into_inner()), Some(conn::DataBlock::Egress));
                    mem::forget(staged);
                }
                Ok((staged, head, ControlFlow::Continue(()))) => {
                    mem::forget(staged);
                    if head.pending.is_empty() {
                        drop(head);
                    } else {
                        let pending = response::raw::into_pending(head);
                        if let Err(failure) = self.book.runtime.try_insert(
                            stream, Phase::Body(pending), schedule::Activation::data(None),
                        ) {
                            break 'admission Err(dope::core::BranchError::Second(failure));
                        }
                    }
                }
                Err(error) => break 'admission Err(dope::core::BranchError::First(error)),
            }
            Ok(None)
        };
        match next {
            Ok(input) => input,
            Err(dope::core::BranchError::First((error, failed))) => { self.reset(failed, error); None }
            Err(dope::core::BranchError::Second(failure)) => { self.reject(failure); None }
        }
    }

    fn status(&mut self, stream: stream::Key, status: Code, limits: server::Config) {
        let phase = Phase::Status(status);
        self.admit(stream, phase, limits);
    }

    pub(super) fn select(
        &mut self,
        router: &R,
        stream: stream::Key,
        head: Retained<R::Plan>,
        boundary: Boundary,
        limits: server::Config,
    ) -> Option<<R::Head as request::Head<'d>>::Start> {
        let head = match router.try_head(head) {
            Ok(head) => head,
            Err(error) => {
                self.status(stream, error.status(), limits);
                return None;
            }
        };
        match request::Head::try_start(head, limits.max_request_body_bytes, boundary) {
            Ok(start) => Some(start),
            Err(error) => {
                let error = error.discard();
                self.reset(stream, payload::Error::Body(error).code());
                None
            }
        }
    }

    fn store(
        &mut self,
        stream: stream::Key,
        body: request::Body<crate::server::state::exchange::Buffered<'d, R::Prepared>>,
        limits: server::Config,
    ) {
        match body {
            request::Body::Finished(input) => {
                // SAFETY: this freshly admitted head has not charged any DATA.
                match unsafe { book::raw::try_body::<R>(input, &mut self.book.credit) } {
                    Ok(input) => self.admit(stream, Phase::Request(input), limits),
                    Err(error) => self.reset(stream, error),
                }
            }
            request::Body::Open(input) => {
                if let Err(input) = self.try_receive(stream, input) {
                    // SAFETY: failed initial insertion returns this uncharged body.
                    let error = match unsafe {
                        book::raw::discard_buffered(input, &mut self.book.credit)
                    } {
                        Ok(()) => numbers::ErrorCode::EnhanceYourCalm,
                        Err(error) => error.code(),
                    };
                    self.reset(stream, error);
                }
            }
        }
    }

    fn plain<T>(&mut self, stream: stream::Key, request: request::Plain<T>, limits: server::Config)
    where
        T:
            state::Admission<'d, R::Prepared, Accepted<'d>,
                    Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, 
                        R::Prepared,
                    >>::State<Accepted<'d>>,
                >,
    {
        let admitted = state::Admission::<'d, R::Prepared, Accepted<'d>>::admit(request.into_state());
        self.store(stream, receive::<R::Prepared>(admitted), limits)
    }

    fn checked<O: Copy>(
        &mut self,
        router: &R,
        stream: stream::Key,
        request: request::Guarded<R::Guarded<state::Routed>>,
        limits: server::Config,
        owner: O,
        report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    ) where
        R: decode::Guarded<'d>,
        <R::Head as request::Head<'d>>::Start: request::Selection<Deferred<Routed<'d, R>> = Routed<'d, R>>,
    {
        if self.connection.output().len() >= limits.max_outbound_bytes
            || !self.connection.streams().headers().is_ready()
        {
            let request = request::Guarded::new(R::defer_guarded::<Accepted<'d>>(request.into_state()));
            if let Err(input) = self.try_route(stream, request) {
                // SAFETY: failed initial insertion returns this uncharged route.
                let error = match unsafe { book::raw::discard_route::<R>(input, &mut self.book.credit) }
                {
                    Ok(()) => numbers::ErrorCode::EnhanceYourCalm,
                    Err(error) => error.code(),
                };
                self.reset(stream, error);
            }
            return;
        }
        let body = match self.guard(router, stream, request, owner, report) {
            Some(body) => body,
            None => return,
        };
        self.store(stream, body, limits);
    }
}

impl<'d, R, U> Begin<'d, R> for request::Plain<U>
where
    R: decode::Decode<'d>,
    R::Head: request::Head<'d, Start = Self>,
    R::Prepared: request::Synchronous<'d>,
    U: state::Admission<'d, R::Prepared, Accepted<'d>,
            Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<Accepted<'d>>,
        >,
{
    fn begin<O: Copy>(
        self,
        ingress: &mut Ingress<'_, 'd, R>,
        _: &R,
        stream: stream::Key,
        limits: server::Config,
        _: O,
        _: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    ) {
        ingress.plain(stream, self, limits);
    }

    fn resume<B, O: Copy, D: crate::server::app::Diagnostic<std::convert::Infallible, O>>(
        _: &mut Driver<'_, 'd, R, B, O, D>,
        _: Vacancy<'_, 'd, R>,
        _: stream::Key,
        never: Delayed<'d, R>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        match never {}
    }
}

impl<'d, R> Begin<'d, R>
    for request::Guarded<R::Guarded<state::Routed>>
where
    R: decode::Guarded<'d>,
    R::Head: request::Head<'d, Start = Self>,
    R::Prepared: request::Synchronous<'d>,
{
    fn begin<O: Copy>(
        self,
        ingress: &mut Ingress<'_, 'd, R>,
        router: &R,
        stream: stream::Key,
        limits: server::Config,
        owner: O,
        report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    ) {
        ingress.checked(router, stream, self, limits, owner, report);
    }

    fn resume<B, O: Copy, D: crate::server::app::Diagnostic<std::convert::Infallible, O>>(
        driver: &mut Driver<'_, 'd, R, B, O, D>,
        vacant: Vacancy<'_, 'd, R>,
        stream: stream::Key,
        routed: Delayed<'d, R>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        driver.routed(vacant, stream, routed)
    }
}

impl<'d, R, U> Begin<'d, R>
    for request::Start<U, R::Guarded<state::Routed>>
where
    R: decode::Guarded<'d>,
    R::Head: request::Head<'d, Start = Self>,
    R::Prepared: request::Synchronous<'d>,
    U: state::Admission<'d, R::Prepared, Accepted<'d>,
            Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, R::Prepared>>::State<Accepted<'d>>,
        >,
{
    fn begin<O: Copy>(
        self,
        ingress: &mut Ingress<'_, 'd, R>,
        router: &R,
        stream: stream::Key,
        limits: server::Config,
        owner: O,
        report: &mut impl crate::server::app::Diagnostic<std::convert::Infallible, O>,
    ) {
        match self {
            request::Start::Plain(request) => ingress.plain(stream, request, limits),
            request::Start::Guarded(request) => ingress.checked(router, stream, request, limits, owner, report),
        }
    }

    fn resume<B, O: Copy, D: crate::server::app::Diagnostic<std::convert::Infallible, O>>(
        driver: &mut Driver<'_, 'd, R, B, O, D>,
        vacant: Vacancy<'_, 'd, R>,
        stream: stream::Key,
        routed: Delayed<'d, R>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        driver.routed(vacant, stream, routed)
    }
}
