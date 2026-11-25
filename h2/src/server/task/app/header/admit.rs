use std::ops::ControlFlow;

use dope::{
    core::{BranchError, driver::route::Identity},
    manifold::network::listener::conn::Id,
};
use sark_core::{
    decode::{self, request, state},
    life,
    manifold::{schedule, task::{app::Runtime, response::State}},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn,
    frame::numbers,
    server::{
        response::{Count, Encoder},
        state::{
            Transitions,
            exchange::{self, Accepted, Input},
        },
        task::{
            app::{drive::Drive, header},
            response, *,
        },
    },
    stream,
};

pub(in crate::server::task::app) trait Begin<'d, R: Runtime<'d>>:
    Sized
{
    fn begin<ID: Identity + 'd, Q, F: rules::Policy>(
        self,
        head: Drive<'_, 'd, ID, R, Q>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        stream: stream::Key,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<Id<'d, ID>>;
}

impl<'a, 'd, ID: Identity + 'd, R, Q> Drive<'a, 'd, ID, R, Q>
where
    R: Runtime<'d, Target = Target<'d, ID>> + decode::Guarded<'d>,
    Q: Transitions<Id<'d, ID>>,
{
    pub(in crate::server::task::app) fn admit_next<F: rules::Policy>(
        self,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error> {
        let Some((stream, routed)) = self.state.data().take_route() else {
            return Ok(());
        };
        self.resume(connection, stream, routed, report)?;
        Ok(())
    }

    fn resume<I, F: rules::Policy>(
        self,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        stream: stream::Key,
        routed: request::Guarded<R::Guarded<I>>,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error>
    where
        I: Input<'d> + state::admit::Bodies,
    {
        let mut head = self;
        let call = identify(head.conn, stream);
        let slot = match head.state.vacant(connection, stream) {
            Some(slot) => slot,
            None => {
                let result = head.state.body_credit.scope(|mut ledger| {
                    let routed = routed.into_state();
                    // This fresh or deferred body remains in this exact account.
                    unsafe { exchange::raw::Closing::new(routed, &mut ledger) }
                        .discard::<I, _>(head.mode.body(call))
                });
                let error = match result {
                    Ok(()) => numbers::ErrorCode::EnhanceYourCalm,
                    Err(error) => error.code(),
                };
                head.reset(connection, stream, error);
                return Ok(());
            }
        };
        let next = 'admission: {
            let connection = slot.connection;
            let body_credit = slot.body_credit;
            let mut vacant = slot.response.into_inner();
            let target = unsafe { crate::server::response::raw::destination(&mut vacant) };
            let writer = Encoder::<_, _, Q, _, _, dope::manifold::network::listener::conn::Id<'d, ID>>::new(
                connection, stream, target, State::Complete(life::Outcome::Rejected),
                Count::Settled, (), (),
            );
            let (reply, input) = match head.router.as_ref().get_ref()
                .try_admit::<_, _, Accepted<'d>>(routed, writer)
            {
                ControlFlow::Continue(ready) => break 'admission Ok(Some(ready)),
                ControlFlow::Break((reply, input)) => (reply, input),
            };
            let reply = match reply {
                Ok((staged, target)) => {
                    match staged.connection.streams().headers().try_commit(stream) {
                        Ok(progress) => Ok((staged, target, progress)),
                        Err(error) => {
                            drop(target);
                            drop(staged);
                            crate::server::runtime::app::response(
                                head.mode, call, &error, report,
                            );
                            Err((error.code(), stream))
                        }
                    }
                }
                Err((error, failed)) => {
                    let code = match error {
                        BranchError::First(error) => {
                            crate::server::runtime::app::response(
                                head.mode, identify(head.conn, failed), &error, report,
                            );
                            error.code()
                        }
                        BranchError::Second(code) => code,
                    };
                    Err((code, failed))
                }
            };
            let release = body_credit.scope(|mut ledger| {
                // The rejected input has remained in this exact Book account.
                let input = unsafe { ledger.bind(input) };
                input.discard(&mut ledger, head.mode.body(call))
            });
            if let Err(error) = release {
                if let Ok((staged, target, progress)) = reply {
                    match progress {
                        ControlFlow::Break(_) => drop(staged),
                        ControlFlow::Continue(()) => std::mem::forget(staged),
                    }
                    drop(target);
                }
                break 'admission Err((error.code(), stream));
            }
            match reply {
                Ok((staged, mut target, progress)) => {
                    Transitions::ready(head.mode, call);
                    match progress {
                        ControlFlow::Break(_) => {
                            let entry = vacant.insert(response::Response::Head(target.into_inner()));
                            std::mem::forget(staged);
                            schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(entry);
                        }
                        ControlFlow::Continue(()) => {
                            target.get_mut().observe(head.mode, call);
                            if target.get_mut().pending.is_empty() {
                                std::mem::forget(staged);
                                drop(target);
                                call.retire(head.mode, life::Outcome::Rejected);
                            } else {
                                let crate::server::response::Head { pending, state, .. } = target.into_inner();
                                let entry = vacant.insert(response::Response::Body { pending, state });
                                std::mem::forget(staged);
                                schedule::ControlTurn::<conn::DataBlock>::progress(schedule::WorkClass::Data).apply(entry);
                            }
                        }
                    }
                    Ok(None)
                }
                Err(error) => Err(error),
            }
        };
        match next {
            Ok(Some(ready)) => {
                // SAFETY: admission retains the selected or fresh request in
                // this same Drive and Book through guard completion.
                unsafe { header::raw::accept(head, connection, stream, ready) }?;
            }
            Ok(None) => {}
            Err((error, failed)) => {
                head.reset(connection, failed, error);
            }
        }
        Ok(())
    }
}

impl<'d, R> Begin<'d, R>
    for request::Guarded<R::Guarded<state::Routed>>
where
    R: Runtime<'d> + decode::Guarded<'d>,
{
    fn begin<ID: Identity + 'd, Q, F: rules::Policy>(
        self,
        head: Drive<'_, 'd, ID, R, Q>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        stream: stream::Key,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<Id<'d, ID>>,
    {
        if !connection.streams().headers().is_ready() {
            let evidence = head.mode.body(identify(head.conn, stream));
            head.state.data().try_route::<R, _>(stream, self, evidence)?;
            return Ok(());
        }
        head.resume(connection, stream, self, report)
    }
}

impl<'d, R, U> Begin<'d, R> for request::Plain<U>
where
    R: Runtime<'d>,
    U: state::Admission<'d, R::Prepared, Accepted<'d>,
        Output = <<R::Prepared as request::Prepared<'d>>::Family as state::Family<'d, 
            R::Prepared,
        >>::State<Accepted<'d>>,
    >,
{
    fn begin<ID: Identity + 'd, Q, F: rules::Policy>(
        self,
        head: Drive<'_, 'd, ID, R, Q>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        stream: stream::Key,
        _: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<Id<'d, ID>>,
    {
        let input = state::Admission::<'d, R::Prepared, Accepted<'d>>::admit(self.into_state());
        // SAFETY: Plain admission just created this uncharged body for this Book.
        unsafe { header::raw::accept(head, connection, stream, input) }
    }
}

impl<'d, R, U, G> Begin<'d, R> for request::Start<U, G>
where
    R: Runtime<'d>,
    request::Plain<U>: Begin<'d, R>,
    request::Guarded<G>: Begin<'d, R>,
{
    fn begin<ID: Identity + 'd, Q, F: rules::Policy>(
        self,
        head: Drive<'_, 'd, ID, R, Q>,
        connection: &mut crate::conn::machine::Connection<crate::ServerRole, F, o3::buffer::resident::Shared<'d>>,
        stream: stream::Key,
        report: &mut impl crate::server::app::Response<Id<'d, ID>>,
    ) -> Result<(), conn::Error>
    where
        R: Runtime<'d, Target = Target<'d, ID>>,
        Q: Transitions<Id<'d, ID>>,
    {
        match self {
            Self::Plain(request) => request.begin(head, connection, stream, report),
            Self::Guarded(request) => request.begin(head, connection, stream, report),
        }
    }
}
