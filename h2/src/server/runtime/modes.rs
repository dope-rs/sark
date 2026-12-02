use crate::server::app;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::handler;
use dope::manifold::network::wire;
use dope::net::link::egress::data;
use o3::buffer::segments;
use sark_core::{
    life::mode,
    manifold::{schedule, server::timing},
};

use crate::{
    frame::numbers,
    server::{
        runtime::{
            self, Context,
            app::{App, Fault, State},
            output::Progress,
        },
        state,
    },
};

pub(super) trait Deadline<'d, ID: Identity, A, W, F, B, G>
where
    A: app::Spec<'d, G>,
    W: wire::Spec + 'd,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), core::convert::Infallible>: o3::mem::raw::Convert<B>,
{
    const TIMING: handler::Timing;

    fn flush(
        run: &mut App<'d, ID, A, W, F, B, (), G>,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
    );

    fn timeout(
        run: &mut App<'d, ID, A, W, F, B, (), G>,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d>;
}

impl<'d, ID: Identity, A, W, F, B, G> Deadline<'d, ID, A, W, F, B, G> for timing::Off
where
    A: app::Spec<'d, G>,
    W: wire::Spec + 'd,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), core::convert::Infallible>: o3::mem::raw::Convert<B>,
{
    const TIMING: handler::Timing = handler::Timing::disabled();

    fn flush(
        run: &mut App<'d, ID, A, W, F, B, (), G>,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
    ) {
        let owner = conn.id();
        let wake = conn.wake_target();
        loop {
            let progress = match crate::conn::outputs::transfer::raw::finish(
                state,
                conn,
                driver,
                None,
                &mut mode::Disabled,
            ) {
                Ok(progress) => progress,
                Err((cause, progress)) => {
                    <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::output(
                        &mut run.fault,
                        owner,
                        cause,
                    );
                    progress
                }
            };
            if matches!(progress, Progress::Blocked) {
                return;
            }
            if state.carrier.status().is_closing() {
                continue;
            }
            let progress = match run.resume(state, conn, driver, schedule::Egress::Released, None) {
                Ok(progress) => progress,
                Err(error) if runtime::input::pending(state, conn, &error) => continue,
                Err(error) => return run.fail(state, conn, driver, error),
            };
            if progress.is_exhausted() {
                wake.wake();
            }
        }
    }

    fn timeout(
        _: &mut App<'d, ID, A, W, F, B, (), G>,
        _: &mut State<'d, ID, A, (), G>,
        _: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        _: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        handler::Timeout::Discard
    }
}

impl<'d, ID: Identity, A, W, F, B, G> Deadline<'d, ID, A, W, F, B, G> for timing::On
where
    A: app::Timed<'d, G>,
    W: wire::Spec + 'd,
    F: Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>,
    B: data::raw::Payload<'d>,
    segments::raw::Data<'d, (), core::convert::Infallible>: o3::mem::raw::Convert<B>,
{
    const TIMING: handler::Timing = handler::Timing::managed();

    fn flush(
        run: &mut App<'d, ID, A, W, F, B, (), G>,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
    ) {
        <timing::Off as Deadline<'d, ID, A, W, F, B, G>>::flush(run, state, conn, driver);
        if state.carrier.status().is_closing() {
            return;
        }
        let due = app::Timed::deadline(&run.app, &state.app);
        if let Err(cause) = state::try_sync(due, conn) {
            conn.reject_deadline(cause);
            if let Err((cause, _)) = crate::conn::outputs::transfer::raw::finish(
                state,
                conn,
                driver,
                Some(numbers::ErrorCode::InternalError),
                &mut mode::Disabled,
            ) {
                <F as Fault<'d, W, A::Failure, ID, runtime::Build<A::Build>>>::output(
                    &mut run.fault,
                    conn.id(),
                    cause,
                );
            }
        }
    }

    fn timeout(
        run: &mut App<'d, ID, A, W, F, B, (), G>,
        state: &mut State<'d, ID, A, (), G>,
        conn: &mut Context<'_, '_, 'd, ID, A, W, B, G>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        run.activate::<timing::Off>(state, conn, driver, schedule::Egress::Unchanged, None);
        if state.carrier.status().is_closing() {
            return handler::Timeout::Discard;
        }
        let update = app::Timed::deadline(&run.app, &state.app)
            .map_or(handler::Deadline::Clear, handler::Deadline::Arm);
        handler::Timeout::Continue(update)
    }
}
