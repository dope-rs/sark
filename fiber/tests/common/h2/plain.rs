use o3::depot::index::set;
use o3::mem::slot;
use std::{cell::Cell, fmt::Debug, iter, num::NonZero, time::Duration};

use dope::core::BranchError;
use dope::core::client::provider::Error;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings::{self, errors};
use dope::core::executor::{self, session::Session};
use dope::core::io::socket::Listener;
use dope::core::topology::lending::Error::{Build, Run};
use dope::manifold::app::creation;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::{
    listener::{ExecutionError, Watch, conn::Id, handler::failures::Close},
    wire,
};
use dope_test::reclaim::Reports;
use o3::alloc;
use o3::base::cell::region::{self, Token};
use o3::buffer::hold::limits::Bound;
use sark_core::life::{exchange, mode};
use sark_core::manifold::{schedule, stream::Boundary};
use sark_fiber::Config;
use sark_grpc::protocol::request;
use sark_grpc::server::{
    Bank, call,
    config::{Call, Limits},
    runtime::{run::Failure, state},
};
use sark_h1::server::{listener::bind, run::prepare};
use sark_h2::conn::{DataBlock, config};
use sark_h2::frame::numbers::ErrorCode;
use sark_h2::server::{
    self,
    app::{self, Fault},
    runtime::{self, app::App},
};
use sark_h2::stream::Key;

use crate::common::h2::server::CONFIG;
use crate::common::{
    route::body::tunnels::{ConnectDispatch, Duplex, Snapshot, State},
    server::{MAX_CONNECTIONS, Plan},
};

#[derive(Debug)]
pub enum Unexpected {
    Response,
    Diagnostic,
    Output,
    Drive,
    Construction(runtime::Build<state::Error>),
}

struct Construction<'a>(&'a Cell<Result<usize, Unexpected>>);

impl Construction<'_> {
    fn record(&self, cause: Unexpected) {
        if let Err(previous) = self.0.replace(Err(cause)) {
            self.0.set(Err(previous));
        }
    }
}

impl<'d> app::Response<exchange::Id<Id<'d, KeyTag<0>>, Key>> for Construction<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: Debug + ?Sized>(
        target: &mut Self::Target,
        _: exchange::Id<Id<'d, KeyTag<0>>, Key>,
        _: &E,
    ) {
        target.record(Unexpected::Response);
    }
}

impl<'d> app::Diagnostic<Failure, Id<'d, KeyTag<0>>> for Construction<'_> {
    fn diagnostic(&mut self, _: Id<'d, KeyTag<0>>, _: app::Error<Failure>) {
        self.record(Unexpected::Diagnostic);
    }
}

impl<'d> app::Response<Id<'d, KeyTag<0>>> for Construction<'_> {
    type Target = Self;

    fn target(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn response<E: Debug + ?Sized>(target: &mut Self::Target, _: Id<'d, KeyTag<0>>, _: &E) {
        target.record(Unexpected::Output);
    }
}

impl<'d> Fault<'d, wire::Identity, Failure, KeyTag<0>, runtime::Build<state::Error>>
    for Construction<'_>
{
    fn construction(&mut self, cause: runtime::Build<state::Error>) {
        if matches!(cause, runtime::Build::App(state::Error::Connections { capacity }) if capacity.get() == 1)
        {
            self.0.set(match self.0.replace(Ok(0)) {
                Ok(count) => Ok(count + 1),
                error @ Err(_) => error,
            });
        } else {
            self.record(Unexpected::Construction(cause));
        }
    }

    fn failed(&mut self, _: Id<'d, KeyTag<0>>, cause: app::Error<Failure>) -> ErrorCode {
        let code = ErrorCode::from(&cause);
        self.record(Unexpected::Drive);
        code
    }
}

pub struct OwnedRpc;

// SAFETY: the native issuer provides the original call vacancy and its ready entry;
// respond consumes that call's Input and returns its final Unary or Status initialized.
unsafe impl<'d> call::raw::Application<'d> for OwnedRpc {
    type Call = call::raw::State<'d, (), iter::Empty<[u8; 0]>>;

    unsafe fn begin_call<'id>(
        head: request::Head,
        limits: &Limits,
        call: region::Value<
            region::Identity<'id>,
            slot::Occupied<'_, schedule::Vacant<'_, Key, Self::Call, DataBlock, 7>>,
        >,
        ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        boundary: Boundary,
    ) {
        drop(head);
        // SAFETY: the vacancy and ready entry came from the same native issuer.
        unsafe { Self::Call::begin(call, (), limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: region::Value<region::Identity<'id>, slot::raw::Vacant<'_, Self::Call>>,
        mut ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        mut io: region::Value<region::Identity<'id>, &'_ mut state::raw::Io<'d>>,
        limits: &Limits,
    ) {
        let () = unsafe { Self::Call::route(&mut call) };
        let result = match unsafe { Self::Call::complete::<()>(&mut call, &mut ready, &mut io) } {
            Ok(()) => unsafe { Self::Call::unary(&mut call, &mut io, &[8u8, 1], limits) },
            Err(code) => Err(code),
        };
        if let Err(code) = result {
            // SAFETY: input is consumed; failed encoding owns no initialized output bytes.
            unsafe { Self::Call::status(&mut call, code) };
        }
    }
}

#[derive(Debug)]
pub enum Setup {
    Prepare(BranchError<prepare::Error, errors::Claim>),
    Bank(alloc::Error),
    Limits(server::ConfigError),
    Protocol(config::Error),
    Listener(creation::Error),
    App(bind::Error),
}

impl OwnedRpc {
    pub fn run<C: executor::Build>(
        context: C,
        listener: Listener,
    ) -> Result<
        (Snapshot, Result<usize, Unexpected>, Reports<1>),
        Error<(), Setup, (), ExecutionError, C::Shutdown>,
    > {
        let plan = Plan::new(listener.local_addr(), Duration::from_secs(2))
            .build()
            .gated_scoped();
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| Error::build(Setup::Prepare(cause)))?;
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let bank = Bank::try_new(NonZero::<u32>::MIN, Limits::default())
            .map_err(|cause| Error::build(Setup::Bank(cause)))?;
        let counters = Duplex::default();
        let state = State {
            counters: &counters,
            finish_output_on_input: false,
            hold_output_on_finish: false,
        };
        let failed = Cell::new(Ok(0));
        let native = context.try_build(layout).map_err(|cause| Error::Create {
            operation: (),
            cause,
        })?;
        let result = native.run(
            (),
            (),
            |(), _, session| {
                Token::scope(|brand| {
                    let protocol =
                        server::Plan::new(CONFIG, settings::Receive::fixed::<64, { 32 << 10 }>())
                            .map_err(|cause| Build(Setup::Limits(cause)))?;
                    let h2 = App::<KeyTag<0>, _, wire::Identity, _, _, (), OwnedRpc>::new(
                        &bank,
                        protocol,
                        Construction(&failed),
                    )
                    .map_err(|cause| Build(Setup::Protocol(cause)))?;
                    let (prepared, deadline) = plan
                        .prepare_in(wire::Identity, &clock, &mut session.driver())
                        .map_err(|cause| Build(Setup::Listener(cause)))?;
                    let binding = prepared.binding(session.driver().driver_ref());
                    let budget = Budget::new(Bound::new(4096), 0);
                    let h1 = ConnectDispatch::try_new(
                        brand,
                        &state,
                        Config::new(MAX_CONNECTIONS).with_budget(budget),
                        mode::Disabled,
                        binding,
                        deadline,
                        &clock,
                    )
                    .map_err(|cause| Build(Setup::App(cause)))?;
                    let app = h2.cleartext(h1, budget);
                    let mut watch = Watch::new();
                    let outcome = {
                        let (watch, wait) = watch.split();
                        let root = prepared
                            .build(app, watch, &mut session.driver())
                            .map_err(|cause| Build(Setup::Listener(cause)))?;
                        Session::run_for(session, root, Duration::from_secs(2), |app| {
                            app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                        })
                    };
                    watch.finish(outcome).map_err(Run)
                })
            },
            &mut reports,
        );
        Error::completed(result)?;
        Ok((counters.snapshot(), failed.into_inner(), reports))
    }
}

sark_fiber::define_cleartext_route! {
    PlainDispatch: () => {
        GET "/hello" => crate::common::route::glue::hello::gzip,
    }
}

impl OwnedRpc {
    pub fn run_plain<C: executor::Build>(
        context: C,
        listener: Listener,
    ) -> Result<Reports<1>, Error<(), Setup, (), ExecutionError, C::Shutdown>> {
        let plan = Plan::new(listener.local_addr(), Duration::from_secs(2))
            .build()
            .scoped::<true>();
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| Error::build(Setup::Prepare(cause)))?;
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let bank = Bank::try_new(NonZero::<u32>::MIN, Limits::default())
            .map_err(|cause| Error::build(Setup::Bank(cause)))?;
        let native = context.try_build(layout).map_err(|cause| Error::Create {
            operation: (),
            cause,
        })?;
        let result = native.run(
            (),
            (),
            |(), _, session| {
                let protocol =
                    server::Plan::new(CONFIG, settings::Receive::fixed::<64, { 32 << 10 }>())
                        .map_err(|cause| Build(Setup::Limits(cause)))?;
                let h2 = App::<KeyTag<0>, _, wire::Identity, _, _, (), OwnedRpc>::new(
                    &bank, protocol, Close,
                )
                .map_err(|cause| Build(Setup::Protocol(cause)))?;
                let (prepared, deadline) = plan
                    .prepare_in(wire::Identity, &clock, &mut session.driver())
                    .map_err(|cause| Build(Setup::Listener(cause)))?;
                let binding = prepared.binding(session.driver().driver_ref());
                let budget = Budget::new(Bound::new(4096), 0);
                let h1 = PlainDispatch::try_new(
                    &(),
                    Config::new(MAX_CONNECTIONS),
                    mode::Disabled,
                    binding,
                    deadline,
                    &clock,
                )
                .map_err(|cause| Build(Setup::App(cause)))?;
                let app = h2.cleartext(h1, budget);
                let mut watch = Watch::new();
                let outcome = {
                    let (watch, wait) = watch.split();
                    let root = prepared
                        .build(app, watch, &mut session.driver())
                        .map_err(|cause| Build(Setup::Listener(cause)))?;
                    Session::run_for(session, root, Duration::from_secs(2), |app| {
                        app.drive_until(wait).map(|exit| exit.map_continue(|_| ()))
                    })
                };
                watch.finish(outcome).map_err(Run)
            },
            &mut reports,
        );
        Error::completed(result)?;
        Ok(reports)
    }
}
