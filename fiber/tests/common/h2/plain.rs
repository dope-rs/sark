use std::{cell::Cell, fmt::Debug, iter, mem::MaybeUninit, num::NonZero, time::Duration};

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings::{self, errors};
use dope::core::executor::{self, session::OBSERVE};
use dope::core::io::socket::Listener;
use dope::core::topology::lending::Error::{Build, Run};
use dope::core::{BranchError, client::provider};
use dope::manifold::app::creation;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::{
    listener::{Watch, conn::Id},
    wire::{self, open, terminal},
};
use dope_test::reclaim::Reports;
use o3::alloc;
use o3::base::cell::region::{self, Token};
use o3::buffer::hold::limits::Bound;
use o3::depot::index::set;
use sark_core::life::{
    mode,
    session::report::{Event, On, Scope, Sink},
};
use sark_fiber::Config;
use sark_grpc::server::{
    Bank, call,
    config::{Call, Limits},
    runtime::state,
};
use sark_grpc::{Code, protocol::request};
use sark_h1::server::{listener::bind, run::prepare};
use sark_h2::conn::{self, config};
use sark_h2::server::{
    self,
    app::link,
    runtime::{self, app::App},
};
use sark_h2::stream::Key;

use crate::common::h2::server::CONFIG;
use crate::common::{
    route::body::tunnels::{ConnectDispatch, State},
    server::{MAX_CONNECTIONS, Plan},
};

#[derive(Debug)]
pub enum Unexpected {
    Response,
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

impl<'d> Sink<Id<'d, KeyTag<0>>, Key, conn::Error> for Construction<'_> {
    fn report<A: Debug + ?Sized>(
        &mut self,
        event: Event<'_, Id<'d, KeyTag<0>>, Key, conn::Error, A>,
    ) {
        match event {
            Event::Failure(Scope::Exchange(_), _) => self.record(Unexpected::Response),
            Event::Failure(..) => self.record(Unexpected::Drive),
            Event::Closed(_, close) => assert!(close.owners.is_empty(), "{close:?}"),
        }
    }
}

impl<'d> link::Wire<'d, wire::Identity, KeyTag<0>, runtime::Build<state::Error>>
    for Construction<'_>
{
    fn open<'w>(&mut self, cause: open::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.cause() {}
    }

    fn wire<'w>(&mut self, _: Id<'d, KeyTag<0>>, cause: terminal::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.causes().0 {}
    }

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
}

pub struct OwnedRpc;

// SAFETY: respond consumes the original Input and initializes Unary or Status in that row.
unsafe impl<'d> call::raw::Application<'d> for OwnedRpc {
    type Producer = iter::Empty<[u8; 0]>;
    type Trailers = ();

    fn route(_: request::Head) -> Result<Self, Code> {
        Ok(Self)
    }

    unsafe fn respond_call<'id>(
        mut call: call::raw::Reply<'id, '_, 'd, Self>,
        mut ready: region::Value<
            region::Identity<'id>,
            set::Entry<&'_ set::State<Call, usize, 3>, Call, usize, 3>,
        >,
        mut io: region::Value<region::Identity<'id>, &'_ mut state::raw::Io<'d>>,
        limits: &Limits,
    ) {
        unsafe { call.route() };
        let result = match unsafe { call.complete::<()>(&mut ready, &mut io) } {
            Ok(()) => {
                let reply = b"\x08\x01\x12\x14abcdefghijklmnopqrst";
                unsafe { call.unary(&mut io, reply, limits) }
            }
            Err(code) => Err(code),
        };
        if let Err(code) = result {
            // SAFETY: input is consumed; failed encoding owns no initialized output bytes.
            unsafe { call.status(code) };
        }
    }
}

#[derive(Debug)]
pub enum Setup {
    Limits(server::ConfigError),
    Protocol(config::Error),
    Listener(creation::Error),
    App(bind::Error),
}

#[derive(Debug)]
pub enum Error {
    Prepare(BranchError<prepare::Error, errors::Claim>),
    Bank(alloc::Error),
    Native(String),
}

sark_fiber::define_cleartext_route! {
    PlainDispatch: () => {
        GET "/hello" => crate::common::route::glue::hello::gzip,
    }
}

impl OwnedRpc {
    pub fn try_run<C: executor::Build>(
        context: C,
        listener: Listener,
        observed: Option<(&State<'_>, &Cell<Result<usize, Unexpected>>)>,
    ) -> Result<Reports<1>, Error>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        let plan = Plan::new(listener.local_addr(), Duration::from_secs(2))
            .build()
            .gated_scoped();
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(Error::Prepare)?;
        let mut reports = Plan::reports(layout);
        let bank =
            Bank::<Self>::try_new(NonZero::<u32>::MIN, Limits::default()).map_err(Error::Bank)?;
        let mut place = Default::default();
        let native = context
            .try_build(layout, &mut place)
            .map_err(|error| Error::Native(format!("driver: {:?}", error.kind())))?;
        let result = native.run(
            (),
            (),
            |(), _, session, domains, root| {
                let seed = root.split().1.split().1.rank::<0>();
                Token::scope(|brand| {
                    let protocol =
                        server::Plan::new(CONFIG, settings::Receive::fixed::<64, { 32 << 10 }>())
                            .map_err(|cause| Build(Setup::Limits(cause)))?;
                    let budget = Budget::new(Bound::new(4096), 0);
                    let mut watch = Watch::new();
                    let (guard, wait) = watch.split();
                    let outcome = if let Some((state, failed)) = observed {
                        let h2 = App::plain(&bank, protocol, On(Construction(failed)))
                            .map_err(|cause| Build(Setup::Protocol(cause)))?;
                        let (prepared, deadline) = plan
                            .prepare_in(wire::Identity, &clock, session.driver(), seed)
                            .map_err(|cause| Build(Setup::Listener(cause)))?;
                        let h1 = ConnectDispatch::try_new(
                            brand,
                            state,
                            Config::new(MAX_CONNECTIONS).with_budget(budget),
                            mode::Disabled(()),
                            prepared.binding(session.driver().driver_ref()),
                            deadline,
                            &clock,
                        )
                        .map_err(|cause| Build(Setup::App(cause)))?;
                        let root = prepared
                            .build(h2.cleartext(h1, budget), guard, session.driver(), domains)
                            .map_err(|cause| Build(Setup::Listener(cause)))?;
                        OBSERVE.run(session, root, Duration::from_secs(2), |app| {
                            app.drive_until((), wait)
                                .map(|exit| exit.map_continue(|_| ()))
                        })
                    } else {
                        let h2 = App::plain(&bank, protocol, ())
                            .map_err(|cause| Build(Setup::Protocol(cause)))?;
                        let (prepared, deadline) = plan
                            .prepare_in(wire::Identity, &clock, session.driver(), seed)
                            .map_err(|cause| Build(Setup::Listener(cause)))?;
                        let h1 = PlainDispatch::try_new(
                            &(),
                            Config::new(MAX_CONNECTIONS),
                            mode::Disabled(()),
                            prepared.binding(session.driver().driver_ref()),
                            deadline,
                            &clock,
                        )
                        .map_err(|cause| Build(Setup::App(cause)))?;
                        let root = prepared
                            .build(h2.cleartext(h1, budget), guard, session.driver(), domains)
                            .map_err(|cause| Build(Setup::Listener(cause)))?;
                        OBSERVE.run(session, root, Duration::from_secs(2), |app| {
                            app.drive_until((), wait)
                                .map(|exit| exit.map_continue(|_| ()))
                        })
                    };
                    watch.finish(outcome).map_err(Run)
                })
            },
            &mut reports,
        );
        provider::Failure::resolve(result, &mut MaybeUninit::uninit())
            .map_err(Plan::failure)
            .map_err(Error::Native)?;
        Ok(reports)
    }
}
