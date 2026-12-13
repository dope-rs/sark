use dope_test::harness::Executor;
use std::{cell::Cell, convert::Infallible, fmt, io, marker::PhantomData, net, time::Duration};

use dope::core::driver::route::Identity;
use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors;
use dope::core::executor::session::OBSERVE;
use dope::core::io::socket::Listener;
use dope::core::topology::lending;
use dope::manifold;
use dope::manifold::network::listener::conn::Id;
use dope::manifold::network::{listener, wire};
use dope::manifold::timing;
use dope::runtime::{process, random::HashState};
use dope_test::reclaim;
use o3::base::{Either, cell::region::Seed};
use o3::buffer::{
    resident::bound,
    storage,
    write::{Sink, consume},
};
use o3::mem::Rejected;
use sark_core::{
    http::{
        field::{self, date::Omit},
        payload::response::{
            Encode, Encoded, Output, bounded,
            dispatch::{
                self,
                route::{Policy, PolicyOf},
            },
            encoded, exact,
            headers::Application,
            status::Code,
        },
    },
    request::Source,
};
use sark_core::{
    life::session::report::{Report, Scope},
    manifold::{Invoke, Route},
    route::Schema,
};
use sark_h2::server::{
    self, app,
    runtime::{self, app::App},
    service::Request,
};
use sark_h2::{conn, hpack::encode::fields};

use crate::common::headers::{TEXT, Text};

pub mod tls;

pub(crate) trait Select: Identity {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path>;
}

impl Select for KeyTag<0> {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path> {
        root.split().1.split().1.rank::<0>()
    }
}

impl Select for KeyTag<7> {
    fn select(root: Seed<'_, ((), ())>) -> Seed<'_, Self::Path> {
        let routes = root.split().1;
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        let (routes, _) = routes.split();
        routes.split().1.rank::<7>()
    }
}

pub(crate) fn try_serve<R, const ROUTE: u8>(
    plan: runtime::Plan<KeyTag<ROUTE>>,
    route: R,
    context: process::Shutdown<'_>,
    listener: Listener,
) -> Result<(), errors::Claim>
where
    KeyTag<ROUTE>: Select,
    R: for<'d> app::Spec<
            'd,
            KeyTag<ROUTE>,
            Config = server::Config,
            Build: fmt::Debug,
            Due: From<Infallible>,
        >,
{
    try_report(plan, route, (), context, listener)
}

pub(crate) fn try_report<R, const ROUTE: u8>(
    plan: runtime::Plan<KeyTag<ROUTE>>,
    route: R,
    fault: impl for<'d> Report<
        Id<'d, KeyTag<ROUTE>>,
        crate::common::Key,
        conn::Error,
        Sink = Infallible,
    >,
    context: process::Shutdown<'_>,
    listener: Listener,
) -> Result<(), errors::Claim>
where
    KeyTag<ROUTE>: Select,
    R: for<'d> app::Spec<
            'd,
            KeyTag<ROUTE>,
            Config = server::Config,
            Build: fmt::Debug,
            Due: From<Infallible>,
        >,
{
    let plan = plan.with_bound(listener);
    let layout =
        Needs::from_tree(&plan)?.apply_to(settings::Config::for_profile::<timing::Throughput>())?;
    let mut reports = reclaim::Reports::<1>::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let native = Executor(context, layout).try_run(&mut reports, |session, domains, root| {
        let (install, protocol) = plan.into_install(wire::Identity);
        let app = App::try_sync(route, protocol, fault)
            .map_err(manifold::BuildError::Factory)
            .map_err(lending::Error::Build)?;
        let hash = HashState::new(session.driver(), listener::Domain::for_listener(ROUTE));
        let prepared = install
            .prepare(hash, session.driver(), KeyTag::<ROUTE>::select(root))
            .map_err(manifold::BuildError::Create)
            .map_err(lending::Error::Build)?;
        let mut watch = listener::Watch::new();
        let result = {
            let (watch, wait) = watch.split();
            let native = prepared
                .build(app, watch, session.driver(), domains)
                .map_err(manifold::BuildError::Create)
                .map_err(lending::Error::Build)?;
            OBSERVE.run(session, native, Duration::from_secs(2), |app| {
                app.drive_until((), wait)
                    .map(|exit| exit.map_continue(|_| ()))
            })
        };
        watch.finish(result).map_err(lending::Error::Run)
    });
    assert!(matches!(&native, Ok(Ok((Ok(()), None)))), "{native:?}");
    reports.assert_empty();
    Ok(())
}

pub trait Connect {
    fn try_connect(self, timeout: Duration) -> io::Result<net::TcpStream>;
}

impl Connect for net::SocketAddr {
    fn try_connect(self, timeout: Duration) -> io::Result<net::TcpStream> {
        let socket = net::TcpStream::connect(self)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(timeout))?;
        Ok(socket)
    }
}

pub const PAYLOAD: [u8; 256] = [b'y'; 256];
pub const TINY: &[u8] = b"abcd";

#[derive(Default)]
pub struct Attempts {
    pub heads: Cell<usize>,
    pub limits: Cell<usize>,
    pub writes: Cell<usize>,
    pub rejected: Cell<bool>,
    pub early: Cell<bool>,
    pub drops: Cell<usize>,
    pub short: Cell<Option<consume::Error>>,
    pub build: Cell<Option<consume::Error>>,
}

pub struct Reply<'a> {
    attempts: &'a Attempts,
    path: Option<&'a [u8]>,
    bytes: &'a [u8],
}

impl PolicyOf for &Attempts {
    type Stamp = Omit;
    const POLICY: Policy = Policy::PLAIN;
}

impl Route<Self> for &Attempts {
    type Request = Request;
    type Kind = dispatch::Sync;
    type Stream<'d> = dispatch::Never;
    type Bound<'d> = bound::Max<bound::Unbounded, bound::Unbounded>;
}

impl<'d, B> Invoke<'d, Self, B, Infallible> for &Attempts {
    type Response<'req>
        =
        Either<Output<Self, Reply<'req>, Encoded<true>>, Output<Self, Reply<'req>, Encoded<false>>>
    where
        'd: 'req,
        Self: 'req;

    fn invoke<'req, 'state, O: Source + 'req>(
        request: <Request as Schema>::View<'req, 'd, O, B>,
        state: &'state Self,
    ) -> Self::Response<'req>
    where
        'state: 'req,
        'd: 'req,
    {
        let path = request.path();
        let reply = Reply {
            attempts: state,
            path,
            bytes: if matches!(path, Some(b"/tiny")) {
                TINY
            } else {
                &PAYLOAD
            },
        };
        match path {
            Some(b"/bounded" | b"/empty") => Either::Right(Output::new(Code::OK, *state, reply)),
            Some(b"/early") => Either::Left(Output::new(Code::EARLY_HINTS, *state, reply)),
            _ => Either::Left(Output::new(Code::OK, *state, reply)),
        }
    }
}

impl field::Source<Application> for Attempts {
    const SECTION_SIZE: Option<usize> =
        <PhantomData<Text> as field::Source<Application>>::SECTION_SIZE;

    fn emit<'f, Out: field::Sink<'f, Application>>(&'f self, out: Out) -> Result<Out, Out::Error> {
        self.heads.set(self.heads.get() + 1);
        out.entry(TEXT)
    }
}

impl bounded::Body for Reply<'_> {
    fn prepare(self) -> impl encoded::Prepared {
        self
    }
}

impl exact::TryBody for Reply<'_> {
    fn try_prepare(self) -> Result<impl encoded::Prepared, Rejected<Self, exact::Overflow>> {
        Ok(self)
    }
}

impl encoded::Prepared for Reply<'_> {
    fn limit(&self) -> usize {
        self.attempts.limits.set(self.attempts.limits.get() + 1);
        self.bytes.len()
    }

    fn into_parts(self) -> (usize, impl Encode) {
        (self.bytes.len(), self)
    }
}

impl Encode for Reply<'_> {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        let calls = self.attempts;
        let prior = calls.drops.get();
        assert_eq!(calls.limits.get(), prior + 1);
        let direct = !matches!(self.path, Some(b"/fallback"));
        assert_eq!(calls.heads.get(), prior + usize::from(direct));
        calls.writes.set(calls.writes.get() + 1);
        match self.path {
            Some(b"/bounded") => out.write_slice(TINY),
            Some(b"/empty") => Ok(()),
            Some(b"/short") => out.write_slice(b"x"),
            Some(b"/build") => out.write_pair(b"x", self.bytes),
            _ => out.write_slice(self.bytes),
        }
    }
}

impl Drop for Reply<'_> {
    fn drop(&mut self) {
        self.attempts.drops.set(self.attempts.drops.get() + 1);
    }
}

impl<C: Copy> Report<C, crate::common::Key, conn::Error> for &Attempts {
    type Sink = Infallible;

    fn sink(&mut self) -> Option<&mut Infallible> {
        None
    }

    fn protocol(&mut self, scope: Scope<C, crate::common::Key>, cause: &conn::Error) {
        if let Scope::Exchange(call) = scope {
            let fresh = match (call.stream().id().into_u32(), cause) {
                (1, conn::Error::Build(storage::BuildError::Length(error))) => {
                    self.short.replace(Some(*error)).is_none()
                }
                (3, conn::Error::Build(storage::BuildError::Build(error))) => {
                    self.build.replace(Some(*error)).is_none()
                }
                (17, conn::Error::HeaderEncode(fields::Error::List { limit: 48, .. })) => {
                    !self.rejected.replace(true)
                }
                (21, conn::Error::Informational(Code::EARLY_HINTS)) => !self.early.replace(true),
                _ => false,
            };
            assert!(fresh, "unexpected response error {cause:?}");
        }
    }
}
