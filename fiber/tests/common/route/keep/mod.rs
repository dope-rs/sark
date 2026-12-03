use std::{convert::Infallible, ops::ControlFlow, time::Duration};

use dope::{
    core::{
        client::provider,
        driver::route::KeyTag,
        executor::{self, session::Session},
        io::socket::Listener,
        topology::lending,
    },
    manifold::{
        self,
        network::{
            listener::{self, conn},
            wire,
        },
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use sark_core::life;
use sark_fiber::{Config, Throughput, server::Build};
use sark_h1::server::{date, run};
use sark_http::payload::response::status;

use crate::common::{
    route::body::OwnedReply,
    server::{DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS},
};

pub static LARGE_STATIC_BODY: [u8; 32 * 1024] = [b's'; 32 * 1024];

#[sark_fiber::request]
pub struct BodyReq {
    #[raw_body]
    pub payload: Segments,
}

#[sark_fiber::response(raw)]
#[header_static("content-encoding", "identity")]
pub struct StaticReply {
    pub status: status::Code,
    pub body: &'static [u8],
}

#[sark_fiber::handler]
pub fn body<#[body] B>(req: BodyReq) -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: format!("body:{}", req.payload.len()).into_bytes(),
    }
}

#[sark_fiber::handler]
pub fn large() -> OwnedReply {
    OwnedReply {
        status: status::Code::OK,
        body: vec![b'x'; 32 * 1024],
    }
}

#[sark_fiber::handler]
pub fn large_static() -> StaticReply {
    StaticReply {
        status: status::Code::OK,
        body: &LARGE_STATIC_BODY,
    }
}

sark_fiber::define_route! {
    pub KeepAliveDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        GET "/large" => large,
        GET "/large-static" => large_static,
        POST "/body" => body,
        GET "/encoding" => request(query) encoding::plain,
        GET "/encoding-gzip" => request(query) encoding::optional,
        HEAD "/encoding-gzip" => request(query) encoding::optional,
        GET "/encoding-required" => request(query) encoding::required,
    }
}

impl KeepAliveDispatch {
    pub fn try_run<C, O>(
        plan: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
        context: C,
        listener: Listener,
        observer: O,
    ) -> Result<
        executor::Requested<C::Shutdown>,
        provider::Error<
            (
                O,
                run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
                date::Clock,
            ),
            Build<Infallible>,
            executor::Requested<C::Shutdown>,
            listener::ExecutionError,
            C::Shutdown,
        >,
    >
    where
        C: executor::Build,
        O: for<'d> life::Observer<conn::Id<'d, KeyTag<HTTP_LISTENER_ID>>, u64>,
    {
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| provider::Error::build(Build::Prepare(cause)))?;
        let exec = match context.try_build(layout) {
            Ok(exec) => exec,
            Err(cause) => {
                return Err(provider::Error::Create {
                    operation: (observer, plan, clock),
                    cause,
                });
            }
        };
        provider::Error::completed(exec.run(
            (),
            (observer, plan, clock),
            |(observer, plan, clock), _, session| {
                let (install, deadline) = plan.into_install(wire::Identity);
                let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                let prepared = install
                    .prepare(hash, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let binding = prepared.binding(session.driver().driver_ref());
                let app = Self::try_new(
                    &(),
                    Config::new(MAX_CONNECTIONS),
                    life::mode::Observed::new(observer),
                    binding,
                    deadline,
                    &clock,
                )
                .map_err(manifold::BuildError::Factory)
                .map_err(Build::Listener)
                .map_err(lending::Error::Build)?;
                let watch = listener::Watch::new();
                let listener = prepared
                    .build(app, &watch, &mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let date = Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(&mut session.driver())
                    .map_err(manifold::BuildError::Create)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                let root = run::Root::new(listener, &clock, date);
                let outcome = Session::run_for(session, root, Duration::from_secs(2), |app| {
                    app.run(()).map(ControlFlow::Continue)
                });
                watch.finish(outcome).map_err(lending::Error::Run)
            },
            &mut (),
        ))
    }
}

pub mod encoding;
pub mod events;
