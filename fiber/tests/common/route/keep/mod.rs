use std::{cell::Cell, time::Duration};

use dope::{
    core::{
        BranchError,
        driver::{route::KeyTag, settings::errors::Claim},
        io::socket::Listener,
    },
    manifold::{network::listener::{self as native, conn}, timing::interval::Interval},
    core::executor::{self, session}, runtime::random::HashState,
};
use sark_core::life;
use sark_fiber::{
    Config,
    dope::manifold::network::{wire, wire::domain},
};
use sark_h1::server::run::prepare;
use sark_http::payload::response::status;

use crate::common::{route::body::OwnedReply, server};

pub static LARGE_STATIC_BODY: [u8; 32 * 1024] = [b's'; 32 * 1024];

#[sark_fiber::request]
pub struct BodyReq {
    #[raw_body]
    pub payload: owned::Segments,
}

#[sark_fiber::response(raw)]
#[header_static("content-encoding", "identity")]
pub struct StaticReply {
    pub status: status::Code,
    pub body: &'static [u8],
}

#[sark_fiber::handler]
pub fn body(req: BodyReq) -> OwnedReply {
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

pub fn record(
    terminal: fn(&dyn std::fmt::Debug) -> !,
    client: impl FnOnce(std::net::SocketAddr),
) -> Vec<&'static str> {
    let (pair, plan) = server::Plan::isolated();
    let mut events = Vec::new();
    pair.run(
        |context, listener| {
            let audits = Cell::new(None);
            try_run(
                plan,
                context,
                listener,
                events::Log(Cell::from_mut(&mut events), &audits),
                &audits,
                terminal,
            )
        },
        client,
    )
    .expect("observed H1 server");
    events
}

pub fn try_run(
    plan: server::Http1Plan,
    context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    listener: Listener,
    observer: impl for<'d> life::Observer<conn::Id<'d, KeyTag<{ server::HTTP_LISTENER_ID }>>, u64>,
    audits: &Cell<Option<life::audit::Snapshot>>,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> Result<(), BranchError<prepare::Error, Claim>> {
    let mut reports = server::Plan::try_reports(&plan).map_err(BranchError::Second)?;
    let (plan, clock, layout) = plan.with_bound(listener).prepare()?;
    let mut complete = session::Completion::new();
    let mut attempt = dope::core::driver::life::creation::Attempt::new();
    let generation = match context.try_build(&mut attempt, layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver creation", cause.kind())),
    };
    let mut teardown = dope::core::driver::life::domain::Teardown::default();
    let result = executor::enter(
        generation, &mut teardown, (),
        dope_test::scope::Run::new(|_, mut session| {
            let (install, deadline) = plan.into_install(domain::Local::new(wire::Identity));
            let hash = HashState::new(&session.driver(), native::Domain::for_listener(0));
            let prepared = install.prepare(hash, &mut session.driver()).expect("listener preparation");
            let binding = prepared.binding(session.driver().driver_ref());
            let app = KeepAliveDispatch::try_with_observer(
                &(), Config::new(server::MAX_CONNECTIONS), observer,
                binding, deadline, &clock,
            ).expect("observed app");
            let watch = native::Watch::new();
            let listener = prepared.build(app, &watch, &mut session.driver()).expect("listener build");
            let date = Interval::<KeyTag<{ server::DATE_UPDATER_ID }>>::every_second(&mut session.driver()).expect("Date interval");
            let root = sark_h1::server::run::Root::new(listener, &clock, date);
            let outcome = session.with_quiesce(&mut complete, root, Duration::from_secs(2), |app| app.run());
            match &outcome {
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => terminal(&("drive", cause)),
                Err(cause) => terminal(&("session", cause.cause())),
            }
            drop(outcome);
            assert!(watch.error().is_none(), "listener accept");
        }),
        &mut reports,
    );
    result.as_ref().map_err(|error| error.cause()).expect("driver retirement");
    assert_eq!(audits.get(), None);
    server::reclaimed(&reports);
    Ok(())
}

pub mod events;
pub mod encoding;
