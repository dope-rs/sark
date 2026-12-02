use std::{
    cell::Cell, convert::Infallible, io::Read as _, iter, net::TcpStream, num::NonZero,
    ops::ControlFlow, time::Duration,
};

use dope::core::driver::route::KeyTag;
use dope::core::driver::settings;
use dope::core::executor;
use dope::core::io::socket::Listener;
use dope::manifold::app::receive::limits::Budget;
use dope::manifold::network::{listener as native, wire};
use o3::buffer::{hold::limits::Bound, storage::inline};
use o3::base::cell::region::Token;
use sark_core::manifold::stream::Boundary;
use sark_fiber::Config;
use sark_grpc::server::{Bank, call, config::Limits, runtime::state::Error};
use sark_grpc::{Code, Status, metadata::Metadata, protocol::request};
use sark_h2::server::{app, runtime};
use sark_h2::{
    ClientRole,
    conn::{event::Event, machine::Connection},
};

use super::peer;
use crate::common::{
    route::body::tunnels::{ConnectDispatch, Duplex, Snapshot, State},
    server::{self},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unexpected {
    Response,
    Diagnostic,
    Output,
    Drive,
}

struct Construction<'a>(&'a Cell<Result<usize, Unexpected>>);

impl<'d> sark_h2::server::app::Response<native::conn::Id<'d, KeyTag<0>>> for Construction<'_> {
    fn response(
        &mut self,
        _: native::conn::Id<'d, KeyTag<0>>,
        _: sark_h2::stream::Key,
        _: &dyn std::fmt::Debug,
    ) {
        self.0.set(self.0.get().and(Err(Unexpected::Response)));
    }
}

impl<'d>
    sark_h2::server::app::Diagnostic<
        sark_grpc::server::runtime::run::Failure,
        native::conn::Id<'d, KeyTag<0>>,
    > for Construction<'_>
{
    fn diagnostic(
        &mut self,
        _: native::conn::Id<'d, KeyTag<0>>,
        _: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) {
        self.0.set(self.0.get().and(Err(Unexpected::Diagnostic)));
    }
}

impl<'d>
    runtime::app::Fault<
        'd,
        wire::Identity,
        sark_grpc::server::runtime::run::Failure,
        KeyTag<0>,
        runtime::Build<Error>,
    > for Construction<'_>
{
    fn open<'w>(&mut self, cause: wire::open::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        cause.eliminate()
    }

    fn wire<'w>(
        &mut self,
        _: native::conn::Id<'d, KeyTag<0>>,
        cause: wire::terminal::Error<'w, wire::Identity>,
    ) where
        'd: 'w,
    {
        cause.eliminate()
    }

    fn construction(&mut self, cause: runtime::Build<Error>) {
        assert!(
            matches!(cause, runtime::Build::App(Error::Connections { capacity }) if capacity.get() == 1)
        );
        self.0.set(match self.0.get() {
            Ok(count) => Ok(count + 1),
            error @ Err(_) => error,
        });
    }

    fn output(&mut self, _: native::conn::Id<'d, KeyTag<0>>, _: runtime::output::Failure) {
        self.0.set(self.0.get().and(Err(Unexpected::Output)));
    }

    fn failed(
        &mut self,
        _: native::conn::Id<'d, KeyTag<0>>,
        cause: sark_h2::server::app::Error<sark_grpc::server::runtime::run::Failure>,
    ) -> sark_h2::frame::numbers::ErrorCode {
        let code = sark_h2::frame::numbers::ErrorCode::from(&cause);
        self.0.set(self.0.get().and(Err(Unexpected::Drive)));
        code
    }
}

struct OwnedRpc;

pub fn check_owned_reply<'d>(
    client: &mut Connection<'d, ClientRole>,
    socket: &mut TcpStream,
) -> Result<(), Event<'d, ClientRole>> {
    let metadata = Metadata::new();
    let fields = request::Fields::new(super::tls::UNARY, Some(b"localhost"), &metadata)
        .expect("gRPC fields");
    let rpc = client
        .streams()
        .headers()
        .request(fields, Boundary::More)
        .expect("RPC");
    let sent = client
        .streams()
        .try_send(rpc, &[0; 5], Boundary::End)
        .expect("message");
    assert!(matches!(sent, ControlFlow::Continue(5)));
    peer::flush(client, socket).expect("request");
    let mut body = Vec::new();
    let mut status = None;
    let mut input = [0; 4096];
    while status.is_none() {
        let read = socket.read(&mut input).expect("gRPC response");
        assert_ne!(read, 0);
        client.ingress().ingest(&input[..read]).expect("H2 ingress");
        while let Some(event) = client.ingress().poll_event() {
            match event {
                Event::Head {
                    stream_id, head, ..
                } => {
                    assert_eq!(stream_id.id(), rpc);
                    assert_eq!(head.fields().get(b":status"), Some(b"200".as_slice()));
                }
                Event::Trailers {
                    stream_id,
                    head,
                    boundary,
                } => {
                    assert_eq!(stream_id.id(), rpc);
                    assert_eq!(boundary, Boundary::End);
                    let code = Status::from_fields(head.fields()).expect("status").code();
                    assert!(status.replace(code).is_none());
                }
                Event::Data {
                    stream_id,
                    mut data,
                    ..
                } => {
                    assert_eq!(stream_id.id(), rpc);
                    while !data.is_empty() {
                        let mut bytes: inline::Bytes = inline::Bytes::new();
                        data.copy_prefix(&mut bytes);
                        body.extend_from_slice(bytes.as_ref());
                    }
                }
                Event::PrefaceComplete | Event::SettingsApplied | Event::SettingsAck => {}
                event => return Err(event),
            }
        }
        peer::flush(client, socket).expect("acknowledgments");
    }
    assert_eq!(status, Some(Code::Ok));
    assert_eq!(body, [0, 0, 0, 0, 2, 8, 1]);
    Ok(())
}

// SAFETY: the native issuer provides the original call vacancy and its ready entry;
// respond consumes that call's Input and returns its final Unary or Status initialized.
unsafe impl<'d> app::Application<'d> for OwnedRpc {
    type Call = call::State<'d, (), iter::Empty<[u8; 0]>>;
    type CallIo = sark_grpc::server::runtime::state::Io<'d>;
    type CallIndex = sark_grpc::server::config::Call;
    type CallHead = request::Head;
    type CallLimits = Limits;

    unsafe fn begin_call<'id>(
        head: Self::CallHead,
        limits: &Self::CallLimits,
        call: app::Begin<'id, '_, '_, Self::Call>,
        ready: app::Ready<'id, '_, Self::CallIndex>,
        boundary: Boundary,
    ) {
        drop(head);
        // SAFETY: the vacancy and ready entry came from the same native issuer.
        unsafe { call::raw::input(call, (), limits.bytes(), boundary, ready) };
    }

    unsafe fn respond_call<'id>(
        mut call: app::Slot<'id, '_, Self::Call>,
        mut ready: app::Ready<'id, '_, Self::CallIndex>,
        mut io: app::Io<'id, '_, Self::CallIo>,
        limits: &Self::CallLimits,
    ) {
        let () = unsafe { call::raw::route(&mut call) };
        let result =
            match unsafe { call::raw::complete::<(), _, _, _>(&mut call, &mut ready, &mut io) } {
                Ok(()) => unsafe { call::raw::unary(&mut call, &mut io, &[8u8, 1], limits) },
                Err(code) => Err(code),
            };
        if let Err(code) = result {
            // Input is consumed; failed encoding owns no initialized output bytes.
            unsafe { call::raw::status(&mut call, code) };
        }
    }
}

pub fn run(
    context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    listener: Listener,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) -> Result<(Snapshot, usize), Unexpected> {
    let plan = server::Plan::new(listener.local_addr(), Duration::from_secs(2))
        .build()
        .gated_scoped();
    let mut reports = server::Plan::try_reports(&plan).expect("claims");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let bank = Bank::try_new(NonZero::new(1).expect("one connection"), Limits::default())
        .expect("gRPC bank");
    let counters = Duplex::default();
    let state = State {
        counters: &counters,
        finish_output_on_input: false,
        hold_output_on_finish: false,
    };
    let failed = Cell::new(Ok(0));
    let generation = match context.try_build(layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver creation", cause.kind())),
    };
    let result = generation.run(
        (),
        (),
        |(), _, session| {
            Token::scope(|brand| {
                let protocol = sark_h2::server::Plan::new(
                    super::server::CONFIG,
                    settings::Receive::fixed::<64, { 32 << 10 }>(),
                )
                .expect("H2 limits");
                let h2 = runtime::app::App::<
                    KeyTag<0>,
                    _,
                    wire::Identity,
                    _,
                    o3::buffer::segments::raw::Data<'_, (), Infallible>,
                    (),
                    OwnedRpc,
                >::new(&bank, protocol, Construction(&failed))
                .expect("H2 app");
                let (prepared, deadline) = plan
                    .prepare_in(wire::Identity, &clock, &mut session.driver())
                    .expect("listener and Date preparation");
                let binding = prepared.binding(session.driver().driver_ref());
                let budget = Budget::new(Bound::new(4096), 0);
                let h1 = ConnectDispatch::try_new(
                    brand,
                    &state,
                    Config::new(server::MAX_CONNECTIONS).with_budget(budget),
                    sark_core::life::mode::Disabled,
                    binding,
                    deadline,
                    &clock,
                )
                .expect("HTTP app");
                let app = h2.cleartext(h1, budget);
                let mut watch = native::Watch::new();
                let outcome = {
                    let (watch, wait) = watch.split();
                    let root = prepared
                        .build(app, watch, &mut session.driver())
                        .expect("combined listener");
                    session.with_quiesce(root, Duration::from_secs(2), |app| app.drive_until(wait))
                };
                let outcome = watch.finish(outcome);
                match &outcome {
                    Ok(Ok(_)) => {}
                    Ok(Err(cause)) => terminal(&("drive", cause)),
                    Err(cause) => terminal(&("session", cause.cause())),
                }
                drop(outcome);
                assert!(watch.error().is_none(), "listener accept");
            })
        },
        &mut reports,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    assert!(
        reports.events().expect("retirement").is_empty(),
        "{reports:?}"
    );
    Ok((counters.snapshot(), failed.get()?))
}

sark_fiber::define_cleartext_route! {
    PlainDispatch: () => {
        GET "/hello" => crate::common::route::glue::hello::gzip,
    }
}

pub fn run_plain(
    context: impl executor::Build<Shutdown: executor::Startup<Error: std::fmt::Debug>>,
    listener: Listener,
    terminal: fn(&dyn std::fmt::Debug) -> !,
) {
    let plan = server::Plan::new(listener.local_addr(), Duration::from_secs(2))
        .build()
        .scoped::<true>();
    let mut reports = server::Plan::try_reports(&plan).expect("claims");
    let (plan, clock, layout) = plan.with_bound(listener).prepare().expect("resources");
    let bank = Bank::try_new(NonZero::new(1).expect("one connection"), Limits::default())
        .expect("gRPC bank");
    let generation = match context.try_build(layout) {
        Ok(generation) => generation,
        Err(cause) => terminal(&("driver creation", cause.kind())),
    };
    let result = generation.run(
        (),
        (),
        |(), _, session| {
            let protocol = sark_h2::server::Plan::new(
                super::server::CONFIG,
                settings::Receive::fixed::<64, { 32 << 10 }>(),
            )
            .expect("H2 limits");
            let h2 = runtime::app::App::<
                KeyTag<0>,
                _,
                wire::Identity,
                _,
                o3::buffer::segments::raw::Data<'_, (), Infallible>,
                (),
                OwnedRpc,
            >::new(&bank, protocol, native::handler::failures::Close)
            .expect("H2 app");
            let (prepared, deadline) = plan
                .prepare_in(wire::Identity, &clock, &mut session.driver())
                .expect("listener and Date preparation");
            let binding = prepared.binding(session.driver().driver_ref());
            let budget = Budget::new(Bound::new(4096), 0);
            let h1 = PlainDispatch::try_new(
                &(),
                Config::new(server::MAX_CONNECTIONS),
                sark_core::life::mode::Disabled,
                binding,
                deadline,
                &clock,
            )
            .expect("HTTP app");
            let app = h2.cleartext(h1, budget);
            let mut watch = native::Watch::new();
            let outcome = {
                let (watch, wait) = watch.split();
                let root = prepared
                    .build(app, watch, &mut session.driver())
                    .expect("combined listener");
                session.with_quiesce(root, Duration::from_secs(2), |app| app.drive_until(wait))
            };
            let outcome = watch.finish(outcome);
            match &outcome {
                Ok(Ok(_)) => {}
                Ok(Err(cause)) => terminal(&("drive", cause)),
                Err(cause) => terminal(&("session", cause.cause())),
            }
            drop(outcome);
            assert!(watch.error().is_none(), "listener accept");
        },
        &mut reports,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    assert!(
        reports.events().expect("retirement").is_empty(),
        "{reports:?}"
    );
}
