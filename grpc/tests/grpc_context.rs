pub mod common;

use sark_grpc::server::{Bank, runtime::run::Application};

use common::grpc::settings::Error as ServeError;

use std::{cell::Cell, rc::Rc};

use common::grpc::{
        call::{contexts::*, egress::reply::Reply},
        settings::Settings,
};
use dope_test::harness::{
    server::Pair,
    signals::{Gate, Progress as _},
};
use sark_core::manifold::stream::Section;
use sark_grpc::{
    Code,
    server::{
        config::Limits,
    },
};

#[test]
fn empty_unary_status() {
    let pair = Pair::bind().expect("empty unary server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(NoMessage, &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(retired.is_empty(), "unexpected retirement: {retired:?}");
            Ok::<_, ServeError>(())
        },
        |address| {
            let reply = Reply::try_exchange(address, b"/test/empty", &[b"request"], true)
                .expect("empty unary response");
            assert_eq!(
                reply.status().expect("response status").code(),
                Code::Internal
            );
            assert!(reply.messages.is_empty());
            let [(Section::Initial, initial), (Section::Trailing, trailing)] =
                reply.headers.as_slice()
            else {
                panic!("metadata");
            };
            assert_eq!(initial.get(b"x-initial"), Some(b"kept".as_slice()));
            assert_eq!(trailing.get(b"x-trailing"), Some(b"kept".as_slice()));
        },
    )
    .expect("empty unary status");
}

#[test]
fn owned_state() {
    let pair = Pair::bind().expect("context server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let observed = Rc::new(Cell::new(None));
            let state = Echo(Owner {
                calls: 0,
                report: Rc::clone(&observed),
            });
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(state, &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(observed.take(), Some(1));
            Ok::<_, ServeError>(())
        },
        |address| {
            let reply = Reply::try_exchange(address, b"/use.case/echo", &[b"proof"], true)
                .expect("context request");
            assert_eq!(reply.status().expect("response status").code(), Code::Ok);
            assert_eq!(reply.messages, [b"proof".to_vec()]);
        },
    )
    .expect("owned context");
}

#[test]
fn owned_stream() {
    let pair = Pair::bind().expect("stream context server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let observed = Rc::new(Cell::new(None));
            let state = First(Owner {
                calls: 0,
                report: Rc::clone(&observed),
            });
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(state, &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(observed.take(), Some(1));
            Ok::<_, ServeError>(())
        },
        |address| {
            let reply = Reply::try_exchange(address, b"/use.case/stream", &[b"one", b"two"], true)
                .expect("stream context request");
            assert_eq!(reply.status().expect("response status").code(), Code::Ok);
            assert_eq!(reply.messages, [b"one".to_vec()]);
        },
    )
    .expect("owned stream context");
}

#[test]
fn lazy_decode() {
    let pair = Pair::bind().expect("lazy decode server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let events = Gate::new();
            let decoded = events.clone();
            let mut sizes = Cell::new(Vec::new());
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(FirstOnly(&sizes, Count { decoded }), &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(events.hits(), 1);
            assert_eq!(sizes.get_mut().as_slice(), &[(0, Some(2))]);
            Ok::<_, ServeError>(())
        },
        |address| {
            let reply = Reply::try_exchange(address, b"/use.case/lazy", &[b"one", b"two"], true)
                .expect("lazy request");
            assert_eq!(reply.status().expect("response status").code(), Code::Ok);
            assert_eq!(reply.messages, [b"one".to_vec()]);
        },
    )
    .expect("lazy decode");
}

#[test]
fn decode_error() {
    let pair = Pair::bind().expect("decode error server");
    let settings = Settings::new(pair.addr(), Limits::default());
    pair.run(
        move |context, listener| {
            let events = Gate::new();
            let decoded = events.clone();
            let bank = Bank::try_new(settings.connections.count(), settings.limits)
                .map_err(ServeError::Bank)?;
            let retired = settings.try_serve_on(
                Application::new(All(Count { decoded }), &bank),
                context,
                listener,
                |cause| panic!("{cause:?}"),
            )
                .expect("server bank");
            assert!(
                retired.is_empty(),
                "unexpected server retirement: {retired:?}"
            );
            assert_eq!(events.hits(), 2);
            Ok::<_, ServeError>(())
        },
        |address| {
            let reply =
                Reply::try_exchange(address, b"/use.case/lazy-error", &[b"good", b"bad"], true)
                    .expect("rejected decode");
            assert_eq!(
                reply.status().expect("response status").code(),
                Code::InvalidArgument
            );
            assert!(reply.messages.is_empty());
        },
    )
    .expect("decode error");
}
