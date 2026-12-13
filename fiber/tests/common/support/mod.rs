use std::cell::Cell;

use dope::runtime::process;
use sark_core::http::payload::{fixed, response::status::Code};
use sark_fiber::Config;

use crate::common::{Topology, client::tls::Keys, server};

pub const KEYS: Keys = Keys::new(&[7; 32]);
pub const BIG_LEN: usize = 512 * 1024;

#[sark_fiber::response(raw)]
pub struct Reply<B = Vec<u8>> {
    status: Code,
    body: B,
}

impl<B> Reply<B> {
    pub fn new(status: Code, body: B) -> Self {
        Self { status, body }
    }

    pub fn ok(body: B) -> Self {
        Self::new(Code::OK, body)
    }
}

#[sark_fiber::response(raw)]
pub struct Fixed<'d> {
    pub(crate) status: Code,
    body: fixed::Body<'d>,
}

impl<'d> Fixed<'d> {
    pub fn new(status: Code, bytes: &'d [u8]) -> Self {
        Self {
            status,
            body: fixed::Body::new(bytes),
        }
    }

    pub fn ok(bytes: &'d [u8]) -> Self {
        Self::new(Code::OK, bytes)
    }
}

#[sark_fiber::response(raw)]
#[header("content-type", "text/plain")]
pub struct Text<'d> {
    status: Code,
    body: fixed::Body<'d>,
}

impl<'d> Text<'d> {
    pub const fn new(status: Code, bytes: &'d [u8]) -> Self {
        Self {
            status,
            body: fixed::Body::new(bytes),
        }
    }
}

#[sark_fiber::handler]
pub(crate) fn hello() -> Reply {
    Reply::ok(b"hello".to_vec())
}

#[sark_fiber::handler]
pub(crate) fn big() -> Reply {
    let mut body = Vec::new();
    body.resize(BIG_LEN, b'x');
    Reply::ok(body)
}

sark_fiber::define_route! {
    pub(crate) Routes<'state>: server::State<'state> => {
        GET "/hello" => hello,
        POST "/hello" => hello,
        GET "/big" => big,
    }
}

#[derive(Clone, Copy)]
pub enum Mode {
    Plain,
    Tls,
}

impl Mode {
    pub fn serve(
        self,
        plan: Topology,
        context: process::Shutdown<'_>,
    ) -> Result<(), server::Error> {
        let failures = Cell::new(Vec::new());
        let state = server::State(&failures);
        let config = Config::new(server::MAX_CONNECTIONS);
        match self {
            Self::Plain => server::Plan::try_serve::<Routes, _>(plan, context, state, config)?,
            Self::Tls => server::Plan::try_tls::<Routes, _>(plan, context, state, config, KEYS)?,
        }
        let failures = failures.into_inner();
        if failures.is_empty() {
            Ok(())
        } else {
            Err(server::Error::Wire(failures))
        }
    }
}

pub mod files;
pub mod grpc;
pub mod resource;
pub mod ws;
