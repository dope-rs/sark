use std::convert::Infallible;

use dope::core::{driver::route::KeyTag, io::socket::Listener};
use dope::runtime::process;
use sark_fiber::{Config, Throughput, request::BodyLen, server::Serve as _};
use sark_h1::server::run;
use sark_http::payload::response::status;

use super::OwnedReply;
use crate::common::{
    client::Shutdown,
    server::{DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS, Plan},
};

pub const PING: &[u8] = b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n";

#[sark_fiber::request]
pub struct UpReq {
    #[body_len]
    pub payload: BodyLen,
}

#[sark_fiber::handler]
#[max_body(16 * 1024 * 1024)]
pub fn up(req: UpReq) -> OwnedReply {
    let mut body = Vec::new();
    body.extend_from_slice(req.payload.len().to_string().as_bytes());
    OwnedReply {
        status: status::Code::OK,
        body,
    }
}

sark_fiber::define_route! {
    pub StreamDiscardDispatch: () => {
        GET "/ping" => crate::common::route::body::ping,
        POST "/up" => up,
    }
}

pub fn serve(
    plan: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
    context: process::Shutdown<'_>,
    listener: Listener,
) -> Result<(), Infallible> {
    let mut reports = Plan::try_reports(&plan).expect("retirement plan");
    let _done = StreamDiscardDispatch::serve(
        plan.with_bound(listener),
        context,
        (),
        Config::new(MAX_CONNECTIONS),
        &mut reports,
        crate::common::expect,
    );
    Shutdown.try_observe(reports).expect("native reclamation");
    Ok(())
}

impl UpReq<'_> {
    pub fn head(total: usize) -> String {
        format!("POST /up HTTP/1.1\r\nHost: x\r\nContent-Length: {total}\r\n\r\n")
    }

    /// One counted upload whose header can be fragmented independently of its payload.
    pub fn wire(total: usize) -> Vec<u8> {
        let mut wire = Self::head(total).into_bytes();
        wire.resize(wire.len() + total, 0xa5);
        wire
    }
}
