use std::ops::ControlFlow;

use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{conn::Stated, wire},
    net::link::egress::data,
};
use o3::{buffer::resident::bound::Bound, mem};

use crate::{
    block::Plan,
    conn::{machine::streams::Egress, outputs},
    server::{
        runtime::output::{End, Failure, Progress},
        task::Transport,
    },
};

pub(crate) fn finish<'d, ID: Identity, W, B, G, M>(
    carrier: Egress<'_, 'd, Plan>,
    conn: &mut outputs::Writer<'_, '_, 'd, ID, W, B, M::Tag, G>,
    driver: &mut driver::Local<'d>,
    end: End,
    mode: &mut M,
) -> Result<Progress, (Failure, Progress)>
where
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
    outputs::Payload<'d>: mem::raw::Convert<B>,
    G: Bound,
    M: Transport<'d, ID>,
{
    let owner = conn.id();
    let close = match end {
        End::Close(cause) => {
            conn.close_after(cause);
            true
        }
        End::Closing => true,
        End::Keep => false,
    };
    let mut progress = Progress::Blocked;
    carrier.conn.retry_resets();
    while carrier.conn.egress.outbound.len() != 0 {
        match outputs::raw::send(
            carrier.conn,
            conn,
            driver,
            owner,
            close,
            mode,
            &mut progress,
        ) {
            Ok(ControlFlow::Continue(())) => {}
            Ok(ControlFlow::Break(())) => return Ok(progress),
            Err(cause) => {
                conn.close_after(Stated::Egress);
                return Err((cause, progress));
            }
        }
    }
    Ok(progress)
}
