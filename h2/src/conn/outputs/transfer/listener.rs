use core::{mem::MaybeUninit, ops::ControlFlow};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::{Stated, egress},
        listener::conn::{
            self,
            write::{self, Staged, Turn, error::Admission},
        },
        wire,
    },
    net::link::egress::{WireError, data},
};
use o3::buffer::resident::bound::Bound;
use sark_core::http::owner::{self, cause};
use sark_core::{
    life::{exchange, owners},
    manifold::client::io,
};

use crate::{
    block::Plan,
    conn::{
        machine::{Protocol, streams::Egress},
        outputs::{
            self,
            transfer::{Carried, Gathered, gather},
        },
    },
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
    B: data::Payload<'d> + outputs::Carry<'d>,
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
        match send(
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

fn send<'d, ID: Identity, W, B, G, M>(
    protocol: &mut Protocol<'d, Plan>,
    conn: &mut outputs::Writer<'_, '_, 'd, ID, W, B, M::Tag, G>,
    driver: &mut driver::Local<'d>,
    owner: conn::Id<'d, ID>,
    close: bool,
    mode: &mut M,
    progress: &mut Progress,
) -> Result<ControlFlow<()>, Failure>
where
    W: wire::Spec + 'd,
    B: data::Payload<'d> + outputs::Carry<'d>,
    G: Bound,
    M: Transport<'d, ID>,
{
    let mut backing = MaybeUninit::uninit();
    let mut native = match Turn::try_admit::<false>(conn, driver, &mut backing) {
        Ok(native) => native,
        Err(Admission::Deferred(_) | Admission::Closed) => return Ok(ControlFlow::Break(())),
        Err(Admission::Rejected(cause)) => return Err(Failure::Capacity(cause)),
    };
    let mut header = native.get_mut().header();
    let staged = loop {
        match gather(
            &mut protocol.egress.outbound,
            &mut protocol.state,
            &mut header,
        ) {
            Ok(Gathered::Joined(joined)) => {
                if M::ENABLED
                    && let Some((joined, charge)) = joined
                {
                    owners::Projection::new(&mut *mode).apply(owner::Effect::new(
                        exchange::Id::new(owner, joined.stream),
                        charge,
                        owner::Change::StagingReleased(cause::Staging::Buffered),
                    ));
                }
            }
            Ok(Gathered::Drained) => break Ok(None),
            Ok(Gathered::Carried(carried)) => break Ok(Some(carried)),
            Err(cause) => break Err(Failure::Input(io::Error::Capacity(cause))),
        }
    };
    let empty = header.is_empty();
    let staged = staged?;
    let end = if close && protocol.egress.outbound.len() == 0 {
        write::End::Close
    } else {
        write::End::Open
    };
    let Some(Carried { stream, body, data }) = staged else {
        if empty {
            drop(Turn::finish(native, write::End::Open));
            return Ok(ControlFlow::Break(()));
        }
        *progress = Progress::Committed;
        drop(Turn::finish(native, end));
        return Ok(ControlFlow::Continue(()));
    };
    *progress = Progress::Committed;
    let native = Turn::stage(native, body);
    let tag = M::tag(stream);
    let (result, charge) = if data {
        let (native, _, charge) = Staged::measure(native);
        protocol.egress.outbound.payloads.unstage(charge);
        (Staged::try_commit(native, tag, end), Some(charge))
    } else {
        (Staged::try_commit(native, tag, end), None)
    };
    if let Err(egress::Failure::Mismatch(cause)) = result {
        return Err(Failure::Input(match cause {
            egress::Cause::Payload(cause) => io::Error::Body(cause),
            egress::Cause::Wire(WireError::Total(cause)) => io::Error::Overflow(cause),
        }));
    }
    if M::ENABLED
        && let Some(charge) = charge
    {
        let change = match result {
            Ok(()) => owner::Change::Handoff,
            Err(_) => owner::Change::StagingReleased(cause::Staging::Closed),
        };
        owners::Projection::new(mode).apply(owner::Effect::new(
            exchange::Id::new(owner, stream),
            charge,
            change,
        ));
    }
    match result {
        Ok(()) => Ok(ControlFlow::Continue(())),
        Err(cause) => {
            conn.reject(conn::Failure::Write(cause));
            Ok(ControlFlow::Break(()))
        }
    }
}
