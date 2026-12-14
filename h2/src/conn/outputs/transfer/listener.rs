use core::mem::MaybeUninit;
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
use sark_core::http::owner::{self, cause};
use sark_core::{
    life::{
        exchange, owners,
        session::report::{Report, Scope},
    },
    manifold::{client::io, schedule},
};

use crate::{
    block::Plan,
    conn::{
        machine::streams::Egress,
        outputs::{
            self,
            transfer::{Carried, Gathered, gather},
        },
    },
    server::{
        app,
        runtime::output::{End, Failure},
        task::Transport,
    },
};

pub(crate) fn finish<'d, A, ID: Identity + 'd, W, B, M>(
    carrier: Egress<'_, 'd, Plan>,
    conn: &mut outputs::Writer<'_, '_, 'd, ID, W, B, M::Tag, A::Egress>,
    driver: &mut driver::Local<'d>,
    end: End,
    mode: &mut M,
    fault: &mut impl Report<conn::Id<'d, ID>, crate::Key, crate::conn::Error>,
) -> schedule::Egress
where
    W: wire::Spec + 'd,
    B: data::Payload<'d> + outputs::Carry<'d>,
    A: app::Spec<'d, ID>,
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
    let protocol = carrier.conn;
    let mut progress = schedule::Egress::Unchanged;
    protocol.retry_resets();
    let failure = 'publish: loop {
        if protocol.egress.outbound.len() == 0 {
            return progress;
        }
        let mut backing = MaybeUninit::uninit();
        let mut native = match Turn::try_admit::<false>(conn, driver, &mut backing) {
            Ok(native) => native,
            Err(Admission::Deferred(_) | Admission::Closed) => return progress,
            Err(Admission::Rejected(cause)) => break Failure::Capacity(cause),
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
                Ok(Gathered::Drained) => break None,
                Ok(Gathered::Carried(carried)) => break Some(carried),
                Err(cause) => break 'publish Failure::Input(io::Error::Capacity(cause)),
            }
        };
        let empty = header.is_empty();
        let end = if close && protocol.egress.outbound.len() == 0 {
            write::End::Close
        } else {
            write::End::Open
        };
        let Some(Carried { stream, body, data }) = staged else {
            if empty {
                drop(Turn::finish(native, write::End::Open));
                return progress;
            }
            progress = schedule::Egress::Released;
            drop(Turn::finish(native, end));
            continue;
        };
        progress = schedule::Egress::Released;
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
            break Failure::Input(match cause {
                egress::Cause::Payload(cause) => io::Error::Body(cause),
                egress::Cause::Wire(WireError::Total(cause)) => io::Error::Overflow(cause),
            });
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
        if let Err(cause) = result {
            conn.reject(conn::Failure::Write(cause));
            return progress;
        }
    };
    conn.close_after(Stated::Egress);
    if A::FAULT {
        fault.external(Scope::Connection(owner), &failure);
    } else {
        mode.diagnostic(&failure);
    }
    progress
}
