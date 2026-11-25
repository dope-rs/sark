use o3::base::Either;
use core::mem;

use dope::core::driver::{self, route::Identity};
use dope::manifold::network::{
    connection::egress::exec,
    listener::conn::{self, write},
    wire,
};
use dope::net::link::egress::data;
use o3::buffer::{hold, resident};
use sark_core::manifold::{Bytes, Content};
use sark_http::owner::{self, cause};

use crate::{conn::event, frame::numbers, server::{runtime::output, task::Transport}};

#[derive(Clone, Copy)]
pub(in crate::server) enum Progress {
    Blocked,
    Committed,
}

pub(in crate::server) enum End {
    Close,
    Keep,
}

pub(in crate::server) trait Payload<'d>: data::raw::Payload<'d> {
    fn retained(body: resident::Shared<'d>) -> Self;
}

impl<'d> Payload<'d> for resident::Shared<'d> {
    fn retained(body: resident::Shared<'d>) -> Self { body }
}

impl<'d> Payload<'d> for Content<'d> {
    fn retained(body: resident::Shared<'d>) -> Self {
        Either::Left(Bytes::Retained(body))
    }
}

impl<'d, S: data::raw::Payload<'d>> Payload<'d> for Either<Content<'d>, S> {
    fn retained(body: resident::Shared<'d>) -> Self {
        Either::Left(Content::retained(body))
    }
}

pub(in crate::server) fn finish<'d, ID: Identity, W, C, B, G, M>(
    state: &mut C,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, M::Tag, exec::Guaranteed<G>>,
    driver: &mut driver::Context<'_, 'd>,
    error: Option<numbers::ErrorCode>,
    mode: &mut M,
) -> Result<Progress, (output::Failure, Progress)>
where
    W: wire::Spec + 'd,
    C: output::State<'d>,
    B: Payload<'d>,
    G: resident::bound::Bound,
    M: Transport<'d, ID>,
{
    let end = match error {
        Some(error) => {
            state.protocol().control().goaway(error);
            End::Close
        }
        None => state.settle(),
    };
    let owner = conn.id();
    let mut progress = Progress::Blocked;
    'flush: loop {
        if !state.protocol().transfer().has_write() {
            if matches!(end, End::Close) {
                conn.close_after();
            }
            return Ok(progress);
        }
        let cause = 'admit: {
            let mut storage = mem::MaybeUninit::uninit();
            let mut native = match conn.try_output(driver, &mut storage) {
                Ok(native) => native,
                Err(write::error::Admission::Deferred(_) | write::error::Admission::Closed) => {
                    return Ok(progress);
                }
                Err(write::error::Admission::Rejected(cause)) => break 'admit cause,
            };
            let bound = match state.protocol().transfer().bind_link::<{ write::HEADER_CAPACITY }>() {
                Ok(Some(bound)) => bound,
                Ok(None) => {
                    write::Output::finish(native, write::End::Open);
                    return Ok(progress);
                }
                Err(cause) => {
                    drop(native);
                    conn.close_after();
                    return Err((output::Failure::Input(cause), progress));
                }
            };
            let drained = bound.is_drained();
            let output = match bound.commit::<_, M::Write>(&mut native.get_mut().header()) {
                Ok(output) => output,
                Err(cause) => {
                    drop(native);
                    conn.close_after();
                    return Err((output::Failure::Prefix(cause), progress));
                }
            };
            let end = match (&end, drained) {
                (End::Close, true) => write::End::Close,
                (End::Close, false) | (End::Keep, _) => write::End::Open,
            };
            let (result, receipt) = match output {
                event::Write::Buffered(_) => {
                    write::Output::finish(native, end);
                    (Ok(()), M::Receipt::default())
                }
                event::Write::Owned { stream_id, body, .. } => {
                    let native = write::Output::stage(native, B::retained(body));
                    (write::Output::try_publish(native, M::owned(stream_id), end), M::Receipt::default())
                }
                event::Write::Split { write, body, .. } => {
                    let native = write::Output::stage(native, B::retained(body));
                    if M::ENABLED {
                        let (native, charge) = write::Output::measure_observed(native);
                        let (tag, receipt) = <M as Transport<'d, ID>>::retained(write, charge);
                        (write::Output::try_publish(native, tag, end), receipt)
                    } else {
                        let (tag, receipt) = <M as Transport<'d, ID>>::retained(write, hold::Charge::default());
                        (write::Output::try_publish(native, tag, end), receipt)
                    }
                }
            };
            progress = Progress::Committed;
            match result {
                Ok(()) => <M as Transport<'d, ID>>::observe(receipt, mode, owner, owner::Change::Handoff),
                Err(cause) => {
                    <M as Transport<'d, ID>>::observe(
                        receipt,
                        mode,
                        owner,
                        owner::Change::StagingReleased(cause::Staging::Closed),
                    );
                    match cause {
                        write::body::Failure::Mismatch(cause) => {
                            conn.close_after();
                            return Err((output::Failure::Mismatch(cause), progress));
                        }
                        cause => conn.reject_write(cause),
                    }
                    return Ok(progress);
                }
            }
            continue 'flush;
        };
        conn.close_after();
        return Err((output::Failure::Capacity(cause), progress));
    }
}
