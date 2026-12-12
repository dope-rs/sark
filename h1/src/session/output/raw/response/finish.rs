use core::mem::take;
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::{Failure, exec},
        listener::conn::{self, write},
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{hold, write::Sink},
    depot::arena::slab,
};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use sark_core::manifold::Content;
use sark_http::payload::response::dispatch;

use crate::{
    session::{self, Slot, output::ready},
    wire::{self, head::Connection, output},
};

/// # Safety
/// Non-Stream results leave each member uninitialized. Stream has installed its
/// actual Body variant, and N is one in that case. Any retained body belongs to native.
pub(super) unsafe fn complete<
    'turn,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    B,
    M,
    L,
    Flat,
    Domain,
    Activity,
    Key,
    Member,
    const FRESH: bool,
    const N: usize,
    const Q: usize,
>(
    mut native: Slot<
        'out,
        'turn,
        'a,
        'w,
        'd,
        ID,
        W,
        Content<'d, B>,
        L::TransportTag,
        M,
        impl Native<'d>,
    >,
    result: output::raw::Written<'d, (Key, Member)>,
    response: &mut super::Response<'d, Activity, L::Session>,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    (members, quota): ([slab::raw::Anchored<'_, Flat, Domain>; N], [&mut u32; Q]),
) -> Result<(), Failure>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    use crate::session::output::raw::release;

    let super::Response {
        active,
        session,
        connection: connect,
        ..
    } = response;
    let native = 'external: {
        let (native, fixed) = match result {
            output::raw::Written::Inline => (native, None),
            output::raw::Written::Fixed(body) => {
                if native
                    .get_mut()
                    .header()
                    .write_slice(body.as_slice())
                    .is_err()
                {
                    break 'external write::raw::Turn::stage(native, body);
                }
                (native, Some(body.len()))
            }
            output::raw::Written::External(()) => {
                // SAFETY: this result retained its body in the original output.
                break 'external unsafe { write::raw::Staged::take_body(native) };
            }
            output::raw::Written::Stream((_, slot)) => {
                drop(slot);
                write::raw::Turn::finish_wake(native, (*connect).into());
                ready::<_, _, FRESH, 1>(life, exchange);
                let empty = hold::Charge::default();
                life.commit(session, exchange, 0, empty);
                life.accept(session, exchange, empty);
                return Ok(());
            }
            output::raw::Written::Rejected(error) => {
                if !matches!(error, wire::Failure::Route(_)) {
                    life.diagnostic(&error);
                }
                *connect = Connection::Close;
                let body = error.body();
                unsafe {
                    release(members, active, quota);
                }
                if body.is_empty() {
                    write::raw::Turn::discard(native, (*connect).into());
                } else {
                    native.get_mut().truncate(0);
                    let native = write::raw::Turn::stage(native, body);
                    write::raw::Staged::try_publish(
                        native,
                        L::TransportTag::default(),
                        (*connect).into(),
                    )?;
                }
                ready::<_, _, FRESH, 0>(life, exchange);
                exchange.retire(life, life::Outcome::Rejected);
                return Ok(());
            }
        };
        let written = session::recorded_bytes(life, exchange, capture, fixed);
        unsafe {
            release(members, active, quota);
        }
        drop(write::raw::Turn::finish(native, (*connect).into()));
        ready::<_, _, FRESH, 0>(life, exchange);
        if let Some(len) = written {
            let empty = hold::Charge::default();
            life.commit_link(session, exchange, len, empty, empty);
            life.accept(session, exchange, empty);
        }
        exchange.retire(life, life::Outcome::Completed);
        return Ok(());
    };
    match Capture::<dispatch::Sync>::record(capture) {
        None => {
            let tag = L::TransportTag::default();
            unsafe {
                release(members, active, quota);
            }
            write::raw::Staged::try_publish(native, tag, (*connect).into())?;
            ready::<_, _, FRESH, 0>(life, exchange);
        }
        Some(record) => {
            let fact = take(record);
            session::copied(life, exchange, fact);
            let (native, len, charge) = write::raw::Staged::measure(native);
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => hold::Charge::default(),
            };
            let tag = if charge.resident_bytes != 0 {
                life.tag(exchange, charge)
            } else {
                L::TransportTag::default()
            };
            unsafe {
                release(members, active, quota);
            }
            write::raw::Staged::try_publish(native, tag, (*connect).into())?;
            ready::<_, _, FRESH, 0>(life, exchange);
            life.commit_link(session, exchange, len, charge, linked);
            life.accept(session, exchange, charge);
        }
    }
    exchange.retire(life, life::Outcome::Completed);
    Ok(())
}
