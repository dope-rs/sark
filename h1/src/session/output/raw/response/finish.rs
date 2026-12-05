use core::mem::take;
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
use sark_core::{
    life::{
        self, exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::Content,
};
use sark_http::payload::response::dispatch;

use crate::{
    session::{self, Empty, Full, output},
    wire::{self, head::Connection, output::Written},
};

/// # Safety
/// Non-Stream results leave each member uninitialized. Stream has installed its
/// actual Body variant, and N is one in that case.
pub(super) unsafe fn complete<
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
    result: Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        (Key, Member),
    >,
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connect: &mut Connection,
    mark: usize,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) -> Result<(), Failure>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    let native = 'external: {
        let (native, fixed) = match result {
            Written::Inline(native) => (native, None),
            Written::Fixed(mut native, body) => {
                if native
                    .get_mut()
                    .header()
                    .write_slice(body.as_slice())
                    .is_err()
                {
                    break 'external write::raw::Output::stage(native, body);
                }
                (native, Some(body.len()))
            }
            Written::External(native) => break 'external native,
            Written::Stream(native, (_, slot)) => {
                drop(slot);
                write::raw::Output::finish_wake(native, (*connect).into());
                output::ready::<_, _, FRESH, 1>(life, exchange);
                let empty = hold::Charge::default();
                life.commit(session, exchange, 0, empty);
                life.accept(session, exchange, empty);
                return Ok(());
            }
            Written::Rejected(mut native, error) => {
                native.get_mut().truncate(mark);
                if !matches!(error, wire::Failure::Route(_)) {
                    life.diagnostic(&error);
                }
                *connect = Connection::Close;
                let body = error.body();
                unsafe {
                    output::raw::release(members, active, quota);
                }
                if body.is_empty() {
                    write::raw::Output::finish(native, (*connect).into());
                } else {
                    let native = write::raw::Output::stage(native, body);
                    write::raw::Output::try_publish(
                        native,
                        L::TransportTag::default(),
                        (*connect).into(),
                    )?;
                }
                output::ready::<_, _, FRESH, 0>(life, exchange);
                exchange.retire(life, life::Outcome::Rejected);
                return Ok(());
            }
        };
        let written = match Capture::<dispatch::Sync>::record(capture) {
            Some(record) => {
                let copied = session::copied(life, exchange, take(record));
                Some(fixed.unwrap_or(copied))
            }
            None => None,
        };
        unsafe {
            output::raw::release(members, active, quota);
        }
        write::raw::Output::finish(native, (*connect).into());
        output::ready::<_, _, FRESH, 0>(life, exchange);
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
                output::raw::release(members, active, quota);
            }
            write::raw::Output::try_publish(native, tag, (*connect).into())?;
            output::ready::<_, _, FRESH, 0>(life, exchange);
        }
        Some(record) => {
            let fact = take(record);
            session::copied(life, exchange, fact);
            let (native, len, charge) = write::raw::Output::measure(native);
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
                output::raw::release(members, active, quota);
            }
            write::raw::Output::try_publish(native, tag, (*connect).into())?;
            output::ready::<_, _, FRESH, 0>(life, exchange);
            life.commit_link(session, exchange, len, charge, linked);
            life.accept(session, exchange, charge);
        }
    }
    exchange.retire(life, life::Outcome::Completed);
    Ok(())
}
