use core::mem::take;
use dope::manifold::network::{
    conn::{Stated, egress::Failure},
    listener::conn::{self, write},
};
use o3::{
    buffer::{hold, resident::bound, write::Sink},
    depot::arena::slab,
};
use sark_core::http::payload::response::dispatch;
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};

use crate::{
    session::{self, Slot, output::ready},
    wire::{self, head::Connection, output},
};

pub(super) fn complete<
    'turn,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    X,
    G,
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
    result: output::Written<'d, (Key, Member), Slot<'out, 'turn, 'a, 'w, 'd, X, G>>,
    response: &mut super::Response<'d, Activity, L::Session>,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, X::Id>, u64>,
    capture: &mut L::Response,
    (members, quota): ([slab::raw::Anchored<'_, Flat, Domain>; N], [&mut u32; Q]),
) -> Result<Option<Stated>, Failure>
where
    X: conn::Spec<'d, Tag: Default + 'd>,
    G: bound::Bound,
    &'d [u8]: Into<X::Body>,
    L: sequence::Mode<conn::Id<'d, X::Id>, TransportTag = X::Tag>,
    Activity: Default,
{
    use crate::session::output::release;

    let super::Response {
        active,
        session,
        connection: connect,
        ..
    } = response;
    let native = 'external: {
        let (native, fixed) = match result {
            output::Written::Inline(native, _) => (native, None),
            output::Written::Fixed(mut native, body) => {
                let body = body.as_slice();
                if native.get_mut().header().write_slice(body).is_err() {
                    break 'external write::Turn::stage(native, body);
                }
                (native, Some(body.len()))
            }
            output::Written::External(staged) => break 'external staged,
            output::Written::Stream(native, (_, slot)) => {
                drop(slot);
                write::Turn::finish_wake(native, (*connect).into());
                ready::<_, _, FRESH, 1>(life, exchange);
                let empty = hold::Charge::default();
                life.commit(session, exchange, 0, empty);
                life.accept(session, exchange, empty);
                return Ok(None);
            }
            output::Written::Rejected(mut native, error) => {
                if !matches!(error, wire::Failure::Route(_)) {
                    life.diagnostic(&error);
                }
                *connect = Connection::Close;
                let reason = error.reason();
                release(members, active, quota);
                if reason.body.is_empty() {
                    write::Turn::discard(native, write::End::Open);
                } else {
                    native.get_mut().truncate(0);
                    let native = write::Turn::stage(native, reason.body.as_slice());
                    write::Staged::try_publish(
                        native,
                        L::TransportTag::default(),
                        write::End::Open,
                    )?;
                }
                return Ok(Some(reason.cause));
            }
        };
        let written = session::recorded_bytes(life, exchange, capture, fixed);
        release(members, active, quota);
        drop(write::Turn::finish(native, (*connect).into()));
        ready::<_, _, FRESH, 0>(life, exchange);
        if let Some(len) = written {
            let empty = hold::Charge::default();
            life.commit_link(session, exchange, len, empty, empty);
            life.accept(session, exchange, empty);
        }
        exchange.retire(life, life::Outcome::Completed);
        return Ok(None);
    };
    match Capture::<dispatch::Sync>::record(capture) {
        None => {
            let tag = L::TransportTag::default();
            release(members, active, quota);
            write::Staged::try_publish(native, tag, (*connect).into())?;
            ready::<_, _, FRESH, 0>(life, exchange);
        }
        Some(record) => {
            let fact = take(record);
            session::copied(life, exchange, fact);
            let (native, len, charge) = write::Staged::measure(native);
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => hold::Charge::default(),
            };
            let tag = if charge.resident != 0 {
                life.tag(exchange, charge)
            } else {
                L::TransportTag::default()
            };
            release(members, active, quota);
            write::Staged::try_publish(native, tag, (*connect).into())?;
            ready::<_, _, FRESH, 0>(life, exchange);
            life.commit_link(session, exchange, len, charge, linked);
            life.accept(session, exchange, charge);
        }
    }
    exchange.retire(life, life::Outcome::Completed);
    Ok(None)
}
