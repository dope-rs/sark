use crate::stream;
use o3::{
    buffer::{resident, storage},
    depot::map::direct,
};
use std::pin;

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use sark_core::{deadline, life};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    conn::machine,
    frame::numbers,
    server::{
        response,
        task::timers::Transitions,
        task::{self, registry, response::deadline::Deadline, timers::Due},
    },
};

pub(in crate::server) fn apply<'d, ID: Identity + 'd, R, Q, F>(
    due: deadline::Poll<Due>,
    router: pin::Pin<&mut R>,
    tasks: &mut registry::Table,
    conn: conn::Id<'d, ID>,
    index: &mut direct::Table<stream::Key, R::Task>,
    state: &mut task::raw::Requests<'d, R, 9>,
    carrier: &mut machine::Connection<
        'd,
        crate::ServerRole,
        F,
        storage::Shared<resident::State<'d>>,
    >,
    mode: &mut Q,
) -> Deadline
where
    R: task::Worker<'d, ID>,
    Q: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    F: rules::Policy,
{
    let due = match due {
        deadline::Poll::Idle => return Deadline::Ready,
        deadline::Poll::Renewed => return Deadline::Wake,
        deadline::Poll::Expired(due) => due,
    };
    match due {
        Due::Exchange { key, phase } => {
            let xchg = task::identify(conn, key);
            let mut expiry = None;
            if let Some(task) = tasks.take_stream(index, key) {
                expiry = Some(xchg.begin_expiry(mode, phase));
                R::cancel(router, task, xchg, mode);
            }
            match state.requests.entry(key) {
                Some(entry) => {
                    if expiry.is_none() {
                        expiry = Some(xchg.begin_expiry(mode, phase));
                    }
                    unsafe {
                        response::raw::entry::<_, _, _, _, 9, true, false>(
                            entry.into_inner(),
                            &mut state.body_credit,
                            carrier,
                            conn,
                            key,
                            mode,
                            numbers::ErrorCode::Cancel,
                        );
                    }
                }
                None => {
                    let done = if expiry.is_some() {
                        carrier.streams().retire(key, numbers::ErrorCode::Cancel)
                    } else {
                        if let Some(observer) = mode.observer() {
                            Transitions::cancel(observer, key);
                        }
                        carrier
                            .streams()
                            .cancel_input(key, numbers::ErrorCode::Cancel)
                    };
                    if let Some(write) = done {
                        write.release(mode, conn, cause::Staging::Reset);
                    }
                }
            }
            if let Some(expiry) = expiry {
                expiry.finish(mode);
            }
            Deadline::Expired
        }
        Due::Critical => Deadline::Critical,
    }
}
