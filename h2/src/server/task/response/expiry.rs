use std::pin;

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use sark_core::{deadline, life};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    frame::numbers,
    server::{
        state::Transitions,
        task::{self, Requests, registry, response::deadline::Deadline, timers::Due},
    },
};

pub(in crate::server::task) fn apply<'d, ID: Identity + 'd, R, Q, F>(
    due: deadline::Poll<Due>,
    router: pin::Pin<&mut R>,
    tasks: &mut registry::Table,
    conn: conn::Id<'d, ID>,
    index: &mut registry::Index<R::Task>,
    state: &mut Requests<'d, R, 9>,
    connection: &mut crate::conn::machine::Connection<
        'd,
        crate::ServerRole,
        F,
        o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
    >,
    mode: &mut Q,
) -> Deadline
where
    R: crate::server::task::Worker<'d, ID>,
    Q: Transitions<conn::Id<'d, ID>>,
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
                let unreported = R::cancel(router, task);
                if unreported {
                    mode.observe(life::Event::TaskCancelled(xchg));
                }
            }
            match state.requests.entry(key) {
                Some(entry) => {
                    if expiry.is_none() {
                        expiry = Some(xchg.begin_expiry(mode, phase));
                    }
                    unsafe {
                        crate::server::response::raw::entry::<_, _, _, _, 9, true, false>(
                            entry.into_inner(),
                            &mut state.body_credit,
                            connection,
                            conn,
                            key,
                            mode,
                            numbers::ErrorCode::Cancel,
                        );
                    }
                }
                None => {
                    let done = if expiry.is_some() {
                        connection.streams().retire(key, numbers::ErrorCode::Cancel)
                    } else {
                        mode.cancel(key);
                        connection.cancel_ingress(key, numbers::ErrorCode::Cancel)
                    };
                    if let Some(write) = done {
                        task::release_retired(mode, conn, write, cause::Staging::Reset);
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
