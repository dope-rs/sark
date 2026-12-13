use crate::client::manifold::{
    handle::Call,
    ops::cancels::{Empty, Key, Owner, Queue},
};
use crate::client::receive::assemble::Assembler;
use dope::{
    core::driver::{route::Identity, schedule::ready},
    manifold::client::conn,
};
use o3::depot::arena::linked::fifo;

pub(in crate::client::manifold) fn try_register<'a, 'd, ID: Identity>(
    empty: Empty<'a, 'd, ID>,
    conn: conn::Id<'d, ID>,
    key: Key,
) -> Result<fifo::Resident<'a, Owner<'d, ID>>, fifo::Conflict> {
    let queue = empty.0;
    let fallback = Key::from((key.stream, ()));
    queue.entries.try_register(
        (key.index(queue.offset, queue.claims), (conn, key)),
        (fallback.index(queue.offset, queue.claims), (conn, fallback)),
    )
}

pub(in crate::client::manifold) fn release<'d, P: ?Sized, K, const SEND: bool, ID: Identity>(
    call: &mut Call<'_, '_, 'd, P, K, SEND, ID>,
) -> Option<ready::Target<'d>>
where
    Key: From<(crate::Key, K)>,
{
    let primary: Key = call.call.take()?.into();
    let conn = call.connection;
    let pushed = if primary.target.is_some()
        && let Ok(pushed) = call.rows.try_push::<false>((conn, primary))
    {
        pushed
    } else {
        let fallback = (primary.stream, ()).into();
        call.rows.try_push::<true>((conn, fallback)).ok()?
    };
    if pushed {
        call.port.shared.cancels.ready.get()
    } else {
        None
    }
}

pub(in crate::client::manifold) fn discard<'d, ID: Identity>(
    queue: &Queue<'d, ID>,
    conn: conn::Id<'d, ID>,
    input: &mut Assembler<'d>,
) {
    for (owner, key) in queue.entries.iter().take(queue.claims).flatten() {
        if owner == conn
            && let Some(target) = key.target
        {
            input.claims.release(target, &mut input.fault);
        }
    }
}

pub(in crate::client::manifold) fn pop<'a, 'd, ID: Identity>(
    queue: &'a Queue<'d, ID>,
) -> Result<Owner<'d, ID>, Empty<'a, 'd, ID>> {
    queue.entries.pop_front().ok_or(Empty(queue))
}
