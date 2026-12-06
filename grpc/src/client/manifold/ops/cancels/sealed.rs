use crate::client::manifold::{
    handle::Call,
    ops::cancels::{Empty, Entry, Key, Queue},
};
use crate::client::receive::assemble::Assembler;
use dope::{
    core::driver::{route::Identity, schedule::ready},
    manifold::client::conn,
};
use o3::depot::{self, arena::linked::fifo::ends};
use sark_h2::stream;
use std::{mem::MaybeUninit, ptr::NonNull};

pub(in crate::client::manifold) fn register<'d, ID: Identity>(
    empty: Empty<'_, 'd, ID>,
    conn: conn::Id<'d, ID>,
    key: Key,
    stream: stream::Key,
) {
    for key in [key, Key::Call(stream)] {
        // SAFETY: Both native keys come from the same admission that sized this queue.
        // Draining has cleared all stream payloads before ownership changes.
        unsafe { entry(empty.0, key) }
            .owner
            .set(MaybeUninit::new((conn, key)));
    }
}

/// # Safety
/// The key belongs to the session that sized the queue or came from its issued Call.
unsafe fn entry<'a, 'd, ID: Identity>(queue: &'a Queue<'d, ID>, key: Key) -> &'a Entry<'d, ID> {
    unsafe {
        queue
            .entries
            .get_unchecked(key.index(queue.offset, queue.claims))
    }
}

pub(in crate::client::manifold) fn release<'d, P: ?Sized, K, const SEND: bool, ID: Identity>(
    call: &mut Call<'_, '_, 'd, P, K, SEND, ID>,
) -> Option<ready::Target<'d>>
where
    Key: From<(stream::Key, K)>,
{
    let pair = call.call.take()?;
    let stream = pair.0;
    let primary = pair.into();
    let conn = call.connection;
    let queue = &call.port.shared.cancels;
    // SAFETY: Call::new registers both identities before either half can be dropped.
    // Reuse replaces an identity but never leaves it uninitialized.
    let row = 'registered: {
        if !matches!(primary, Key::Call(_)) {
            let row = unsafe { entry(queue, primary) };
            if unsafe { row.owner.get().assume_init() } == (conn, primary) {
                break 'registered row;
            }
        }
        let key = Key::Call(stream);
        let row = unsafe { entry(queue, key) };
        if unsafe { row.owner.get().assume_init() } != (conn, key)
            || unsafe { &*row.stream.get() }.get().is_some()
        {
            return None;
        }
        row
    };
    // SAFETY: The primary is affine. Split halves can share only the fallback,
    // whose vacant payload was just observed. Publication precedes the owner's wake.
    unsafe { &mut *row.stream.get() }.insert(stream);
    let index = NonNull::from(row);
    let previous = queue.ends.back();
    if let Some(previous) = previous {
        unsafe { previous.as_ref() }.next.set(Some(index));
    }
    ends::Cell::push_back(unsafe { depot::raw::Proof::new((&queue.ends, index, previous)) });
    queue.ready.get()
}

pub(in crate::client::manifold) fn discard<'d, ID: Identity>(
    queue: &Queue<'d, ID>,
    conn: conn::Id<'d, ID>,
    input: &mut Assembler<'d>,
) {
    use crate::client::state::calls::Target;
    for index in 0..queue.claims {
        let Some(target) = input.claims.target_at(index) else {
            continue;
        };
        let key = match target {
            Target::Unary(key) => Key::Unary(key),
            Target::Streaming(key) => Key::Stream(key),
        };
        // SAFETY: each live claim is registered before its issuing turn returns.
        // A failed admission removes the claim before the driver can disconnect.
        let owner = unsafe { entry(queue, key).owner.get().assume_init() };
        if owner == (conn, key) {
            input.claims.release(target, &mut input.fault);
        }
    }
}

pub(in crate::client::manifold) fn pop<'a, 'd, ID: Identity>(
    queue: &'a Queue<'d, ID>,
) -> Result<(conn::Id<'d, ID>, Key, stream::Key), Empty<'a, 'd, ID>> {
    let Some(front) = queue.ends.head() else {
        return Err(Empty(queue));
    };
    // SAFETY: Publication follows both registration and payload insertion. Only this
    // front removes its payload, before the next registration or wake.
    let row = unsafe { front.as_ref() };
    let (conn, key) = unsafe { row.owner.get().assume_init() };
    let stream = unsafe { (&mut *row.stream.get()).occupy() }.take().0;
    unsafe { depot::raw::EndsPop::advance(&queue.ends, row.next.take()) };
    Ok((conn, key, stream))
}
