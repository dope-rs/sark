use crate::server::deadline;
use crate::{
    session::{self},
    wire::{self, body::Complete},
};
use core::{pin::Pin, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::{self, exchange, sequence},
    route,
};

pub(super) unsafe fn cancel<'d, R, Tag, B, Frame, ID, L>(
    selected: *mut session::raw::DiscardedTaskInput<'d, Tag, R, conn::Id<'d, ID>, B, Frame>,
    empty: Tag,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
) where
    R: route::Own<'d, Codec = ()>,
    B: admit::Extent,
    ID: Identity,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    let session::raw::Input {
        tag,
        request: decode::raw::Buffered {
            head: fields, body, ..
        },
        ingress,
        ..
    } = unsafe { &mut *selected };
    let event = life.body(exchange);
    *tag = empty;
    let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>> =
        unsafe { slot::raw::Adopt::occupied(ptr::from_mut(body).cast()) };
    drop(owner);
    unsafe {
        ptr::drop_in_place(fields);
    }

    drop(event);
    exchange.retire(life, life::Outcome::Cancelled);
    unsafe {
        ptr::drop_in_place(ingress);
    }
}

pub(super) unsafe fn finish<
    'turn,
    'env,
    'd,
    'step,
    'a,
    'w,
    const OP: usize,
    D,
    ID,
    W,
    L,
    B,
    Frame,
>(
    app: Pin<&mut D>,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    input: &mut crate::Cursor<'_, '_>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    complete: Complete,
    native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<'step, 'turn, 'd>
where
    ID: Identity,
    W: Spec + 'd,
    B: admit::Extent,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d, Codec = ()>,
{
    let session::raw::RequestScope { state, turn, life } = scope;
    let turn = unsafe { &mut *turn };
    let selected = state.cast::<session::raw::DiscardedTaskInput<
        'd,
        D::Tag,
        D::Schema,
        conn::Id<'d, ID>,
        B,
        Frame,
    >>();
    let target = unsafe {
        ptr::addr_of_mut!(
            (*state.cast::<session::raw::DiscardedTaskFinished<
                'd,
                D::Tag,
                D::Schema,
                conn::Id<'d, ID>,
            >>())
            .request
            .body
        )
    };
    let session::raw::Input {
        tag,
        request: decode::raw::Buffered { head: fields, .. },
        ingress,
        ..
    } = unsafe { &mut *selected };
    life.observe(life::Event::InputFinished(exchange));
    let mut event = life.body(exchange);
    *tag = D::EMPTY_TAG;
    unsafe {
        ptr::drop_in_place(ingress);
    }

    let pointer = unsafe { ptr::addr_of_mut!((*selected).request.body) };
    let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Finished>> = match unsafe {
        flow::raw::Receiver::close_exact(pointer, complete.body_len)
    } {
        Ok(()) => unsafe { slot::raw::Adopt::occupied(target.cast()) },
        Err(error) => {
            let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>> =
                unsafe { slot::raw::Adopt::occupied(pointer.cast()) };
            let reason = wire::Failure::task_body(error);
            drop(owner);
            unsafe {
                ptr::drop_in_place(fields);
            }
            drop(event);
            exchange.retire(life, life::Outcome::Rejected);
            turn.writer.capture = Default::default();
            turn.writer.output.reason = Some(reason);
            return native.idle(turn, unsafe { &*state }, input, life, None);
        }
    };
    let fields = unsafe { ptr::read(fields) };
    let (id, response) = unsafe { ((*selected).request.prefix, (*selected).response) };
    let request = <D::Schema as route::Own<'d>>::finish(fields, owner, (), id);
    credit::Mutation::BuildReady.record(&mut event);
    drop(event);
    let message = session::raw::Message {
        exchange,
        id,
        response,
    };
    let started = super::install::<OP, true, D, ID, W, L>(
        app,
        turn,
        life,
        input,
        message,
        complete.consumed,
        request,
    );
    native.idle(turn, unsafe { &*state }, input, life, started)
}
