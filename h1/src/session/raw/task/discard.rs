use crate::{
    session::{self, Empty},
    wire::{self, body::Complete},
};
use core::{mem::MaybeUninit, ops::ControlFlow, pin::Pin, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::{self, exchange, sequence},
    manifold::Content,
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
        unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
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

pub(super) unsafe fn finish<'env, 'd, 'out, 'a, 'w, const OP: usize, D, ID, W, L, B, Frame>(
    app: Pin<&mut D>,
    selected: *mut session::raw::DiscardedTaskInput<
        'd,
        D::Tag,
        D::Schema,
        conn::Id<'d, ID>,
        B,
        Frame,
    >,
    state: *mut D::Request,
    turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    complete: Complete,
    empty: D::Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    B: admit::Extent,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d, Codec = ()>,
{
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
    *tag = empty;
    unsafe {
        ptr::drop_in_place(ingress);
    }

    let pointer = unsafe { ptr::addr_of_mut!((*selected).request.body) };
    let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Finished>> = match unsafe {
        flow::raw::Receiver::close_exact(pointer, complete.body_len)
    } {
        Ok(()) => unsafe {
            slot::raw::Vacant::new(&mut *target.cast::<MaybeUninit<_>>()).assume_init()
        },
        Err(error) => {
            let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>> = unsafe {
                slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<_>>()).assume_init()
            };
            let reason = wire::Failure::task_body(error);
            drop(owner);
            unsafe {
                ptr::drop_in_place(fields);
            }
            drop(event);
            exchange.retire(life, life::Outcome::Rejected);
            turn.writer.capture = Default::default();
            turn.writer.output.reason = Some(reason);
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            });
        }
    };
    let fields = unsafe { ptr::read(fields) };
    let (id, response) = unsafe { ((*selected).request.prefix, (*selected).response) };
    let request = <D::Schema as route::Own<'d>>::finish(fields, owner, (), id);
    credit::Mutation::BuildReady.record(&mut event);
    drop(event);
    unsafe {
        super::install::<OP, true, D, ID, W, L, _>(
            app,
            state,
            turn,
            input,
            life,
            (),
            exchange,
            id,
            response,
            complete.consumed,
            request,
            native,
        )
    }
}
