mod execute;

use crate::{
    server::deadline,
    session::{self, Ready, Turn},
    wire::{
        self,
        body::{Complete, Limit},
    },
};
use core::{borrow::Borrow, pin::Pin, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
pub(super) use execute::Execute;
use o3::{
    buffer::{self, storage},
    mem::slot,
};
use sark_core::{
    body::{admit, flow, ingress},
    life::sequence,
    route::{self, guard},
};
use sark_http::h1::head;
use sark_http::payload::response::dispatch::route::PolicyOf;

type Buffered<'slot, 'd, Tag, R, ID, B, Parser> =
    slot::Occupied<'slot, super::BufferedInput<'d, Tag, R, conn::Id<'d, ID>, B, Parser>>;

/// Static route selection and access to its existing application fields.
pub trait Head<'env, 'd, ID, W, L, const OP: usize>:
    session::Dispatch<'d, ID, W, L> + Sized
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Route;
    type Tag: Copy;
    type Schema: route::Schema;
    type Line;
    type Storage: wire::raw::Storage<Self::Schema, Self::Line>;
    type Admission: head::Admission + Copy;
    type State;
    type Guard: guard::Guard<Self::State>;
    type Method: Copy;
    type Output: PolicyOf;
    type Input<S: buffer::raw::Source>;
    const EMPTY_TAG: Self::Tag;
    const FIXED_TAG: Self::Tag;
    const CHUNKED_TAG: Self::Tag;
    const LIMIT: Limit;


    /// # Safety
    /// State is this selected route's original allocation and owns its live fields.
    /// The scan belongs to `origin`. A fresh head still occupies its admitted prefix.
    unsafe fn finish_head<
        'turn,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'step,
        'a,
        'w,
        O,
    >(
        self: Pin<&mut Self>,
        origin: O,
        scanned: super::Scanned<Self::Schema, Self::Admission>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        'd: 'a + 'w,
        O: session::raw::ReadHead<
                'input,
                'cursor,
                'fresh,
                Self::Schema,
                Self::Storage,
                Self::Line,
            >,
        O::Head: session::Check<'d, Self::State, Self::Guard, Self::Method>
            + Borrow<Self::Input<O::Wire>>;

    /// # Safety
    /// The selected slot owns this route's complete head and parser layouts until dispatch ends.
    /// Progress was produced by this parser over the unchanged visible bytes of `input`.
    unsafe fn respond<
        'turn,
        'step,
        'a,
        'w,
        'q,
        const POLLED: bool,
        const Q: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        R,
        B,
        Parser,
        E,
        Zip,
        P,
    >(
        selected: Buffered<'_, 'd, Self::Tag, R, ID, B, Parser>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        inputs: super::Resources<'env, 'q, Self::State, Zip, P, Q>,
        native: Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        B: admit::Extent,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        Self: Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema,
        session::raw::HeadData<R, storage::Shared>:
            session::raw::Origin<R, Self::Storage, storage::Shared>,
        P: session::raw::Reserve<'d, 'q, Q>,
        <R::Body as flow::raw::Codec<'d>>::Output<(), ()>:
            Execute<'env, 'd, POLLED, FAMILY, CONNECT, OP, ID, W, L, Self, Zip, P::Permit>,
    {
        use sark_core::body::flow::raw::Codec;

        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let mut storage = selected.into_uninit();
        let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
        let Some(complete) = (unsafe {
            super::resume::<Self::Tag, B, Parser, E, R, _, _>(
                turn,
                &mut storage,
                progress,
                input,
                life,
                exchange,
                Self::EMPTY_TAG,
            )
        }) else {
            return native.idle(turn, unsafe { &*state }, input, life, None);
        };
        let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
        let selected = storage.get_mut().as_mut_ptr();
        let Some(body) = (unsafe {
            session::raw::complete_parts::<_, B, Parser, R, _, _>(
                storage,
                complete.body_len,
                life,
                exchange,
                Self::EMPTY_TAG,
                &mut turn.writer.output.reason,
            )
        }) else {
            turn.writer.capture = Default::default();
            return native.idle(turn, unsafe { &*state }, input, life, None);
        };
        let head: slot::Occupied<'_, session::raw::HeadData<R, storage::Shared>> =
            unsafe { slot::raw::Adopt::occupied(ptr::addr_of_mut!((*selected).request.head)) };
        let target = match inputs.stream.reserve(inputs.quota) {
            Ok(permit) => permit,
            Err(reason) => {
                drop(body);
                drop(head);
                session::reject::<_, _, false>(
                    life,
                    exchange,
                    reason.into(),
                    &mut turn.writer.output.reason,
                );
                turn.writer.capture = Default::default();
                return native.idle(turn, unsafe { &*state }, input, life, None);
            }
        };
        let value = match flow::raw::Receiver::complete(body) {
            Ok(value) => value,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                super::reject_decode::<false, POLLED, _, _>(
                    life,
                    exchange,
                    (body, head),
                    &error,
                    &mut turn.writer.output.reason,
                );
                turn.writer.capture = Default::default();
                drop(target);
                return native.idle(turn, unsafe { &*state }, input, life, None);
            }
        };
        unsafe {
            <R::Body as Codec<'d>>::Output::<(), ()>::execute::<false, false, storage::Shared, _, _>(
                native,
                head,
                value,
                super::Consumption {
                    input,
                    consumed: complete.consumed,
                    discard: 0,
                },
                scope,
                super::Message {
                    exchange,
                    response,
                    id: (),
                },
                super::Resources {
                    app: inputs.app,
                    gzip: inputs.gzip,
                    stream: target,
                    quota: [],
                },
            )
        }
    }
}
