mod body;
mod execute;

use crate::{
    server::{date, deadline},
    session::{self, Empty},
    wire::{
        self,
        body::{Complete, Payload},
        head::Connection,
        parsing::Rejection,
        response::Context,
    },
};
use core::{borrow::Borrow, ops::ControlFlow, pin::Pin, ptr};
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
    life::{exchange, sequence},
    manifold::Content,
    route::{self, guard},
};
use sark_http::{
    h1::{
        chunk, field, framing,
        head::{self, request::Fields},
    },
    request,
};

type Turn<'turn, 'd, D, ID, W, L> = session::raw::Turn<
    'turn,
    'd,
    <D as session::Dispatch<'d, ID, W, L>>::Activity,
    <L as sequence::Mode<conn::Id<'d, ID>>>::Session,
    <D as session::Dispatch<'d, ID, W, L>>::Switch,
    <L as sequence::Mode<conn::Id<'d, ID>>>::Response,
>;

type Native<'out, 'a, 'w, 'd, D, ID, W, L> = Empty<
    'out,
    'a,
    'w,
    'd,
    ID,
    W,
    Content<'d, <D as session::Dispatch<'d, ID, W, L>>::Frame>,
    <L as sequence::Mode<conn::Id<'d, ID>>>::TransportTag,
    <D as session::Dispatch<'d, ID, W, L>>::Mode,
>;

/// Static route selection and access to its existing application fields.
pub trait Head<'env, 'd, ID, W, L, const OP: usize>:
    session::Dispatch<'d, ID, W, L> + Sized
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Route;
    type Wire;
    type Tag: Copy;
    type Schema: route::Schema;
    type Line;
    type Storage: wire::raw::Storage<Self::Schema, Self::Line>;
    type Admission: head::Admission + Copy;
    type State;
    type Guard: guard::Guard<Self::State>;
    type Method: Copy;
    type Date<'stamp>;
    type Input<S: buffer::raw::Source>;
    const WANT_DATE: bool;

    fn wire(input: *const [u8]) -> Self::Wire;
    fn date<'stamp>(stamp: Option<&'stamp [u8; 29]>) -> Self::Date<'stamp>;

    /// # Safety
    /// State is this selected route's original allocation and owns its live fields.
    unsafe fn finish_head<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        O,
    >(
        self: Pin<&mut Self>,
        origin: O,
        end: field::End,
        fields: <Self::Schema as request::Fields>::RawHeaders,
        permit: Self::Admission,
        headers: Fields,
        params: <Self::Schema as route::Schema>::RawParams,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> ControlFlow<session::Completion, Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        O: session::raw::ReadHead<
                'input,
                'cursor,
                'fresh,
                FRESH,
                Self::Schema,
                Self::Storage,
                Self::Line,
            >,
        O::Head: session::Check<'d, Self::State, Self::Guard, Self::Method>
            + Borrow<Self::Input<O::Wire>>;

    /// # Safety
    /// The route owns the selected request layout, cursor and turn until dispatch consumes the head and body.
    unsafe fn run<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        const EMPTY: bool,
        const POLLED: bool,
        const REPEAT: bool,
        const Q: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        R,
        Zip,
        P,
        O,
    >(
        origin: O,
        end: field::End,
        mut fields: R::RawHeaders,
        params: R::RawParams,
        framing: framing::Admission,
        layout: request::Layout,
        response: Context,
        date: Self::Date<'_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        gzip: Zip,
        reserve: P,
        quota: [&mut u32; Q],
        maximum: usize,
        limits: &chunk::Limit,
        empty: Self::Tag,
        tag_fix: Self::Tag,
        tag_dyn: Self::Tag,
        mut native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> ControlFlow<session::Completion, Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self: Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema,
        P: session::raw::Reserve<'d, Q>,
        O: session::raw::ReadHead<'input, 'cursor, 'fresh, FRESH, R, Self::Storage, Self::Line>,
        O::Head: Borrow<session::raw::QueryInput<R, O::Wire>>,
        Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <R::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                Zip,
                P::Permit,
            >,
        for<'frame> Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <R::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
                Zip,
                P::Permit,
            >,
        for<'frame, 'ranges> Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <R::Body as flow::raw::Buffer<'d>>::Ranged<'frame, 'ranges, u32>,
                Zip,
                P::Permit,
            >,
    {
        let turn_ptr = ptr::from_mut(turn);
        let turn = unsafe { &mut *turn_ptr };
        let denied = 'head: {
            let mut proof = life.body(exchange);
            if CONNECT && response.connection() == Connection::Close {
                break 'head Rejection::Failed(wire::Failure::BadRequest);
            }
            let frame_in = match session::raw::admit_head::<EMPTY, R, O::Wire>(
                framing.body(),
                maximum,
                &mut fields,
                origin.head(),
                &mut proof,
            ) {
                Ok(body) => body,
                Err(reason) => break 'head reason,
            };
            let mut scan = Default::default();
            let (consumed, received) = if EMPTY {
                drop(proof);
                (start, Payload::Empty)
            } else {
                let progress = unsafe {
                    turn.receive.buffered::<
                        FRESH,
                        POLLED,
                        false,
                        Self::Tag,
                        Self::Request,
                        R,
                        session::raw::BufferedInput<'d, Self::Tag, R, conn::Id<'d, ID>, usize, ()>,
                        Self::Line,
                        O,
                        _,
                        _,
                    >(
                        &mut *state,
                        &origin,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        response,
                        exchange,
                        (),
                        start,
                        frame_in,
                        maximum,
                        limits,
                        &mut scan,
                        empty,
                        tag_fix,
                        tag_dyn,
                        (),
                        (),
                        proof,
                    )
                };
                match progress {
                    Ok(Some(complete)) => complete,
                    pending @ Ok(None) => {
                        drop(pending);
                        let (input, source) = origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life, id)
                        } else {
                            unsafe { turn.idle(state, input, native, life, id) }
                        });
                    }
                    Err(error) => break 'head error,
                }
            };
            return unsafe {
                body::dispatch::<
                    FRESH,
                    POLLED,
                    REPEAT,
                    Q,
                    FAMILY,
                    CONNECT,
                    OP,
                    Self,
                    R,
                    ID,
                    W,
                    L,
                    Zip,
                    P,
                    O,
                >(
                    origin, end, layout, params, fields, received, scan, start, consumed, maximum,
                    state, turn_ptr, life, id, exchange, response, app, date, gzip, reserve, quota,
                    native,
                )
            };
        };
        let (input, source) = origin.into_parts();
        ControlFlow::Break(unsafe {
            turn.reject(state, input, life, id, exchange, source, denied, native)
        })
    }

    /// # Safety
    /// The selected slot owns this route's complete head and parser layouts until dispatch ends.
    unsafe fn respond<
        'out,
        'a,
        'w,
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
        selected: slot::Occupied<
            '_,
            session::raw::BufferedInput<'d, Self::Tag, R, conn::Id<'d, ID>, B, Parser>,
        >,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        gzip: Zip,
        clock: &date::Clock,
        reserve: P,
        quota: [&mut u32; Q],
        empty: Self::Tag,
        mut native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> ControlFlow<session::Completion, Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        B: admit::Extent,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        Self: Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema,
        session::raw::HeadData<R, storage::Shared>:
            session::raw::Origin<R, Self::Storage, storage::Shared>,
        P: session::raw::Reserve<'d, Q>,
        Self: Execute<
                'env,
                'd,
                POLLED,
                false,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <R::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                Zip,
                P::Permit,
            >,
    {
        let mut storage = selected.into_uninit();
        let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
        let Some(complete) = (unsafe {
            turn.receive.resume::<Self::Tag, B, Parser, E, R, _, _>(
                &mut storage,
                progress,
                input,
                &mut turn.writer.output.reason,
                &mut turn.progress.body,
                life,
                exchange,
                empty,
            )
        }) else {
            drop(storage);
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        };
        let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
        let stamp = if Self::WANT_DATE {
            Some(clock.load())
        } else {
            None
        };
        let date = match &stamp {
            Some(stamp) => Some(stamp.as_bytes()),
            None => None,
        };
        let selected = storage.get_mut().as_mut_ptr();
        let Some(body) = (unsafe {
            session::raw::complete_parts::<Self::Tag, B, Parser, R, ID, W, Self::Frame, Self::Mode, L>(
                storage,
                complete.body_len,
                life,
                exchange,
                empty,
                &mut turn.writer.output.reason,
                turn.writer.checkpoint,
                &mut turn.writer.capture,
                &mut native,
            )
        }) else {
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        };
        let head: slot::Occupied<'_, session::raw::HeadData<R, storage::Shared>> = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.head).cast())
                .assume_init()
        };
        let target = match reserve.reserve(&quota) {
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
                turn.writer.rewind(&mut native);
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
        };
        let value = match flow::raw::Receiver::complete(body) {
            Ok(value) => value,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                body::reject_decode::<false, POLLED, _, _>(
                    life,
                    exchange,
                    (body, head),
                    &error,
                    &mut turn.writer.output.reason,
                );
                turn.writer.rewind(&mut native);
                drop(target);
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
        };
        unsafe {
            Self::execute::<false, false, storage::Shared, _, _>(
                native,
                head,
                value,
                input,
                Self::wire(&[]),
                state,
                turn,
                life,
                id,
                exchange,
                response,
                app,
                Self::date(date),
                gzip,
                quota,
                target,
                complete.consumed,
                0,
            )
        }
    }
}
