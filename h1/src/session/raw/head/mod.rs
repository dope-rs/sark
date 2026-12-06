mod admission;
mod body;
pub(in crate::session) use admission::Consumption;
pub use admission::{Parsed, RequestScope, Resources, Scanned};
mod execute;

use crate::{
    server::deadline,
    session::{self, Native, Turn},
    wire::{
        self,
        body::{Complete, Payload},
        head::Connection,
        parsing::Rejection,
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
    life::sequence,
    route::{self, guard},
};
use sark_http::{
    h1::{chunk, framing, head},
    request,
};

type BufferedRequest<'d, Tag, R, ID, B, Parser> =
    session::raw::BufferedInput<'d, Tag, R, conn::Id<'d, ID>, B, Parser>;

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
    const EMPTY_TAG: Self::Tag;
    const FIXED_TAG: Self::Tag;
    const CHUNKED_TAG: Self::Tag;
    const LIMIT: &'static chunk::Limit;

    fn input_route<T>(fixed: T, chunked: T) -> session::raw::InputRoute<Self::Tag, T> {
        session::raw::InputRoute {
            limits: Self::LIMIT,
            empty: Self::EMPTY_TAG,
            fixed: (Self::FIXED_TAG, fixed),
            chunked: (Self::CHUNKED_TAG, chunked),
        }
    }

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
        scanned: Scanned<
            <Self::Schema as request::Fields>::RawHeaders,
            <Self::Schema as route::Schema>::RawParams,
            Self::Admission,
        >,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self, ID, W, L>,
        life: &mut L,
        native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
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
        mut parsed: Parsed<O, R::RawHeaders, R::RawParams>,
        framing: framing::Admission,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        message: super::Message<conn::Id<'d, ID>, ()>,
        resources: Resources<'env, '_, Self::State, Self::Date<'_>, Zip, P, Q>,
        maximum: usize,
        mut native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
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
        let state = scope.state;
        let turn_ptr = scope.turn;
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let response = message.response;
        let turn = unsafe { &mut *turn_ptr };
        let denied = 'head: {
            let mut proof = life.body(exchange);
            if CONNECT && response.connection() == Connection::Close {
                break 'head Rejection::Failed(wire::Failure::BadRequest);
            }
            let frame_in = match session::raw::admit_head::<EMPTY, R, O::Wire>(
                framing.body(),
                maximum,
                &mut parsed.fields,
                parsed.origin.head(),
                &mut proof,
            ) {
                Ok(body) => body,
                Err(reason) => break 'head reason,
            };
            let mut scan = Default::default();
            let (consumed, received) = if EMPTY {
                drop(proof);
                let start = if FRESH {
                    parsed.end.wire_len().get() as usize
                } else {
                    0
                };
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
                        BufferedRequest<'d, Self::Tag, R, ID, usize, ()>,
                        Self::Line,
                        O,
                        _,
                        _,
                    >(
                        &mut *state, &parsed, message, super::Decode { frame: frame_in, scan: &mut scan }, Self::input_route((), ()), proof,
                    )
                };
                match progress {
                    Ok(Some(complete)) => complete,
                    pending @ Ok(None) => {
                        drop(pending);
                        let (input, source) = parsed.origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life)
                        } else {
                            unsafe { turn.idle(state, input, native, life) }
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
                    parsed,
                    body::Received {
                        payload: received,
                        scan,
                        consumed,
                    },
                    maximum,
                    scope,
                    message,
                    resources,
                    native,
                )
            };
        };
        let (input, source) = parsed.origin.into_parts();
        ControlFlow::Break(unsafe { scope.reject(input, exchange, source, denied, native) })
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
        selected: slot::Occupied<'_, BufferedRequest<'d, Self::Tag, R, ID, B, Parser>>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        resources: Resources<'env, '_, Self::State, (), Zip, P, Q>,
        mut native: Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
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
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let mut storage = selected.into_uninit();
        let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
        let Some(complete) = (unsafe {
            turn.resume_input::<Self::Tag, B, Parser, E, R, _>(
                &mut storage,
                progress,
                input,
                life,
                exchange,
                Self::EMPTY_TAG,
            )
        }) else {
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
        };
        let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
        let stamp = if Self::WANT_DATE {
            Some(turn.clock.load())
        } else {
            None
        };
        let date = stamp.as_ref().map(|stamp| stamp.as_bytes());
        let selected = storage.get_mut().as_mut_ptr();
        let Some(body) = (unsafe {
            session::raw::complete_parts::<
                Self::Tag,
                B,
                Parser,
                R,
                ID,
                W,
                Self::Frame,
                Self::Mode,
                L,
                _,
            >(
                storage,
                complete.body_len,
                life,
                exchange,
                Self::EMPTY_TAG,
                &mut turn.writer,
                &mut native,
            )
        }) else {
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
        };
        let head: slot::Occupied<'_, session::raw::HeadData<R, storage::Shared>> = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.head).cast())
                .assume_init()
        };
        let target = match resources.stream.reserve(&resources.quota) {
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
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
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
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
            }
        };
        unsafe {
            Self::execute::<false, false, storage::Shared, _, _>(
                native,
                head,
                value,
                Consumption {
                    input,
                    wire: Self::wire(&[]),
                    consumed: complete.consumed,
                    discard: 0,
                },
                scope,
                super::Message {
                    exchange,
                    response,
                    id: (),
                },
                Resources {
                    app: resources.app,
                    date: Self::date(date),
                    gzip: resources.gzip,
                    stream: target,
                    quota: resources.quota,
                },
            )
        }
    }
}
