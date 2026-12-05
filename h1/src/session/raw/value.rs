use crate::{
    server::date,
    session::{self, Empty, extend, fragment},
    wire::{self, InputError, head::Header, parsing::Rejection, recv},
};
use core::{borrow::Borrow, num::NonZero, ops::ControlFlow, pin::Pin, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{buffer::storage, mem::slot};
use sark_core::{life::sequence, manifold::Content, route};
use sark_http::{
    field::head::Flags,
    h1::{
        codec::canned,
        field,
        head::{self, line, request::Fields},
    },
    preface::Prefix,
};

#[repr(C)]
pub struct Value<T, V> {
    pub tag: T,
    pub value: V,
}

impl<Tag: Copy, Source, Token, Raw: Copy, A: head::Admission + Copy, P>
    Value<Tag, Header<Source, Token, Raw, A, P, Flags>>
{
    pub fn scan<const NEGOTIATE: bool, Q, H, Line>(
        mut place: slot::raw::Vacant<'_, Self>,
        tag: Tag,
        request: &line::Request<&mut crate::Cursor<'_, '_>>,
        raw: &mut Raw,
        permit: &mut A,
        fields: &mut Fields,
        params: P,
    ) -> Result<Option<field::End>, head::Error<Q::Error, A::Error>>
    where
        Q: route::Schema<RawParams = P, RawHeaders = Raw>,
        H: wire::raw::Storage<Q, Line, Source = Source, Token = Token>,
        Source: From<line::Request<recv::Buffer>>
            + for<'a, 'b, 'p> TryFrom<
                (&'a line::Request<&'b [u8], &'p line::Parts>, NonZero<usize>),
                Error = H::CaptureError,
            >,
        Token: Default,
    {
        let view = request.owner().view();
        let bytes = view.as_slice();
        let line = request.request();
        let mut cursor = field::Cursor::after(&line, 128).map_err(head::Error::Syntax)?;
        let mut flags = Flags::default();
        let end = cursor.scan::<Q, A, NEGOTIATE>(
            raw,
            permit,
            fields,
            &mut flags,
            bytes,
            line.version(),
        )?;
        if end.is_some() {
            return Ok(end);
        }
        let source: H::Source = if H::CAPTURE_WIRE {
            let capacity = NonZero::new(bytes.len()).unwrap_or(NonZero::<usize>::MIN);
            let snapshot: line::Request<recv::Buffer> = line.try_snapshot(capacity)?;
            snapshot.into()
        } else {
            TryFrom::try_from((&line, NonZero::<usize>::MIN))
                .map_err(Into::<storage::AllocError>::into)?
        };
        let mut token = H::Token::default();
        if let Err(error) = H::pending::<A::Error>(&mut token, bytes, 0, cursor.field_start()) {
            drop(source);
            drop(token);
            return Err(error);
        }
        let selected = place.get_mut().as_mut_ptr();
        unsafe {
            ptr::addr_of_mut!((*selected).value).write(Header {
                source,
                token,
                raw: *raw,
                admission: *permit,
                canonical: *fields,
                flags,
                cursor,
                params,
            });
            ptr::addr_of_mut!((*selected).tag).write(tag);
        }
        Ok(None)
    }

    /// # Safety
    /// The root must admit this route's layouts. A resident header owns its slot; pass the empty tag.
    /// A local header requires a disjoint vacant slot and its header tag.
    pub unsafe fn read<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'env,
        'd,
        'out,
        'a,
        'w,
        const NEGOTIATE: bool,
        const RESIDENT: bool,
        const OP: usize,
        ID,
        W,
        L,
        D,
    >(
        core: Pin<&mut D>,
        mut header: slot::Occupied<'_, Header<Source, Token, Raw, A, P, Flags>>,
        input: &'input mut crate::Cursor<'cursor, 'fresh>,
        tag: Tag,
        state: *mut D::Request,
        turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        app: &'env D::State,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        'd: 'a + 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::raw::Head<'env, 'd, ID, W, L, OP, Tag = Tag, Admission = A>,
        D::Schema: route::Schema<RawParams = P, RawHeaders = Raw>,
        D::Storage: wire::raw::Storage<D::Schema, D::Line, Source = Source, Token = Token>,
        Source:
            session::Check<'d, D::State, D::Guard, D::Method> + Borrow<D::Input<recv::Buffer>>,
        (Source, &'input mut crate::Cursor<'cursor, 'fresh>): session::raw::ReadHead<
                'input,
                'cursor,
                'fresh,
                false,
                D::Schema,
                D::Storage,
                D::Line,
                Wire = recv::Buffer,
                Head = Source,
            >,
        wire::Failure: From<A::Error>,
    {
        let selected = state.cast::<Self>();
        let base = header.cursor.next();
        let end = match <D::Storage as wire::raw::Storage<D::Schema, D::Line>>::resume::<A, NEGOTIATE>(
            header.get_mut(),
            input.as_ref(),
            base,
        ) {
            Ok(Some(end)) => end,
            Ok(None) => {
                if RESIDENT {
                    header.into_uninit();
                } else {
                    unsafe {
                        ptr::addr_of_mut!((*selected).value).write(header.into_inner());
                        ptr::addr_of_mut!((*selected).tag).write(tag);
                    }
                }
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, life, id)
                });
            }
            Err(error) => {
                if RESIDENT {
                    unsafe { ptr::addr_of_mut!((*selected).tag).write(tag) };
                }
                drop(header);
                return ControlFlow::Break(unsafe {
                    turn.reject_head(state, input, life, id, (), error, native)
                });
            }
        };
        input.consume_max(end.wire_len().get() as usize - base);
        if RESIDENT {
            unsafe { ptr::addr_of_mut!((*selected).tag).write(tag) };
        }
        let Header {
            source,
            token,
            raw,
            admission: permit,
            canonical: canon,
            params,
            ..
        } = header.into_inner();
        drop(token);
        unsafe {
            D::finish_head::<false, _>(
                core,
                (source, input),
                end,
                raw,
                permit,
                canon,
                params,
                state,
                turn,
                life,
                clock,
                id,
                app,
                native,
            )
        }
    }
}

impl<Tag: Copy> Value<Tag, recv::Buffer> {
    /// # Safety
    /// State is the original Line variant with the supplied tag and Value layout.
    pub unsafe fn resume<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
        app: Pin<&mut D>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut D::Request,
        turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        let selected = state.cast::<Value<Tag, recv::Buffer>>();
        let Value { tag, value: source } = unsafe { &mut *selected };
        let reason = 'read: {
            let fragment = match fragment(source.as_ref(), input.as_ref()) {
                Ok(fragment) => fragment,
                Err(error) => break 'read error,
            };
            match extend(source, fragment) {
                Err(error) => error,
                Ok(false) => {
                    return ControlFlow::Break(unsafe {
                        turn.pause_head(state, input, native, life, id)
                    });
                }
                Ok(true) => {
                    let consumed = fragment.len();
                    *tag = empty;
                    let source = unsafe { ptr::read(source) };
                    return unsafe {
                        Self::route(
                            app, source, consumed, input, state, turn, life, clock, id, native,
                        )
                    };
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(source);
        }
        ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, life, id) })
    }

    unsafe fn route<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
        app: Pin<&mut D>,
        source: recv::Buffer,
        consumed: usize,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut D::Request,
        turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        match line::Request::try_parse(source, D::METHODS) {
            Ok(ControlFlow::Continue(request)) => {
                input.consume_max(consumed);
                app.route_stored(
                    request,
                    input,
                    unsafe { &mut *state },
                    turn,
                    life,
                    clock,
                    id,
                    native,
                )
            }
            error => {
                drop(error);
                ControlFlow::Break(unsafe {
                    turn.reject_line(
                        state,
                        input,
                        Rejection::Close(canned::BAD_REQUEST),
                        native,
                        life,
                        id,
                    )
                })
            }
        }
    }
}

impl<Tag: Copy> Value<Tag, Prefix> {
    /// # Safety
    /// State is the original Prefix variant with this tag and Value layout.
    pub unsafe fn resume<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
        app: Pin<&mut D>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut D::Request,
        turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
    >
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        let selected = state.cast::<Value<Tag, Prefix>>();
        let Value { tag, value: prefix } = unsafe { &mut *selected };
        let bytes = prefix.as_ref();
        let reason = 'read: {
            if line::try_partial(bytes).is_err() {
                break 'read Rejection::Close(canned::BAD_REQUEST);
            }
            let fragment = match fragment(bytes, input.as_ref()) {
                Ok(fragment) => fragment,
                Err(error) => break 'read error,
            };
            let capacity =
                NonZero::new(bytes.len() + fragment.len()).unwrap_or(NonZero::<usize>::MIN);
            let mut source = match recv::Buffer::try_copy(bytes, capacity) {
                Ok(source) => source,
                Err(error) => {
                    break 'read Rejection::Failed(wire::Failure::Input(InputError::Storage(
                        error,
                    )));
                }
            };
            match extend(&mut source, fragment) {
                Err(error) => {
                    drop(source);
                    error
                }
                Ok(done) => {
                    let consumed = fragment.len();
                    *tag = empty;
                    unsafe {
                        ptr::drop_in_place(prefix);
                    }
                    if done {
                        return unsafe {
                            Value::<Tag, recv::Buffer>::route(
                                app, source, consumed, input, state, turn, life, clock, id, native,
                            )
                        };
                    }
                    session::Request::pending_line(unsafe { &mut *state }, source);
                    return ControlFlow::Break(unsafe {
                        turn.pause_head(state, input, native, life, id)
                    });
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(prefix);
        }
        ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, life, id) })
    }
}
