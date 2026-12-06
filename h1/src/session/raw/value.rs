use crate::{
    session::{self, extend, fragment},
    wire::{self, InputError, head::Header, parsing::Rejection, recv::BODY_CAPACITY},
};
use core::{borrow::Borrow, num::NonZero, ops::ControlFlow, pin::Pin, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::buffer::bytes::window::Snapshot;
use o3::{buffer::storage, mem::slot};
use sark_core::{life::sequence, route};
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

impl<Tag: Copy, Q: route::Schema, H: wire::raw::Storage<Q, Line>, Line, A: head::Admission + Copy>
    Value<Tag, Header<Q, H, Line, A>>
{
    pub fn scan<const NEGOTIATE: bool>(
        mut place: slot::raw::Vacant<'_, Self>,
        tag: Tag,
        request: &line::Request<&mut crate::Cursor<'_, '_>>,
        raw: &mut Q::RawHeaders,
        permit: &mut A,
        fields: &mut Fields,
        params: Q::RawParams,
    ) -> Result<Option<field::End>, head::Error<Q::Error, A::Error>> {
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
            let snapshot: line::Request<Snapshot<BODY_CAPACITY>> = line.try_snapshot(capacity)?;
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
        mut header: slot::Occupied<'_, Header<Q, H, Line, A>>,
        input: &'input mut crate::Cursor<'cursor, 'fresh>,
        tag: Tag,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::raw::Head<
                'env,
                'd,
                ID,
                W,
                L,
                OP,
                Tag = Tag,
                Admission = A,
                Schema = Q,
                Storage = H,
                Line = Line,
            >,
        H::Source: session::Check<'d, D::State, D::Guard, D::Method>
            + Borrow<D::Input<Snapshot<BODY_CAPACITY>>>,
        (H::Source, &'input mut crate::Cursor<'cursor, 'fresh>): session::raw::ReadHead<
                'input,
                'cursor,
                'fresh,
                false,
                Q,
                H,
                Line,
                Wire = Snapshot<BODY_CAPACITY>,
                Head = H::Source,
            >,
        wire::Failure: From<A::Error>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let selected = state.cast::<Self>();
        let base = header.cursor.next();
        let end = match header.get_mut().resume::<NEGOTIATE>(input.as_ref()) {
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
                    turn.pause_head(&*state, input, native, life)
                });
            }
            Err(error) => {
                if RESIDENT {
                    unsafe { ptr::addr_of_mut!((*selected).tag).write(tag) };
                }
                drop(header);
                return ControlFlow::Break(unsafe {
                    turn.reject_head(state, input, life, (), error, native)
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
                session::raw::Scanned {
                    end,
                    fields: raw,
                    params,
                    permit,
                    canonical: canon,
                },
                state,
                turn,
                life,
                native,
            )
        }
    }
}

impl<Tag: Copy> Value<Tag, Snapshot<BODY_CAPACITY>> {
    /// # Safety
    /// State is the original Line variant with the supplied tag and Value layout.
    pub unsafe fn resume<'out, 'a, 'w, 'd, ID, W, L, D>(
        app: Pin<&mut D>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let selected = state.cast::<Value<Tag, Snapshot<BODY_CAPACITY>>>();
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
                        turn.pause_head(&*state, input, native, life)
                    });
                }
                Ok(true) => {
                    let consumed = fragment.len();
                    *tag = empty;
                    let source = unsafe { ptr::read(source) };
                    return unsafe { Self::route(app, source, consumed, input, scope, native) };
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(source);
        }
        ControlFlow::Break(unsafe { turn.reject_line(&mut *state, input, reason, native, life) })
    }

    unsafe fn route<'out, 'a, 'w, 'd, ID, W, L, D>(
        app: Pin<&mut D>,
        source: Snapshot<BODY_CAPACITY>,
        consumed: usize,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        match line::Request::try_parse(source, D::METHODS) {
            Ok(ControlFlow::Continue(request)) => {
                input.consume_max(consumed);
                app.route_stored(request, input, unsafe { &mut *state }, turn, life, native)
            }
            error => {
                drop(error);
                ControlFlow::Break(unsafe {
                    turn.reject_line(
                        &mut *state,
                        input,
                        Rejection::Close(canned::BAD_REQUEST),
                        native,
                        life,
                    )
                })
            }
        }
    }
}

impl<Tag: Copy> Value<Tag, Prefix> {
    /// # Safety
    /// State is the original Prefix variant with this tag and Value layout.
    pub unsafe fn resume<'out, 'a, 'w, 'd, ID, W, L, D>(
        app: Pin<&mut D>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
        D: session::Dispatch<'d, ID, W, L>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let selected = state.cast::<Value<Tag, Prefix>>();
        let Value { tag, value: prefix } = unsafe { &mut *selected };
        let bytes = prefix.as_ref();
        let reason = 'read: {
            if line::Request::try_partial(bytes).is_err() {
                break 'read Rejection::Close(canned::BAD_REQUEST);
            }
            let fragment = match fragment(bytes, input.as_ref()) {
                Ok(fragment) => fragment,
                Err(error) => break 'read error,
            };
            let capacity =
                NonZero::new(bytes.len() + fragment.len()).unwrap_or(NonZero::<usize>::MIN);
            let mut source = match Snapshot::<BODY_CAPACITY>::try_copy(bytes, capacity) {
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
                            Value::<Tag, Snapshot<BODY_CAPACITY>>::route(
                                app, source, consumed, input, scope, native,
                            )
                        };
                    }
                    session::Request::pending_line(unsafe { &mut *state }, source);
                    return ControlFlow::Break(unsafe {
                        turn.pause_head(&*state, input, native, life)
                    });
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(prefix);
        }
        ControlFlow::Break(unsafe { turn.reject_line(&mut *state, input, reason, native, life) })
    }
}
