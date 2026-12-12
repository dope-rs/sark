use crate::{
    frame::ErrorCode,
    manifold::{
        self, Phase,
        requests::{self, Error},
        server::{
            self,
            lane::Plan,
            rotation,
            task::ingress::{self, head},
        },
    },
};
use dope::core::driver::schedule::{clock, ready};
use dope_quic::{conn::scope, stream::Retain, wire::stream};
use o3::mem::slot;
use sark_core::{
    body,
    life::{self, Event, Mode as _, Outcome, exchange},
    manifold::{
        stream::Boundary,
        task::response::{self, State::Complete},
    },
};
use std::{
    marker::PhantomData,
    mem::{align_of, size_of},
    ops::ControlFlow,
    pin::Pin,
    ptr,
};

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = (), B = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Streaming(T),
    Initial(R, T),
    Chunk(B, T),
    FinalChunk(B, T),
    Finishing,
    Response(R),
    Closing(R),
    Stopped,
}

const _: [(); 1] = [(); size_of::<Entry>()];
const _: [(); 1] = [(); align_of::<Entry>()];

impl<I, C, D, T, R, B> Entry<I, C, D, T, R, B> {
    pub(in crate::manifold) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_)
            | Self::Streaming(_)
            | Self::Initial(..)
            | Self::Chunk(..)
            | Self::FinalChunk(..)
            | Self::Finishing => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }

    pub(in crate::manifold::server::raw) unsafe fn release<'a, 'd, A, O, K, const ID: u8>(
        place: *mut Self,
        app: Pin<&mut A>,
        life: &mut O,
        flow: exchange::Id<K, stream::Id>,
    ) -> Option<slot::Occupied<'a, R>>
    where
        A: server::raw::Application<'d, ID, Task = T>,
        O: life::Mode<K, stream::Id>,
        K: Copy,
    {
        match unsafe { &mut *place } {
            Self::Active(task) => {
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { server::raw::stop(place) };
                let _ = A::discard_task(app, task);
                life.observe(Event::TaskCancelled(flow));
                None
            }
            Self::Streaming(task) => {
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { server::raw::stop(place) };
                let _ = A::discard_task(app, task);
                None
            }
            Self::Initial(initial, task) => {
                let task = unsafe { ptr::from_mut(task).read() };
                let initial = unsafe { server::raw::take_slot(place, initial) };
                let _ = A::discard_task(app, task);
                Some(initial)
            }
            Self::Chunk(chunk, task) | Self::FinalChunk(chunk, task) => {
                let task = unsafe { ptr::from_mut(task).read() };
                let chunk = unsafe { server::raw::take_slot(place, chunk) };
                let _ = A::discard_task(app, task);
                drop(chunk);
                None
            }
            Self::Response(initial) | Self::Closing(initial) => {
                Some(unsafe { server::raw::take_slot(place, initial) })
            }
            Self::Finishing => {
                unsafe { server::raw::stop(place) };
                None
            }
            Self::Reserved
            | Self::Incoming(_)
            | Self::Responding(_)
            | Self::Duplex(_)
            | Self::Stopped => None,
        }
    }
}

impl Entry {
    pub(in crate::manifold) fn drive<'scope, 'd, X, L, const ID: u8>(
        state: &mut server::Session<'d, X::App, ID, L, X::Timers, X::Retention>,
        mut app: Pin<&mut X::App>,
        life: &mut X::Mode,
        conn: &mut scope::Access<'scope, 'd, ID, X::Recv>,
        handle: X::Conn,
        now: clock::Moment<'d>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        X: Plan<'d, ID>,
        L: rotation::Policy<'d>,
        X::Recv: Retain<'d>,
    {
        use crate::manifold::server::raw::{Application, Duplex, body::send_chunk};
        use requests::Id;

        let Some(mut live) = state.requests.entries.front::<false>() else {
            return ControlFlow::Continue(None);
        };
        let mut native = head::Head::<X, ID> {
            h3: &mut state.h3,
            deadline: &mut state.deadline,
            clock: &state.clock,
            life: &mut *life,
            conn: &mut *conn,
            handle,
            now,
        };
        let slot = live.slot;
        let root = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let id;
        let flush = 'poll: {
            'updated: {
                let outcome = 'send: {
                    let entry = unsafe { &mut *root };
                    let last = matches!(entry, Entry::FinalChunk(..));
                    let (initial, closing) = match entry {
                        Entry::Incoming(input) => {
                            let input = ptr::from_mut(input);
                            return state.requests.body_credit.scope(|mut ledger| {
                                let input = unsafe { ledger.bind_mut(&mut *input) };
                                unsafe { server::raw::stop(root) };
                                let input = unsafe { input.into_slot() };
                                let root = server::raw::Input {
                                    live,
                                    slot,
                                    origin: PhantomData,
                                };
                                X::App::poll_input(
                                    app.as_mut(),
                                    server::raw::Receiver { root, body: input },
                                    &mut ledger,
                                    &mut native,
                                    body::DEFAULT_BUILD_STEP_BUDGET,
                                    parent,
                                )
                            });
                        }

                        Entry::Duplex(duplex) => {
                            break 'poll unsafe {
                                Duplex::step(live, ptr::from_mut(duplex), &mut native)
                            };
                        }

                        Entry::Reserved | Entry::Stopped => {
                            manifold::close_connection_scoped(native.conn, Error::Dispatch.code());
                            return ControlFlow::Break(());
                        }
                        Entry::Initial(initial, owner) => {
                            id = Id::from_entry(
                                unsafe { ptr::addr_of!((*slot).identity).read() },
                                live.key,
                            );
                            let cancel = ingress::cancelled(&mut native, id);
                            let task = unsafe { ptr::from_mut(owner).read() };
                            let initial = unsafe { server::raw::take_slot(root, initial) };
                            if !matches!(cancel, Ok(false)) {
                                let _ = X::App::discard_task(app.as_mut(), task);
                                drop(initial);
                                break 'poll live.finish(
                                    &mut native,
                                    id,
                                    false,
                                    Ok(Outcome::Cancelled),
                                    cancel.err(),
                                );
                            }
                            let outcome = match native.send(initial, id) {
                                Ok(ControlFlow::Break(owner)) => {
                                    unsafe {
                                        Self::hold_task::<true, _, _>(
                                            root.cast(),
                                            owner,
                                            task,
                                            Entry::Initial((), ()),
                                        )
                                    };
                                    live.queue::<true, false>();
                                    break 'updated;
                                }
                                Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
                                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                                    if X::App::resume(app.as_mut(), &task).is_continue() {
                                        unsafe { root.write(Entry::Streaming(task)) };
                                        live.idle();
                                        break 'updated;
                                    }
                                    Err(ErrorCode::Internal)
                                }
                                Err(code) => Err(code),
                            };
                            let _ = X::App::discard_task(app.as_mut(), task);
                            break 'send outcome;
                        }
                        Entry::Response(initial) => (initial, false),
                        Entry::Closing(initial) => (initial, true),
                        Entry::Responding(code) => {
                            id = Id::from_entry(
                                unsafe { ptr::addr_of!((*slot).identity).read() },
                                live.key,
                            );
                            let cancel = ingress::cancelled(&mut native, id);
                            if !matches!(cancel, Ok(false)) {
                                unsafe { server::raw::stop(root) };
                                break 'poll live.finish(
                                    &mut native,
                                    id,
                                    true,
                                    Ok(Outcome::Cancelled),
                                    cancel.err(),
                                );
                            }
                            let code = *code;
                            unsafe { server::raw::stop(root) };
                            let method = unsafe { ptr::addr_of!((*slot).method).read() };
                            break 'poll match native.status(
                                unsafe { server::raw::vacant(root.cast()) },
                                id,
                                method,
                                code,
                            ) {
                                Ok(initial) => unsafe {
                                    live.send_reply::<true, X>(
                                        root.cast(),
                                        id,
                                        initial,
                                        true,
                                        &mut native,
                                    )
                                },
                                Err(code) => live.finish(&mut native, id, true, Err(code), None),
                            };
                        }
                        Entry::Chunk(value, owner) | Entry::FinalChunk(value, owner) => {
                            id = Id::from_entry(
                                unsafe { ptr::addr_of!((*slot).identity).read() },
                                live.key,
                            );
                            let cancel = ingress::cancelled(&mut native, id);
                            if !matches!(cancel, Ok(false)) {
                                let owner = unsafe { ptr::from_mut(owner).read() };
                                let chunk = unsafe { server::raw::take_slot(root, value) };
                                let _ = X::App::discard_task(app.as_mut(), owner);
                                drop(chunk);
                                break 'poll live.finish(
                                    &mut native,
                                    id,
                                    false,
                                    Ok(Outcome::Cancelled),
                                    cancel.err(),
                                );
                            }
                            let task = unsafe { ptr::from_mut(owner).read() };
                            let owner = unsafe { server::raw::take_slot(root, value) };
                            let boundary = if last { Boundary::End } else { Boundary::More };
                            match send_chunk(
                                native.h3.h3_mut(),
                                native.life,
                                handle,
                                id,
                                (owner, boundary),
                            ) {
                                Ok(ControlFlow::Break((owner, boundary))) => {
                                    unsafe {
                                        Self::hold_task::<true, _, _>(
                                            root.cast(),
                                            owner,
                                            task,
                                            Self::chunk(boundary),
                                        )
                                    };
                                    live.queue::<true, false>();
                                    break 'updated;
                                }
                                Err(code) => {
                                    let _ = X::App::discard_task(app.as_mut(), task);
                                    break 'send Err(code);
                                }
                                Ok(ControlFlow::Continue(())) if last => {
                                    break 'send if X::App::discard_task(app.as_mut(), task)
                                        .is_continue()
                                    {
                                        Ok(Outcome::Completed)
                                    } else {
                                        Err(ErrorCode::Internal)
                                    };
                                }
                                Ok(ControlFlow::Continue(())) => {}
                            }
                            if X::App::resume(app.as_mut(), &task).is_continue() {
                                unsafe { root.write(Entry::Streaming(task)) };
                                live.idle();
                                break 'updated;
                            }
                            let _ = X::App::discard_task(app.as_mut(), task);
                            break 'send Err(ErrorCode::Internal);
                        }
                        Entry::Finishing => {
                            let id = live.id();
                            break 'poll live.end_body::<true, X>(id, true, &mut native);
                        }
                        Entry::Active(owner) => {
                            id = Id::from_entry(
                                unsafe { ptr::addr_of!((*slot).identity).read() },
                                live.key,
                            );
                            let flow = exchange::Id::new(native.handle, id.stream_id());
                            let cancel = ingress::cancelled(&mut native, id);
                            let outcome = if !matches!(cancel, Ok(false)) {
                                Ok(Outcome::Cancelled)
                            } else {
                                Err(ErrorCode::Internal)
                            };
                            let owner = unsafe { ptr::from_mut(owner).read() };
                            unsafe { server::raw::stop(root) };
                            let _ = X::App::discard_task(app.as_mut(), owner);
                            native.life.observe(Event::TaskCancelled(flow));
                            break 'poll live.finish(&mut native, id, false, outcome, cancel.err());
                        }
                        Entry::Streaming(owner) => {
                            id = Id::from_entry(
                                unsafe { ptr::addr_of!((*slot).identity).read() },
                                live.key,
                            );
                            let cancel = ingress::cancelled(&mut native, id);
                            let outcome = if !matches!(cancel, Ok(false)) {
                                Ok(Outcome::Cancelled)
                            } else {
                                Err(ErrorCode::Internal)
                            };
                            let owner = unsafe { ptr::from_mut(owner).read() };
                            unsafe { server::raw::stop(root) };
                            let _ = X::App::discard_task(app.as_mut(), owner);
                            break 'poll live.finish(&mut native, id, false, outcome, cancel.err());
                        }
                    };
                    id =
                        Id::from_entry(unsafe { ptr::addr_of!((*slot).identity).read() }, live.key);
                    let initial = unsafe { server::raw::take_slot(root, initial) };
                    break 'poll unsafe {
                        live.publish::<true, X>(root.cast(), id, initial, closing, &mut native)
                    };
                };
                break 'poll live.finish(&mut native, id, false, outcome, None);
            }
            native.flow()
        };
        if flush.is_continue() {
            state.flush_h3(life, conn, handle);
        }
        ControlFlow::Break(())
    }
    pub(in crate::manifold::server::raw) fn chunk(boundary: Boundary) -> Self {
        match boundary {
            Boundary::More => Self::Chunk((), ()),
            Boundary::End => Self::FinalChunk((), ()),
        }
    }

    pub(super) unsafe fn hold<const RESIDENT: bool, T>(tag: *mut u8, value: slot::Occupied<'_, T>) {
        if RESIDENT {
            value.into_uninit();
        } else {
            unsafe { server::raw::vacant::<T>(tag) }
                .get_mut()
                .write(value.into_inner());
        }
    }

    /// # Safety
    /// The entry has the supplied variant's payload and task types. A resident payload is in place.
    pub(in crate::manifold::server::raw) unsafe fn hold_task<const RESIDENT: bool, T, S>(
        tag: *mut u8,
        response: slot::Occupied<'_, T>,
        task: S,
        variant: Entry,
    ) {
        unsafe {
            Self::hold::<RESIDENT, _>(tag, response);
            ptr::addr_of_mut!((*tag.cast::<server::raw::Payload<T, S>>()).other).write(task);
            tag.cast::<Entry>().write(variant);
        }
    }
}
