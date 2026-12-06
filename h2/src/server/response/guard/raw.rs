use crate::{
    conn::event,
    frame::numbers,
    server::{
        Connection, ParsedHead, RequestHead, Selected, app,
        task::{self, timers::Transitions},
    },
    stream,
};
use o3::{
    depot::{array::Index, queue::indexed::lanes::entry},
    mem::slot,
};
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::task::response::State,
    request,
    route::{self, guard},
};
use sark_http::{field::metadata::section::rules, method::Method};
use std::{convert::Infallible, mem, ops::ControlFlow, ptr};

pub trait Guarded: Sized {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error>;

    /// # Safety
    /// The selected row holds this body and the declared guarded and projected head layouts.
    unsafe fn guard_open<
        'd,
        'row,
        'value,
        I,
        Q,
        G,
        S,
        Tag: Copy,
        Prefix,
        O,
        F,
        E,
        Owner: Copy,
        M,
        P,
    >(
        selected: Selected<'row, 'value, I, O, 9>,
        method: &Method,
        next: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        I: task::raw::Incoming<'d>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: task::raw::Diagnostics<Owner, M, E, true>,
    {
        use crate::server::task::input::guard::raw::{check, project_request};
        let selected = match unsafe {
            check::<I, Q, Self, Prefix, Tag, G, S, O, F, E, Owner, M, P, false>(
                selected, method, app, ledger, carrier, turn,
            )
        } {
            Ok(selected) => selected,
            Err(control) => return control,
        };
        let selected = unsafe { project_request::<I, Q, Self, Prefix, Tag, O, 9>(selected, next) };
        selected.into_uninit();
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The selected row holds this body and the declared guarded and projected head layouts.
    unsafe fn check_duplex<'d, 'row, 'value, I, Q, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        input: Selected<'row, 'value, I, O, 9>,
        method: &Method,
        app: &S,
        next: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
    ) -> ControlFlow<numbers::ErrorCode>
    where
        I: task::raw::Incoming<'d, HeadTag = Tag, BodyTag = Tag, BodyState = State>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        use crate::server::{response::opening::raw::Duplex, task::input::guard::raw::check};
        type Next<'d, Tag, Q, B> = Duplex<'d, Tag, RequestHead<Q>, B>;
        const {
            assert!(size_of::<I>() >= size_of::<Next<'d, Tag, Q, Self>>());
            assert!(align_of::<I>() >= align_of::<Next<'d, Tag, Q, Self>>());
        }
        let input = match unsafe {
            check::<I, Q, Self, (), Tag, G, S, O, F, event::Retirement, Owner, M, P, true>(
                input, method, app, ledger, carrier, turn,
            )
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        let mut root = mem::ManuallyDrop::new(input.into_uninit());
        let metadata = root
            .as_mut_ptr()
            .cast::<entry::raw::Slot<'row, stream::Key, I, 9, true>>();
        let mut row = unsafe { metadata.as_ptr().read() };
        let target = row.as_mut_ptr().cast::<Next<'d, Tag, Q, Self>>();
        let previous = target.cast::<Duplex<'d, Tag, ParsedHead<Q>, Self>>();
        let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
        let head = <Q::Head as request::Read<Q>>::project(head);
        let nonempty =
            unsafe { ptr::addr_of!((*previous.as_ptr()).nonempty_content_length).read() };
        unsafe {
            ptr::copy(
                ptr::addr_of!((*previous.as_ptr()).body),
                ptr::addr_of_mut!((*target.as_ptr()).body),
                1,
            );
            ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
            ptr::addr_of_mut!((*target.as_ptr()).nonempty_content_length).write(nonempty);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
        }
        let call = exchange::Id::new(turn.owner, row.key());
        row.move_to_back(
            if carrier.protocol().queued() >= turn.limits.max_outbound_bytes {
                Index::at::<4>()
            } else {
                Index::at::<0>()
            },
        );
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        ControlFlow::Continue(())
    }
}

impl Guarded for () {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl Guarded for event::raw::Buf<'_> {
    fn release<O: credit::Origin, C: Copy, M: life::Mode<C, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        _: &mut credit::raw::Ledger<'_, O>,
        _: &mut M,
        _: exchange::Id<C, stream::Key>,
    ) -> Result<(), credit::Error> {
        drop(input);
        Ok(())
    }
}

impl<'d, C, P> Guarded for flow::raw::Receiver<'d, C, Infallible, Infallible, P>
where
    C: flow::raw::Codec<'d>,
    P: admit::Phase,
{
    fn release<O: credit::Origin, K: Copy, M: life::Mode<K, stream::Key>>(
        input: credit::raw::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mode: &mut M,
        call: exchange::Id<K, stream::Key>,
    ) -> Result<(), credit::Error> {
        input.release().try_abandon(ledger, &mut mode.body(call))
    }
}
