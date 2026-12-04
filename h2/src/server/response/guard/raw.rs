use crate::{
    ServerRole,
    conn::{event, machine},
    frame::numbers,
    server::{
        self, ParsedHead, RequestHead, app,
        task::{self, timers::Transitions},
    },
    stream,
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::array::Index,
    mem::slot,
};
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    life::{self, exchange},
    manifold::{schedule::Entry, task::response::State},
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
        const N: usize,
        const TASK: bool,
        const LOCAL: bool,
    >(
        selected: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, N>>, O>,
        method: &Method,
        next: Tag,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut machine::Connection<
            'd,
            ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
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
        P: task::raw::Diagnostics<Owner, M, E, TASK>,
    {
        use crate::server::task::input::guard::raw::{check, project_request};
        if !TASK
            && (carrier.queued() >= limits.max_outbound_bytes
                || !carrier.streams().headers().is_ready())
        {
            let mut metadata = mem::ManuallyDrop::new(selected.into_uninit());
            let mut row = unsafe { metadata.as_mut_ptr().as_mut().assume_init_read() };
            row.move_to_back(Index::at::<4>());
            return ControlFlow::Continue(());
        }
        let selected = match unsafe {
            check::<I, Q, Self, Prefix, Tag, G, S, O, F, E, Owner, M, P, N, TASK, LOCAL, false>(
                selected, method, app, ledger, carrier, owner, mode, report,
            )
        } {
            Ok(selected) => selected,
            Err(control) => return control,
        };
        let selected = unsafe { project_request::<I, Q, Self, Prefix, Tag, O, N>(selected, next) };
        drop(selected.into_uninit());
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The selected row holds this body and the declared guarded and projected head layouts.
    unsafe fn check_duplex<'d, 'row, 'value, I, Q, G, S, Tag: Copy, O, F, Owner: Copy, M, P>(
        input: credit::raw::Loan<slot::Occupied<'value, Entry<'row, stream::Key, I, 9>>, O>,
        method: &Method,
        app: &S,
        next: Tag,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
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
            check::<
                I,
                Q,
                Self,
                (),
                Tag,
                G,
                S,
                O,
                F,
                event::Retirement,
                Owner,
                M,
                P,
                9,
                true,
                false,
                true,
            >(input, method, app, ledger, carrier, owner, mode, report)
        } {
            Ok(input) => input,
            Err(control) => return control,
        };
        let mut root = mem::ManuallyDrop::new(input.into_uninit());
        let metadata = root.as_mut_ptr().cast::<Entry<'row, stream::Key, I, 9>>();
        let mut row = unsafe { metadata.as_ptr().read() };
        let target = row.as_mut_ptr().cast::<Next<'d, Tag, Q, Self>>();
        let previous = target.cast::<Duplex<'d, Tag, ParsedHead<Q>, Self>>();
        let head = unsafe { ptr::addr_of!((*previous.as_ptr()).head).read() };
        let head = <Q::Head as request::Read<Q>>::project(head);
        let length = unsafe { ptr::addr_of!((*previous.as_ptr()).content_length).read() };
        unsafe {
            ptr::copy(
                ptr::addr_of!((*previous.as_ptr()).body),
                ptr::addr_of_mut!((*target.as_ptr()).body),
                1,
            );
            ptr::addr_of_mut!((*target.as_ptr()).head).write(head);
            ptr::addr_of_mut!((*target.as_ptr()).content_length).write(length);
            ptr::addr_of_mut!((*target.as_ptr()).tag).write(next);
        }
        let call = exchange::Id::new(owner, row.key());
        row.move_to_back(if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        });
        if let Some(observer) = mode.observer() {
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

impl Guarded for event::Buf<'_> {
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
