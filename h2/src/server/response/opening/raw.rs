use crate::{
    ServerRole,
    conn::{Error, event, machine},
    frame::numbers,
    server::{
        self, ParsedHead, RequestHead, app, payload,
        response::{self, Head},
        task::{self, timers::Transitions},
    },
    stream,
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::{array::Index, queue::indexed::lanes::entry},
};
use sark_core::{
    body::{credit, flow},
    deadline::timeline::Transition,
    duplex::{self, input},
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, Records, Runtime, Vacancy},
        stream::Boundary,
    },
    request,
    route::{self, guard},
};
use sark_http::{
    field::{
        self,
        metadata::section::{rules, storage},
    },
    method::Method,
    payload::response::status::Code,
};
use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    ptr,
};

#[repr(C)]
pub struct Duplex<'d, Tag, H, B> {
    pub tag: Tag,
    pub response: MaybeUninit<Head<'d>>,
    pub head: H,
    pub content_length: Option<usize>,
    pub body: B,
}

impl<'d, Tag: Copy, H> Duplex<'d, Tag, H, event::Buf<'d>> {
    pub unsafe fn receive<'row, I, C: Copy, F, M, const DATA: usize, const FINISHED: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let result = 'applied: {
            if FINISHED {
                for data in data {
                    data.discard();
                }
                break 'applied if DATA != 0 {
                    Err(numbers::ErrorCode::ProtocolError)
                } else {
                    Ok(())
                };
            }
            let product = unsafe {
                &mut *row
                    .as_mut_ptr()
                    .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>()
                    .as_ptr()
            };
            for data in data {
                if let Err(error) = unsafe { data.try_append(&mut product.body) } {
                    let (data, error) = error.into_parts();
                    M::diagnostic(mode, &error);
                    data.discard();
                    break 'applied Err(payload::Error::Segments(error).code());
                }
            }
            if matches!(boundary, Boundary::End) {
                product.tag = done_tag;
            }
            Ok(())
        };
        match result {
            Ok(()) => drop(row),
            Err(code) => {
                let mut vacant = row.into_uninit();
                unsafe {
                    vacant
                        .as_mut_ptr()
                        .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>()
                        .as_ptr()
                        .drop_in_place()
                };
                response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
                drop(vacant);
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    /// # Safety
    /// head and both tags are the parser-selected Duplex schema in I.
    pub unsafe fn start<I, F, Owner: Copy, M>(
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        key: stream::Key,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        carrier: &machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        let call = exchange::Id::new(owner, key);
        let requests: &mut Records<stream::Key, I, 9> = requests;
        let selected = requests.try_vacant(key, ());
        mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            mode.observe(life::Event::InputFinished(call));
        }
        let (row, ()) = match selected {
            Ok(row) => row,
            Err(error) => {
                drop(head);
                return Err(Error::Incoming(error));
            }
        };
        unsafe {
            Self::initialize::<I, F, Owner, M, false>(
                row, head, length, boundary, tags, carrier, limits, mode,
            );
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// This selected pre-admission Duplex owns head/Buf and the complete Status destination.
    pub unsafe fn reject<'row, I, F, C: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        status: Code,
        code_tag: Tag,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        F: rules::Policy,
        M: life::Mode<C, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<C, stream::Key>>,
    {
        const {
            assert!(size_of::<I>() >= size_of::<response::raw::Status<Tag>>());
            assert!(align_of::<I>() >= align_of::<response::raw::Status<Tag>>());
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let product = row
            .as_mut_ptr()
            .cast::<Duplex<'d, Tag, H, event::Buf<'d>>>();
        let pointer = product.cast::<response::raw::Status<Tag>>();
        unsafe {
            product.as_ptr().drop_in_place();
            pointer.as_ptr().write(response::raw::Status {
                tag: code_tag,
                code: status,
            });
            response::raw::Status::<Tag>::respond::<I, _, _, _, _, _, 9, true>(
                row, status, carrier, owner, mode, report,
            )
        }
    }

    pub(in crate::server) unsafe fn initialize<I, F, Owner: Copy, M, const GUARDED: bool>(
        mut row: Vacancy<'_, stream::Key, I, 9>,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        [open, finished]: [Tag; 2],
        carrier: &machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        limits: &server::Config,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(size_of::<I>() >= size_of::<Self>());
            assert!(align_of::<I>() >= align_of::<Self>());
        }
        let key = row.key();
        let pointer = row.as_mut_ptr().cast::<Self>().as_ptr();
        unsafe {
            ptr::addr_of_mut!((*pointer).head).write(head);
            ptr::addr_of_mut!((*pointer).content_length).write(length);
            ptr::addr_of_mut!((*pointer).body).write(event::Buf::new());
            ptr::addr_of_mut!((*pointer).tag).write(match boundary {
                Boundary::More => open,
                Boundary::End => finished,
            });
        }
        let mut row = unsafe { row.assume_init() };
        let lane = if GUARDED {
            Index::at::<8>()
        } else if carrier.queued() >= limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        };
        row.move_to_back(lane);
        if !GUARDED {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, key, Transition::ResponseReady);
            }
        }
    }

    /// # Safety
    /// The original row owns this Duplex and the declared successor session layout.
    pub unsafe fn open<
        'row,
        'env,
        I,
        Constructor,
        D,
        Q,
        Route,
        S,
        F,
        Owner: Copy,
        M,
        P,
        const FAMILY: usize,
        const FINISHED: bool,
    >(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        code_tag: Tag,
        head_tag: Tag,
        duo_tag: Tag,
        app: &'env S,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        D: duplex::Session<'d>,
        Q: route::Schema,
        Q::Head: request::Projection<Q, Data<storage::Bytes> = H>,
        <Q as route::Schema>::Body: flow::raw::Buffer<'d>,
        for<'value> Q: route::Project<
                'd,
                &'value mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >,
        Route: duplex::Route<'env, S, Request = Q>,
        Route::Session: duplex::Session<'d>,
        Constructor: duplex::Construct<Route::Session, FAMILY, Output = D>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        use crate::server::{response::active::raw::DuplexState, task::input::reject::raw::close};
        use sark_core::{duplex, request::Projection, route::Project};
        type Destination<'d, T, D> = DuplexState<T, input::State<'d, D, event::Buf<'d>>>;
        const {
            assert!(size_of::<I>() >= size_of::<Destination<'d, Tag, D>>());
            assert!(align_of::<I>() >= align_of::<Destination<'d, Tag, D>>());
        }
        let pointer = row.as_mut_ptr().cast::<Self>();
        if matches!(unsafe { (*pointer.as_ptr()).content_length }, Some(1..)) {
            return unsafe {
                Duplex::<'d, Tag, RequestHead<Q>, event::Buf<'d>>::reject::<I, _, _, _, _>(
                    row,
                    Code::BAD_REQUEST,
                    code_tag,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            };
        }
        if !carrier.streams().headers().is_ready() {
            return ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row);
        }
        let session = {
            let view = <Q::Head as Projection<Q>>::borrow::<storage::Bytes>(unsafe {
                &(*pointer.as_ptr()).head
            });
            let mut ready = <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::empty_at(&[]);
            match <Q as Project<
                'd,
                &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                Infallible,
            >>::try_view::<&[u8]>(&view, &mut ready)
            {
                Ok(request) => Ok(<Route as duplex::Route<'env, S>>::open::<
                    &[u8],
                    _,
                    Infallible,
                >(request, app)),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'env>,
                    Infallible,
                >>::reject(error)
                .status()),
            }
        };
        let session = match session {
            Ok(session) => session,
            Err(status) => {
                return unsafe {
                    Duplex::<'d, Tag, RequestHead<Q>, event::Buf<'d>>::reject::<I, _, _, _, _>(
                        row, status, code_tag, carrier, owner, mode, report,
                    )
                };
            }
        };
        let key = row.key();
        let target = pointer.cast::<Destination<'d, Tag, D>>();
        unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).head).drop_in_place() };
        let session = <Constructor as duplex::Construct<_, FAMILY>>::construct(session);
        let body = unsafe { ptr::addr_of!((*pointer.as_ptr()).body).read() };
        let value = if FINISHED {
            input::State::finished(session, body)
        } else {
            input::State::open(session, body)
        };
        unsafe {
            target.as_ptr().write(DuplexState {
                tag: head_tag,
                input: value,
            });
        }
        if let Err(error) = carrier.streams().headers().prepare(
            key,
            field::Response::new(Code::OK, ()),
            Boundary::More,
        ) {
            let code = response::raw::reported(owner, key, error, mode, report);
            unsafe { target.as_ptr().drop_in_place() };
            drop(row.into_uninit());

            close::<_, _, _, _, true>(carrier, exchange::Id::new(owner, key), code, mode);
            return ControlTurn::idle();
        }
        unsafe {
            carrier.streams().hold(key);
            DuplexState::<Tag, input::State<'d, D, event::Buf<'d>>>::head::<I, _, _, _, _>(
                row, duo_tag, carrier, owner, mode, report,
            )
        }
    }
}

impl<'d, Tag: Copy, Q: route::Schema> Duplex<'d, Tag, ParsedHead<Q>, event::Buf<'d>> {
    /// # Safety
    /// The selected row and both tags own this request's guarded and projected Duplex layouts.
    pub unsafe fn guarded<I, G, S, F, Owner: Copy, M, P>(
        requests: &mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        account: &mut credit::raw::Account,
        key: stream::Key,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        boundary: Boundary,
        tags: [Tag; 2],
        guarded: [Tag; 2],
        app: &S,
        carrier: &mut machine::Connection<'d, ServerRole, F, Shared<resident::State<'d>>>,
        owner: Owner,
        limits: &server::Config,
        mode: &mut M,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, crate::conn::Error>
    where
        I: task::raw::Incoming<'d>,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        F: rules::Policy,
        M: life::Mode<Owner, stream::Key, Observer: Transitions>,
        P: app::Response<exchange::Id<Owner, stream::Key>>,
    {
        use crate::server::task::input::guard::raw::initial;
        account.scope(|mut ledger| {
            let selected = Records::try_vacant(requests, key, ());
            let call = exchange::Id::new(owner, key);
            mode.observe(life::Event::HeadAdmitted(call));
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
            let ready = carrier.queued() < limits.max_outbound_bytes
                && carrier.streams().headers().is_ready();
            let mut row = match selected {
                Ok((row, ())) => row,
                Err(error) => {
                    drop(head);
                    return if ready {
                        Ok(ControlFlow::Break(numbers::ErrorCode::EnhanceYourCalm))
                    } else {
                        Err(Error::Incoming(error))
                    };
                }
            };
            if !ready {
                unsafe {
                    Duplex::<'d, Tag, _, event::Buf<'d>>::initialize::<I, F, Owner, M, true>(
                        row, head, length, boundary, guarded, carrier, limits, mode,
                    );
                }
                return Ok(ControlFlow::Continue(()));
            }
            let mut pointer = row.as_mut_ptr().cast::<mem::MaybeUninit<I>>();
            let value = unsafe { ledger.bind_mut(pointer.as_mut()).into_vacant() };
            let (row, value, head) = match unsafe {
                initial::<_, Q, G, _, _, _, _, _, _, _, 9, true>(
                    row,
                    value,
                    head,
                    method,
                    app,
                    &mut ledger,
                    carrier,
                    owner,
                    mode,
                    report,
                )
            } {
                Ok(request) => request,
                Err(control) => return Ok(control),
            };
            drop(value);
            unsafe {
                Duplex::<'d, Tag, _, event::Buf<'d>>::initialize::<I, F, Owner, M, false>(
                    row, head, length, boundary, tags, carrier, limits, mode,
                );
            }
            Ok(ControlFlow::Continue(()))
        })
    }
}
