use crate::block::Plan;
use crate::{
    conn::{Error, event, machine},
    frame::numbers,
    server::{
        ParsedHead, RequestHead, app, payload,
        response::{self, Head},
        task::{self, timers::Transitions, works::events::Opening},
    },
    stream,
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::{array::Index, queue::indexed::lanes::entry},
};
use sark_core::{
    body::flow,
    deadline::timeline::Transition,
    duplex::{self, input, input::Buf},
    life::{self, exchange},
    manifold::{
        schedule::{ControlTurn, Insert, Runtime, Vacancy},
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
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, ptr};

#[repr(C)]
pub struct Duplex<'d, Tag, H, B> {
    pub tag: Tag,
    pub response: MaybeUninit<Head<'d>>,
    pub head: H,
    pub nonempty_content_length: bool,
    pub body: B,
}

impl<'d, Tag: Copy, H> Duplex<'d, Tag, H, event::raw::Buf<'d>> {
    pub unsafe fn receive<'row, I, C: Copy, F, M, const DATA: usize, const FINISHED: bool>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut machine::Connection<'d, Plan, F, Shared<resident::State<'d>>>,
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
                    .cast::<Duplex<'d, Tag, H, event::raw::Buf<'d>>>()
                    .as_ptr()
            };
            for data in data {
                if let Err(error) = product.body.push(data) {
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
        if let Err(code) = result {
            let mut vacant = row.into_uninit();
            unsafe { vacant.as_mut_ptr().cast::<Self>().as_ptr().drop_in_place() };
            response::raw::retire::<_, _, _, _, true, false>(carrier, owner, key, mode, code);
            call.retire(mode, life::Outcome::Rejected);
        }
    }

    /// # Safety
    /// This selected pre-admission Duplex owns head/Buf and the complete Status destination.
    pub unsafe fn reject<'row, I, F, C: Copy, M, P>(
        mut row: entry::raw::Slot<'row, stream::Key, I, 9, true>,
        status: Code,
        carrier: &mut machine::Connection<'d, Plan, F, Shared<resident::State<'d>>>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d, HeadTag = Tag>,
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
            .cast::<Duplex<'d, Tag, H, event::raw::Buf<'d>>>();
        let pointer = product.cast::<response::raw::Status<Tag>>();
        unsafe {
            product.as_ptr().drop_in_place();
            pointer.as_ptr().write(response::raw::Status {
                tag: I::STATUS,
                code: status,
            });
            response::raw::Status::<Tag>::respond::<I, _, _, _, _, _, 9, true>(
                row, status, carrier, owner, mode, report,
            )
        }
    }

    unsafe fn initialize<I>(
        mut row: Vacancy<'_, stream::Key, I, 9>,
        head: H,
        length: Option<usize>,
        boundary: Boundary,
        [open, finished]: [Tag; 2],
        lane: Index<9>,
    ) {
        const {
            assert!(size_of::<I>() >= size_of::<Self>());
            assert!(align_of::<I>() >= align_of::<Self>());
        }
        let pointer = row.as_mut_ptr().cast::<Self>().as_ptr();
        unsafe {
            ptr::addr_of_mut!((*pointer).head).write(head);
            ptr::addr_of_mut!((*pointer).nonempty_content_length)
                .write(matches!(length, Some(1..)));
            ptr::addr_of_mut!((*pointer).body).write(event::raw::Buf::new());
            ptr::addr_of_mut!((*pointer).tag).write(match boundary {
                Boundary::More => open,
                Boundary::End => finished,
            });
        }
        unsafe { row.assume_init() }.move_to_back(lane);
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
        head_tag: Tag,
        duo_tag: Tag,
        app: &'env S,
        carrier: &mut machine::Connection<'d, Plan, F, Shared<resident::State<'d>>>,
        turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d, HeadTag = Tag>,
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
        type Destination<'d, T, D> = DuplexState<T, input::State<'d, D, event::raw::Buf<'d>>>;
        const {
            assert!(size_of::<I>() >= size_of::<Destination<'d, Tag, D>>());
            assert!(align_of::<I>() >= align_of::<Destination<'d, Tag, D>>());
        }
        let owner = turn.owner;
        let mode = &mut *turn.mode;
        let report = &mut *turn.report;
        let pointer = row.as_mut_ptr().cast::<Self>();
        if unsafe { (*pointer.as_ptr()).nonempty_content_length } {
            return unsafe {
                Duplex::<'d, Tag, RequestHead<Q>, event::raw::Buf<'d>>::reject::<I, _, _, _, _>(
                    row,
                    Code::BAD_REQUEST,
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
                    Duplex::<'d, Tag, RequestHead<Q>, event::raw::Buf<'d>>::reject::<I, _, _, _, _>(
                        row, status, carrier, owner, mode, report,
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
            row.into_uninit();

            close::<_, _, _, _, true>(carrier, exchange::Id::new(owner, key), code, mode);
            return ControlTurn::idle();
        }
        unsafe {
            carrier.streams().hold(key);
            DuplexState::<Tag, input::State<'d, D, event::raw::Buf<'d>>>::head::<I, _, _, _, _>(
                row, duo_tag, carrier, owner, mode, report,
            )
        }
    }
}

impl<'d, I, F, Owner: Copy, M, P> Opening<'_, '_, '_, 'd, I, F, event::Retirement, Owner, M, P, 9>
where
    I: task::raw::Incoming<'d>,
    F: rules::Policy,
    M: life::Mode<Owner, stream::Key, Observer: Transitions>,
    P: app::Response<exchange::Id<Owner, stream::Key>>,
{
    fn admit<'row>(
        requests: &'row mut Runtime<stream::Key, I, crate::conn::DataBlock, 9>,
        key: stream::Key,
        boundary: Boundary,
        turn: &mut task::raw::Turn<'_, '_, 'd, Owner, M, P>,
    ) -> Result<Vacancy<'row, stream::Key, I, 9>, Insert<stream::Key, ()>> {
        let selected = requests.try_vacant(key);
        let call = exchange::Id::new(turn.owner, key);
        turn.mode.observe(life::Event::HeadAdmitted(call));
        if matches!(boundary, Boundary::End) {
            turn.mode.observe(life::Event::InputFinished(call));
        }
        selected
    }

    /// # Safety
    /// The selected head and tags are the two admitted Duplex layouts in I.
    pub unsafe fn duplex<Tag: Copy, H>(
        &mut self,
        head: H,
        length: Option<usize>,
        tags: [Tag; 2],
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error> {
        let key = self.key();
        let boundary = self.boundary();
        let row = Self::admit(&mut self.book.requests, key, boundary, self.turn)
            .map_err(Error::Incoming)?;
        let lane = if self.native.queued() >= self.turn.limits.max_outbound_bytes {
            Index::at::<4>()
        } else {
            Index::at::<0>()
        };
        unsafe {
            Duplex::<'d, Tag, H, event::raw::Buf<'d>>::initialize(
                row, head, length, boundary, tags, lane,
            )
        };
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Safety
    /// The guarded and projected tags and layouts belong to this route.
    pub unsafe fn guarded_duplex<Q: route::Schema, G: guard::Guard<S>, S, Tag: Copy>(
        &mut self,
        head: ParsedHead<Q>,
        method: &Method,
        length: Option<usize>,
        tags: [Tag; 2],
        guarded: [Tag; 2],
        app: &S,
    ) -> Result<ControlFlow<numbers::ErrorCode>, Error>
    where
        Q::Head: request::Read<Q>,
    {
        use crate::server::task::input::guard::raw::initial;
        let key = self.key();
        let boundary = self.boundary();
        let row = Self::admit(&mut self.book.requests, key, boundary, self.turn);
        let ready = task::input::guard::writable(self.native, self.turn.limits.max_outbound_bytes);
        if !ready {
            let row = row.map_err(Error::Incoming)?;
            unsafe {
                Duplex::<'d, Tag, ParsedHead<Q>, event::raw::Buf<'d>>::initialize(
                    row,
                    head,
                    length,
                    boundary,
                    guarded,
                    Index::at::<8>(),
                )
            };
            return Ok(ControlFlow::Continue(()));
        }
        let checked = self.book.body_credit.scope(|mut ledger| unsafe {
            initial::<_, Q, G, _, _, _, _, _, _, _>(
                row,
                head,
                method,
                app,
                &mut ledger,
                self.native,
                self.turn,
            )
        });
        let (row, head) = match checked {
            Ok(checked) => checked,
            Err(control) => return Ok(control),
        };
        unsafe {
            Duplex::<'d, Tag, RequestHead<Q>, event::raw::Buf<'d>>::initialize(
                row,
                head,
                length,
                boundary,
                tags,
                Index::at::<0>(),
            );
        }
        if let Some(observer) = self.turn.mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
        Ok(ControlFlow::Continue(()))
    }
}
