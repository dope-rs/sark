use crate::common::Yield;
use dope_fiber::task::time::sleep::TimerExt as _;
use o3::buffer::write::{self, Sink, consume};
use o3::mem::Rejected;
use std::{cell, convert, mem, num::NonZero, ops::ControlFlow, rc, task::Poll, time::Duration};

use dope::core::driver::{
    schedule,
    schedule::{clock::timer::Timer, ready::wake},
    storage::{Claimless, Context, Create, Plan},
};
use dope_fiber::task::{Fiber, PollFn, time::sleep::Sleep};
use dope_quic::{
    conn::{scope, stream::Error},
    errors::Code,
    stream::Recv,
    wire::stream::Id,
};
use dope_test::harness::observe::VecCellExt as _;
use o3::alloc;
use o3::buffer::{
    Residency,
    resident::{self, bound},
    segments, storage,
};
use sark::{Guard, Head};
use sark_core::{body, manifold::duplex};
use sark_core::{
    http::{
        field,
        method::Method,
        payload::{
            Kind,
            response::{
                self, Encoded, Output,
                dispatch::{
                    Emit, Polled, Stream, Transaction,
                    chunk::{self, Chunk},
                },
                encoded, exact, headers, status,
            },
        },
    },
    literal, request,
};
use sark_fiber::files::body::Body;
use sark_h3::frame;

use crate::common::chunks::{Chunks, Trace};
use crate::common::h3::proof::{
    Failure, Failures, Metric, SEGMENTED_FIRST, SEGMENTED_SECOND,
    request::{
        BodyReq, EmptyReq, JsonReq, LargeJsonReq, NamedPathReq, SegmentReq, StreamReq, TreeReq,
    },
};
use crate::common::support::{Fixed, Reply, Text};

pub(crate) struct StoragePlan {
    pub(crate) cancel_dropped: rc::Rc<cell::Cell<usize>>,
    pub(crate) errors: rc::Rc<Failures>,
    pub(crate) stream: rc::Rc<Trace>,
}

impl Plan for StoragePlan {
    type Output<'p, 'd>
        = State<'d>
    where
        Self: 'd,
        'd: 'p;
}

impl Claimless for StoragePlan {}

impl Create for StoragePlan {
    type Error = convert::Infallible;

    fn try_build<'p, 'd>(self, _: Context<'_, 'd>) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        Ok(self.build())
    }
}

impl StoragePlan {
    pub(crate) fn build<'d>(self) -> State<'d> {
        State {
            admitted: cell::Cell::new(0),
            waiters: cell::Cell::new(Vec::with_capacity(FAIR_REQUESTS)),
            saved: cell::Cell::new(None),
            cancel_dropped: self.cancel_dropped,
            errors: self.errors,
            stream: self.stream,
        }
    }
}

pub(crate) const SATURATED_ROUTE_REQUESTS: usize = schedule::LIMIT;

#[sark_fiber::request]
pub(crate) struct MetadataReq {
    #[authority]
    authority: storage::Shared,
    #[header("x-name", default = "none")]
    name: storage::Shared,
    #[header("content-length")]
    length: Option<usize>,
}

#[sark_fiber::handler]
pub(crate) fn metadata(request: MetadataReq) -> Text<'d> {
    let body: &[u8] =
        if request.authority == b"x" && request.name == b"alice" && request.length == Some(0) {
            b"hello-h3"
        } else {
            b"missing-header"
        };
    Text::new(status::Code::OK, body)
}

pub const FAIR_REQUESTS: usize = SATURATED_ROUTE_REQUESTS + 1;

pub(crate) fn stop_stream<'d, const DOMAIN: u8, B: Recv>(
    conn: &mut scope::Access<'_, 'd, DOMAIN, B>,
    id: Id,
    code: frame::ErrorCode,
) -> Result<(), Error> {
    let code = Code::from_u16(code.wire_code());
    let stream = conn.registry().resolve_recv(id)?;
    conn.sender().stop(stream, code)
}

pub(crate) fn cancel_stream<'d, const DOMAIN: u8, B: Recv>(
    conn: &mut scope::Access<'_, 'd, DOMAIN, B>,
    id: Id,
    code: frame::ErrorCode,
) -> Result<(), Error> {
    let code = Code::from_u16(code.wire_code());
    let send = conn.registry().resolve_send(id)?;
    let receive = conn.registry().resolve_recv(id)?;
    conn.sender().reset(send, code, &mut ())?;
    conn.sender().stop(receive, code)
}

pub(crate) struct State<'d> {
    pub(crate) admitted: cell::Cell<usize>,
    pub(crate) waiters: cell::Cell<Vec<wake::Address<'d>>>,
    pub(crate) saved: cell::Cell<Option<request::Bytes<'d>>>,
    pub(crate) cancel_dropped: rc::Rc<cell::Cell<usize>>,
    pub(crate) errors: rc::Rc<Failures>,
    pub(crate) stream: rc::Rc<Trace>,
}

impl State<'_> {
    fn fail<'d>(&self, error: Failure) -> Fixed<'d> {
        self.errors.record(error);
        Fixed::new(status::Code::INTERNAL_SERVER_ERROR, b"fixture failure")
    }

    fn sleep<'d>(&self, timer: Timer<'d>, duration: Duration) -> Result<Sleep<'d>, Fixed<'d>> {
        timer
            .sleep(duration)
            .map_err(|error| self.fail(Failure::Sleep(error)))
    }

    fn preserved<'d>(&self, before: *const u8, after: *const u8) -> Result<(), Fixed<'d>> {
        if before != after {
            return Err(self.fail(Failure::Owner {
                before: before as usize,
                after: after as usize,
            }));
        }
        Ok(())
    }

    fn segments<'d, Ranges: Copy + 'd, B: body::Policy<'d, Ranges>>(
        &self,
        payload: &B,
    ) -> Result<[*const u8; 2], Fixed<'d>> {
        if payload.count() != segments::Count::new(2) {
            return Err(self.fail(Failure::Counter(
                Metric::Segments,
                payload.count().into_raw() as usize,
                2,
            )));
        }
        let pointers = [payload.segment(0), payload.segment(1)];
        match pointers {
            [Some(first), Some(second)]
                if first == SEGMENTED_FIRST && second == SEGMENTED_SECOND =>
            {
                Ok([first.as_ptr(), second.as_ptr()])
            }
            actual => Err(self.fail(Failure::Segments(
                actual.map(|value| value.map(<[u8]>::to_vec)),
            ))),
        }
    }
}

#[sark_fiber::response(raw)]
#[header("x-sark-e2e", "owner")]
pub(crate) struct OwnerReply<B> {
    pub(crate) status: status::Code,
    pub(crate) body: B,
}

pub(crate) struct Deny;

impl<'state> Guard<State<'state>> for Deny {
    type Egress<'d> = bound::AtMost<0>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = Fixed<'d>
    where
        'd: 'req,
        State<'state>: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        head: Head<'req>,
        state: &'req State<'state>,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        State<'state>: 'req,
    {
        if !matches!(head.method(), &Method::POST | &Method::HEAD)
            || head.path() != Some(&b"/guarded"[..])
        {
            return ControlFlow::Break(state.fail(Failure::Guard {
                method: head.method().as_bytes().to_vec(),
                path: head.path().map(<[u8]>::to_vec),
            }));
        }
        ControlFlow::Break(Fixed::new(status::Code::UNAUTHORIZED, b"denied"))
    }
}

#[sark_core::json(try_encode)]
pub(crate) struct JsonOutput<'d> {
    pub(crate) value: request::Bytes<'d>,
}

#[sark_fiber::response(json)]
#[header("content-type", "application/json")]
pub(crate) struct JsonReply<'d> {
    pub(crate) status: status::Code,
    pub(crate) body: JsonOutput<'d>,
}

#[sark_fiber::handler]
pub(crate) fn body_h<#[body] B>(req: BodyReq) -> OwnerReply<B> {
    OwnerReply {
        status: status::Code::OK,
        body: req.payload,
    }
}

#[sark_fiber::handler]
pub(crate) fn segmented_h<#[body] B>(
    req: SegmentReq,
    state: &State<'_>,
) -> Result<OwnerReply<B>, Fixed<'d>> {
    state.segments(&req.payload)?;
    if req.payload.as_slice().is_some() {
        return Err(state.fail(Failure::Coalesced));
    }
    Ok(OwnerReply {
        status: status::Code::OK,
        body: req.payload,
    })
}

#[sark_fiber::handler]
pub(crate) async fn async_raw_h<'d>(
    req: BodyReq,
    state: &State<'_>,
    timer: Timer<'_>,
) -> Result<Reply<request::Bytes<'d>>, Fixed<'d>> {
    let ingress = req.payload.as_slice().as_ptr();
    state.sleep(timer, Duration::from_millis(10))?.await;
    state.preserved(ingress, req.payload.as_slice().as_ptr())?;
    Ok(Reply::ok(req.payload))
}

#[derive(Debug)]
pub enum StreamError<'d> {
    Empty(chunk::Empty<'d>),
    Allocation(alloc::Exhausted),
    Read(&'d str),
}

#[sark_fiber::handler]
#[skip(date)]
pub(crate) async fn stream_h<'d>(
    req: StreamReq,
    state: &State<'_>,
) -> Stream<Chunks<Result<Chunk<'d>, StreamError<'d>>>, (), false, status::Code> {
    let before = req.payload.as_slice().as_ptr();
    Yield::new().await;
    let payload = match state
        .preserved(before, req.payload.as_slice().as_ptr())
        .and_then(|()| {
            if req.kind.as_slice() == b"resident" {
                req.payload
                    .project(0..9)
                    .map_err(|rejected| state.fail(Failure::Range(rejected.discard())))
            } else {
                Ok(req.payload)
            }
        }) {
        Ok(payload) => payload,
        Err(error) => return Stream::new(None).with_status(error.status),
    };
    let chunk = Chunk::try_new(payload.into_inner()).ok();
    let mut resident = chunk.as_ref().map_or(0, Residency::resident);
    let kind = req.kind.as_slice();
    let extra = matches!(kind, b"two_park" | b"terminal" | b"eof");
    let chunks = chunk
        .into_iter()
        .map(Ok)
        .chain((0..if extra { 2 } else { 0 }).map(|_| {
            let mut body = Vec::with_capacity(8192);
            body.resize(697, b'x');
            let body = storage::Shared::try_from(&mut body).map_err(StreamError::Allocation)?;
            let chunk = Chunk::try_new(storage::Shared::<resident::State<'_>>::from(body))
                .map_err(StreamError::Empty)?;
            resident += Residency::resident(&chunk);
            Ok(chunk)
        }))
        .chain((kind == b"fail").then_some(Err(StreamError::Read("read-failed"))));
    let stream = Chunks::new(chunks, Some(rc::Rc::clone(&state.stream)))
        .park(matches!(kind, b"park" | b"two_park"))
        .end_on_last(kind == b"terminal");
    state.stream.resident.set(resident);
    Stream::new(Some(stream)).with_status(if req.kind.as_slice() == b"info" {
        status::Code::EARLY_HINTS
    } else {
        status::Code::OK
    })
}

#[sark_fiber::handler]
pub(crate) fn direct_stream<'d>(state: &State<'_>) -> Stream<Chunks<Chunk<'d>>> {
    let chunks = Chunks::new([Chunk::from(b"direct")], Some(rc::Rc::clone(&state.stream)));
    Stream::new(Some(chunks.end_on_last(true)))
}

pub(crate) const RESIDENT: &[u8; 67_294] = &[b'r'; 67_294];

pub(crate) struct Cached;

impl<'req, 'd, D, R: Copy + 'd> Emit<'req, 'd, D, R> for Cached {
    type Kind = Polled<true>;
    type Stream = Body<'d, 'd>;
    type Bound = bound::AtMost<0>;

    const BODY: Kind = Kind::Stream;

    fn consume<W: Transaction<'req, 'd, Self::Stream, R, Self::Kind>>(self, writer: W) -> W::Done {
        writer.resident::<status::Code>(status::Code::OK, (), Chunk::from(RESIDENT))
    }
}

#[sark_fiber::handler]
pub(crate) fn resident_h(state: &State<'_>) -> Cached {
    state.stream.calls.set(state.stream.calls.get() + 1);
    Cached
}

pub(crate) struct QpackFields(rc::Rc<Trace>);

impl QpackFields {
    #[dope_fiber::fiber_fn('d)]
    async fn ready<'d>(state: &State<'d>) -> Self {
        while state.stream.polls.get() < 5 {
            Yield::new().await;
        }
        Self(rc::Rc::clone(&state.stream))
    }
}

impl field::Source<headers::Application> for QpackFields {
    fn emit<'field, Out>(&'field self, mut sink: Out) -> Result<Out, Out::Error>
    where
        Out: field::Sink<'field, headers::Application>,
    {
        self.0.heads.set(self.0.heads.get() + 1);
        for _ in 0..2 {
            sink = sink.field(
                sark_fiber::header_name!("x-qpack"),
                literal!(field::Value::try_bytes(&[b'q'; 600])),
            )?;
        }
        Ok(sink)
    }
}

pub(crate) struct Short;

impl exact::Body for Short {
    fn encoded_len(&self) -> usize {
        2
    }
}

impl response::Encode for Short {
    fn encode<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: Sink<Error = consume::Error>,
    {
        out.write_slice(b"x")
    }
}

#[sark_fiber::handler]
pub(crate) async fn short_h(state: &State<'_>) -> Output<QpackFields, Short, Encoded<true>> {
    Output::new(
        status::Code::OK,
        QpackFields(rc::Rc::clone(&state.stream)),
        Short,
    )
}

pub(crate) struct Broken;

impl response::Encode for Broken {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.write_pair(b"x", b"yzw")
    }
}

impl encoded::Prepared for Broken {
    const EXACT_MAX: Option<NonZero<usize>> = NonZero::new(2);

    fn limit(&self) -> usize {
        2
    }

    fn into_parts(self) -> (usize, impl response::Encode) {
        (self.limit(), self)
    }
}

impl exact::TryBody for Broken {
    fn try_prepare(self) -> Result<impl encoded::Prepared, Rejected<Self, exact::Overflow>> {
        Ok(self)
    }
}

#[sark_fiber::handler]
pub(crate) async fn broken_h(state: &State<'_>) -> Output<QpackFields, Broken, Encoded<true>> {
    Output::new(
        status::Code::OK,
        QpackFields(rc::Rc::clone(&state.stream)),
        Broken,
    )
}

#[sark_fiber::handler]
#[skip(date)]
pub(crate) async fn qpack_h<'d>(
    req: BodyReq,
    state: &State<'_>,
) -> Stream<Chunks<Result<Chunk<'d>, StreamError<'d>>>, QpackFields> {
    state.stream.calls.set(state.stream.calls.get() + 1);
    let headers = QpackFields::ready(state).await;
    let parts = Chunk::try_new(req.payload.into_inner())
        .ok()
        .into_iter()
        .map(Ok);
    Stream::new(Some(Chunks::new(parts, Some(rc::Rc::clone(&state.stream))))).headers(headers)
}

#[sark_fiber::handler]
#[skip(date)]
pub(crate) async fn qpack_fixed_h<'d>(
    req: BodyReq,
    state: &State<'_>,
) -> Output<QpackFields, request::Bytes<'d>> {
    state.stream.calls.set(state.stream.calls.get() + 1);
    Output::new(
        status::Code::OK,
        QpackFields::ready(state).await,
        req.payload,
    )
}

#[sark_fiber::handler]
pub(crate) async fn save_raw_h(req: BodyReq, state: &State<'_>) -> Result<Fixed<'_>, Fixed<'d>> {
    if state.saved.replace(Some(req.payload)).is_some() {
        return Err(state.fail(Failure::SavedOccupied));
    }
    Ok(Fixed::ok(b"saved"))
}

#[sark_fiber::handler]
pub(crate) async fn replay_raw_h(
    state: &State<'_>,
) -> Result<Reply<request::Bytes<'_>>, Fixed<'d>> {
    let body = state
        .saved
        .take()
        .ok_or_else(|| state.fail(Failure::SavedMissing))?;
    Ok(Reply::ok(body))
}

#[sark_fiber::handler]
pub(crate) async fn async_json_h<'d>(
    req: JsonReq,
    state: &State<'_>,
    timer: Timer<'_>,
) -> Result<JsonReply<'d>, Fixed<'d>> {
    let ingress = req.body.value.as_slice().as_ptr();
    state.sleep(timer, Duration::from_millis(10))?.await;
    state.preserved(ingress, req.body.value.as_slice().as_ptr())?;
    Ok(JsonReply {
        status: status::Code::OK,
        body: JsonOutput {
            value: req.body.value.into(),
        },
    })
}

#[sark_fiber::handler]
pub(crate) async fn large_json_h(
    req: LargeJsonReq,
    state: &State<'_>,
) -> Result<Fixed<'d>, Fixed<'d>> {
    if req.body.value != 1 {
        return Err(state.fail(Failure::Value(req.body.value)));
    }
    Ok(Fixed::ok(b"large"))
}

#[sark_fiber::handler]
pub(crate) async fn nested_json_h(
    req: TreeReq,
    state: &State<'_>,
    timer: Timer<'_>,
) -> Result<Fixed<'d>, Fixed<'d>> {
    let [first, second] = req.body.items.as_slice() else {
        return Err(state.fail(Failure::Counter(
            Metric::NestedItems,
            req.body.items.len(),
            2,
        )));
    };
    if second.id != 2 {
        return Err(state.fail(Failure::Value(second.id)));
    }
    let tag = req.body.featured.tags.get(1).map(|tag| tag.as_slice());
    if tag != Some(&b"owner"[..]) {
        return Err(state.fail(Failure::Tag(tag.map(<[u8]>::to_vec))));
    }
    let ingress = first.value.as_slice().as_ptr();
    state.sleep(timer, Duration::from_millis(10))?.await;
    state.preserved(ingress, first.value.as_slice().as_ptr())?;
    Ok(Fixed::ok(b"nested"))
}

#[sark_fiber::handler]
#[skip(date)]
pub(crate) async fn quick_h() -> Fixed<'d> {
    Fixed::ok(b"quick")
}

pub(crate) struct CancelGuard<'a>(&'a cell::Cell<usize>);

impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[sark_fiber::handler]
pub(crate) async fn cancel_h(state: &State<'_>, timer: Timer<'_>) -> Result<Fixed<'_>, Fixed<'d>> {
    let _guard = CancelGuard(&state.cancel_dropped);
    state.sleep(timer, Duration::from_secs(30))?.await;
    Ok(Fixed::ok(b"unexpected"))
}

#[sark_fiber::handler]
pub(crate) async fn async_segmented_h(
    mut req: SegmentReq,
    state: &State<'_>,
    timer: Timer<'_>,
) -> Result<Fixed<'d>, Fixed<'d>> {
    let [first, second] = state.segments(&&mut req.payload)?;
    state.sleep(timer, Duration::from_millis(10))?.await;
    let [left, right] = state.segments(&&mut req.payload)?;
    state.preserved(first, left)?;
    state.preserved(second, right)?;
    Ok(Fixed::ok(b"segmented"))
}

pub(crate) fn fairness_gate<'state, 'd: 'state>(
    state: &'state State<'d>,
) -> impl Fiber<'d, Output = ()> + 'state {
    let mut admitted = false;
    PollFn::new(move |cx| {
        if !admitted {
            state.waiters.push(cx.completion());
            let count = state.admitted.get() + 1;
            state.admitted.set(count);
            admitted = true;
            if count == FAIR_REQUESTS {
                for waiter in state.waiters.take() {
                    waiter.wake();
                }
            }
        }
        if state.admitted.get() == FAIR_REQUESTS {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
}

#[sark_fiber::handler]
pub(crate) async fn fair_a_h(state: &State<'_>) -> Fixed<'_> {
    fairness_gate(state).await;
    Fixed::ok(b"a")
}

#[sark_fiber::handler]
pub(crate) async fn fair_b_h(state: &State<'_>) -> Fixed<'_> {
    fairness_gate(state).await;
    Fixed::ok(b"b")
}

#[sark_fiber::handler]
pub(crate) fn named_path_h(req: NamedPathReq, state: &State<'_>) -> Result<Fixed<'d>, Fixed<'d>> {
    if req.team_id != b"alpha" || req.user_id != b"beta" {
        return Err(state.fail(Failure::Route {
            team: req.team_id.to_vec(),
            user: req.user_id.to_vec(),
        }));
    }
    Ok(Fixed::ok(b"named-h3"))
}

#[sark_fiber::handler]
pub(crate) fn guarded_h() -> Fixed<'d> {
    Fixed::ok(b"unreachable")
}

pub const DUPLEX_INITIAL: &[u8] = &[0x62; 68];

pub(crate) struct DuplexEcho<'a> {
    finished: bool,
    initial: Option<&'a [u8]>,
    errors: rc::Rc<Failures>,
}

impl<'d, 'a: 'd> duplex::Session<'d> for DuplexEcho<'a> {
    fn receive(
        &mut self,
        input: segments::raw::Data<'d, (), convert::Infallible>,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), convert::Infallible>>,
    ) -> duplex::Directive {
        if self.finished {
            self.errors.record(Failure::DuplexInput);
            return duplex::Directive::FinishSession;
        }
        *pending = Some(input);
        duplex::Directive::Wait
    }

    fn finish(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        _: &mut Option<segments::raw::Data<'d, (), convert::Infallible>>,
    ) -> duplex::Directive {
        if mem::replace(&mut self.finished, true) {
            self.errors.record(Failure::DuplexFinish);
        }
        duplex::Directive::FinishSession
    }

    fn activate(
        &mut self,
        _: write::raw::Slice<'_, &mut usize>,
        _: &mut Vec<u8>,
        pending: &mut Option<segments::raw::Data<'d, (), convert::Infallible>>,
    ) -> duplex::Directive {
        if self.finished {
            self.errors.record(Failure::DuplexActivate);
            return duplex::Directive::FinishSession;
        }
        if let Some(bytes) = self.initial.take() {
            *pending =
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(bytes));
        }
        duplex::Directive::Wait
    }
}

#[sark_fiber::duplex]
pub(crate) fn duplex_h<'state>(_: EmptyReq, state: &State<'state>) -> DuplexEcho<'state> {
    DuplexEcho {
        finished: false,
        initial: None,
        errors: rc::Rc::clone(&state.errors),
    }
}

#[sark_fiber::duplex]
pub(crate) fn duplex_start_h<'state>(_: EmptyReq, state: &State<'state>) -> DuplexEcho<'state> {
    DuplexEcho {
        finished: false,
        initial: Some(DUPLEX_INITIAL),
        errors: rc::Rc::clone(&state.errors),
    }
}

sark_fiber::define_task_route! {
pub(crate) SrvApp: State<'_> => {
        GET "/metadata" => request(header) metadata,
        POST "/decimal" => request(query) crate::common::route::baseline::sum,
        GET "/pipeline" => crate::common::route::baseline::Full,
        GET "/lean" => crate::common::route::skip::Lean,
        GET "/no-date" => async(capacity = 1, body = discarded) crate::common::route::skip::no_date,
        POST "/body" => body_h,
        HEAD "/body" => body_h,
        POST "/segmented" => segmented_h,
        POST "/async/raw" => async(capacity = 4, body = contiguous) async_raw_h,
        HEAD "/async/raw" => async(capacity = 4, body = contiguous) async_raw_h,
        POST "/async/save" => async(capacity = 1, body = contiguous) save_raw_h,
        POST "/async/replay" => async(capacity = 1, body = discarded) replay_raw_h,
        POST "/async/json" => async(capacity = 4, body = json) async_json_h,
        POST "/async/json/large" => async(capacity = 4, body = json) large_json_h,
        POST "/async/json/nested" => async(capacity = 4, body = json) nested_json_h,
        POST "/async/quick" => async(capacity = 4, body = discarded) quick_h,
        POST "/async/short" => async(capacity = 1, body = discarded) short_h,
        POST "/async/broken" => async(capacity = 1, body = discarded) broken_h,
        POST "/async/cancel" => async(capacity = 4, body = discarded) cancel_h,
        POST "/async/segmented" => async(capacity = 4, body = segmented) async_segmented_h,
        POST "/users/:user_id/teams/:team_id" => request(path) named_path_h,
        POST "/fair/a" => async(capacity = 300, body = discarded) fair_a_h,
        POST "/fair/b" => async(capacity = 300, body = discarded) fair_b_h,
        scope "" guard (Deny,) => [
            POST "/guarded" => guarded_h,
            HEAD "/guarded" => guarded_h,
        ],
        CONNECT "*" => duplex_h,
        CONNECT("sark-echo") "/duplex" => duplex_h,
        CONNECT("sark-start") "/duplex/start" => duplex_start_h,
        POST "/direct/stream" => stream(capacity = 1) direct_stream,
        HEAD "/direct/stream" => stream(capacity = 1) direct_stream,
        POST "/resident" => stream(capacity = 1) resident_h,
        POST "/async/stream/:kind" => request(path) async stream(capacity = 1, body = contiguous) stream_h,
        HEAD "/async/stream/:kind" => request(path) async stream(capacity = 1, body = contiguous) stream_h,
        POST "/async/qpack" => async stream(capacity = 1, body = contiguous) qpack_h,
        POST "/async/qpack/fixed" => async(capacity = 1, body = contiguous) qpack_fixed_h,
        HEAD "/count" => request(query) async stream(capacity = 1, body = discarded) crate::common::route::body::stream::counted_later,
    }
}
