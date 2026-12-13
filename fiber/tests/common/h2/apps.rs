use std::{cell::Cell, rc::Rc};

use crate::common::Yield;
use dope_test::alloc::{Refusal, Tracker};
use o3::{
    base::Either,
    buffer::{
        resident::bound,
        segments, storage,
        write::{Sink, consume},
    },
};
use sark_core::{
    http::{
        field::Value,
        method::Method,
        payload::{
            fixed,
            response::{
                Encode, Encoded, Output,
                dispatch::{Stream, chunk::Chunk},
                exact,
                headers::Application,
                status,
            },
        },
    },
    literal, request,
};

use crate::common::h2::{facts::*, *};
use crate::common::{
    chunks::Chunks,
    h1,
    route::body::stream,
    support::{Fixed, Reply},
};

#[sark_core::json(ordered)]
pub struct Item {
    pub id: i64,
    pub value: storage::Shared,
    #[field(seq)]
    pub tags: Vec<storage::Shared>,
}

#[sark_core::json(ordered)]
pub struct Nested {
    #[field(seq, nested)]
    pub items: Vec<Item>,
    #[field(nested)]
    pub featured: Item,
}

#[sark_fiber::request(ordered)]
#[json_body(Nested)]
pub struct NestedReq {}

#[sark_fiber::request]
pub struct SegmentReq {
    #[raw_body]
    pub payload: request::Segments,
}

#[sark_core::json(ordered)]
pub struct LargeJson {
    pub value: u64,
}

#[sark_fiber::request(ordered)]
#[json_body(LargeJson)]
#[repr(align(64))]
pub struct LargeRequest {}

#[sark_fiber::request]
pub struct FloodReq {
    #[raw_body]
    pub payload: request::Segments,
}

#[sark_fiber::request]
pub struct HeaderReq {
    #[authority]
    pub authority: storage::Shared,
    #[header("x-name", default = "")]
    pub name: storage::Shared,
    #[query("q", default = "missing-query")]
    pub req: storage::Shared,
    /// Opposite to route position: the ABI is canonicalized by name.
    #[path]
    pub team_id: storage::Shared,
    #[path]
    pub user_id: storage::Shared,
}

pub struct RejectHead;

#[sark_fiber::response(raw)]
pub struct GuardReply<'d> {
    pub status: status::Code,
    #[header("x-guard-padding")]
    pub padding: Value<&'d [u8]>,
    pub body: fixed::Body<'d>,
}

impl Guard<State> for RejectHead {
    type Egress<'d> = bound::Max<bound::Unbounded, bound::AtMost<0>>;
    type Reply<'req, 'd, Ranges: Copy + 'd>
        = Either<Reply<storage::Shared>, GuardReply<'d>>
    where
        'd: 'req,
        State: 'req;

    fn check<'req, 'd, Ranges: Copy + 'd>(
        head: Head<'req>,
        state: &'req State,
    ) -> ControlFlow<Self::Reply<'req, 'd, Ranges>, ()>
    where
        'd: 'req,
        State: 'req,
    {
        if let Some(guard) = &state.guard {
            guard.checks.set(guard.checks.get().saturating_add(1));
        } else {
            state.invalid.set(true);
        }
        match (head.method() == &Method::POST, head.path()) {
            (true, Some(b"/guarded/body" | b"/guarded/task/denied")) => {}
            (false, Some(b"/guarded/duplex")) if head.method() == &Method::CONNECT => {
                return ControlFlow::Continue(());
            }
            (true, Some(b"/guarded/sync" | b"/guarded/stream")) => return ControlFlow::Continue(()),
            (true, Some(path)) if path.starts_with(b"/guarded/task/") => {
                return ControlFlow::Continue(());
            }
            _ => state.invalid.set(true),
        }
        if let Some(body) = state.body.take() {
            return ControlFlow::Break(Either::Left(Reply::new(status::Code::UNAUTHORIZED, body)));
        }
        ControlFlow::Break(Either::Right(GuardReply {
            status: status::Code::UNAUTHORIZED,
            padding: if state.guard.as_ref().is_some_and(|guard| guard.padded) {
                literal!(Value::try_bytes(&[b'x'; 8192]))
            } else {
                literal!(Value::try_bytes(b""))
            },
            body: fixed::Body::new(b"guarded"),
        }))
    }
}

#[sark_fiber::handler]
pub(crate) async fn nested<'d>(
    request: NestedReq,
    state: &State,
    timer: Timer<'_>,
) -> Reply<request::Bytes<'d>> {
    if !matches!(request.body.items.as_slice(), [first, second] if first.id == i64::MIN && second.tags.len() == 2)
        || request.body.featured.id != i64::MAX
    {
        state.invalid.set(true);
    }
    let pointer = request.body.featured.value.as_slice().as_ptr();
    state.delay(timer, Duration::from_millis(10)).await;
    if request.body.featured.value.as_slice().as_ptr() != pointer {
        state.invalid.set(true);
    }
    Reply::ok(request.body.featured.value.into_inner())
}

#[sark_fiber::handler]
pub(crate) fn segmented<#[body] B>(request: SegmentReq, state: &State) -> Reply<B> {
    if request.payload.count() != segments::Count::new(2)
        || request.payload.segment(0) != Some(b"first-".as_slice())
        || request.payload.segment(1) != Some(b"second".as_slice())
        || request.payload.as_slice().is_some()
    {
        state.invalid.set(true);
    }
    Reply::ok(request.payload)
}

#[sark_fiber::handler]
pub(crate) async fn large(request: LargeRequest, state: &State) -> Fixed<'d> {
    if request.body.value != 1 {
        state.invalid.set(true);
    }
    Fixed::ok(b"large")
}

#[sark_fiber::handler]
pub(crate) async fn quick() -> Fixed<'d> {
    Fixed::ok(b"quick")
}

#[sark_fiber::handler]
pub(crate) fn direct(state: &State) -> Stream<Chunks<Chunk<'d>>, [Entry<'d, Application>; 1]> {
    state.stream.calls.set(state.stream.calls.get() + 1);
    stream::pending()
}

#[sark_fiber::handler]
pub(crate) async fn stream_hold(state: &State) -> Stream<Chunks<Chunk<'d>>> {
    Yield::new().await;
    Stream::new(Some(
        Chunks::new([Chunk::from(b"held")], Some(Rc::clone(&state.stream))).park(true),
    ))
}

#[sark_fiber::handler]
pub(crate) fn guarded(state: &State) -> Fixed<'d> {
    if let Some(guard) = &state.guard {
        guard.handlers.set(guard.handlers.get().saturating_add(1));
    } else {
        state.invalid.set(true);
    }
    Fixed::ok(b"allowed")
}

#[sark_fiber::handler]
pub(crate) async fn guarded_task(_request: h1::Request, state: &State) -> Fixed<'d> {
    guarded(state)
}

pub const PHYSICAL_BODY: [u8; 256] = [b'p'; 256];

#[sark_fiber::handler]
pub(crate) async fn physical() -> Fixed<'d> {
    Fixed::ok(&PHYSICAL_BODY)
}

#[sark_fiber::handler]
pub(crate) fn unbounded(state: &State) -> Result<Reply<storage::Shared>, Fixed<'d>> {
    let Some(body) = state.body.take() else {
        state.invalid.set(true);
        return Err(Fixed::new(
            status::Code::INTERNAL_SERVER_ERROR,
            b"missing body",
        ));
    };
    Ok(Reply::ok(body))
}

#[sark_fiber::handler]
pub(crate) fn ingress_flood<#[body] B>(request: FloodReq, state: &State) -> Fixed<'d> {
    if request.payload.as_slice() != Some(b"flood".as_slice()) {
        state.invalid.set(true);
    }
    if let Some(fairness) = &state.ingress {
        fairness
            .flood_started
            .set(fairness.flood_started.get().saturating_add(1));
    } else {
        state.invalid.set(true);
    }
    Fixed::ok(b"flood")
}

#[sark_fiber::handler]
pub(crate) fn ingress_probe(state: &State) -> Fixed<'d> {
    if let Some(fairness) = &state.ingress {
        fairness.probe_seen_at.set(fairness.flood_started.get());
    } else {
        state.invalid.set(true);
    }
    Fixed::ok(b"probe")
}

#[sark_fiber::handler]
pub(crate) async fn blocked(state: &State, timer: Timer<'_>) -> Fixed<'d> {
    state.delay(timer, Duration::from_secs(5)).await;
    Fixed::ok(b"blocked")
}

#[sark_fiber::handler]
pub(crate) async fn repark(state: &State, timer: Timer<'_>) -> Fixed<'d> {
    state.delay(timer, Duration::from_secs(1)).await;
    state.delay(timer, Duration::from_secs(5)).await;
    Fixed::ok(b"parked")
}

pub(crate) const RETAINED_NAME: &[u8] = &[b'h'; 1024];

#[sark_fiber::handler]
pub(crate) async fn retained_header<'d>(
    request: HeaderReq,
    state: &State,
    timer: Timer<'_>,
) -> Reply<request::Bytes<'d>> {
    let pointer = request.name.as_slice().as_ptr();
    let id = request.name.id();
    if request.authority.id() != id
        || request.req.id() != id
        || request.team_id.id() != id
        || request.user_id.id() != id
    {
        state.invalid.set(true);
    }
    let auth_ptr = request.authority.as_slice().as_ptr();
    let team_ptr = request.team_id.as_slice().as_ptr();
    let user_ptr = request.user_id.as_slice().as_ptr();
    state.delay(timer, Duration::from_millis(25)).await;
    if request.name.as_slice().as_ptr() != pointer
        || request.authority.as_slice().as_ptr() != auth_ptr
        || request.team_id.as_slice().as_ptr() != team_ptr
        || request.user_id.as_slice().as_ptr() != user_ptr
        || request.authority.as_slice() != b"localhost"
        || request.name.as_slice() != RETAINED_NAME
        || request.req.as_slice() != b"request-query"
        || request.team_id.as_slice() != b"alpha"
        || request.user_id.as_slice() != b"beta"
    {
        state.invalid.set(true);
    }
    Reply::ok(request.name)
}

pub enum DuplexEcho<'a> {
    Echo(&'a Cell<usize>),
    Late,
    Wait,
}

impl Drop for DuplexEcho<'_> {
    fn drop(&mut self) {
        if let Self::Echo(drops) = self {
            drops.set(drops.get() + 1);
        }
    }
}

pub const STATIC_DUPLEX_INPUT: &[u8] = b"static-duplex";

pub const STATIC_DUPLEX_BODY: [u8; 256] = [b'd'; 256];

#[sark_fiber::request]
pub struct DuplexReq {
    #[header("x-duplex-header", default = "")]
    pub marker: storage::Shared,
}

#[sark_fiber::duplex]
pub(crate) fn duplex_echo<'state>(request: DuplexReq, state: &'state State) -> DuplexEcho<'state> {
    state.header.set(request.marker.try_into().ok());
    DuplexEcho::Echo(&state.duplex_drops)
}

pub const REFUSE_BODY_LEN: usize = 256;
pub static REFUSE_BODY: [u8; REFUSE_BODY_LEN] = [b'r'; REFUSE_BODY_LEN];

thread_local! {
    pub static REFUSALS: Cell<(usize, usize, usize)> = const { Cell::new((0, 0, 0)) };
}

enum RefuseSource<'a> {
    Borrowed(&'a [u8]),
    Owned(Vec<u8>),
}

pub(crate) struct RefuseBody<'a> {
    source: RefuseSource<'a>,
    guard: Option<Refusal>,
}

impl exact::Body for RefuseBody<'_> {
    fn encoded_len(&self) -> usize {
        REFUSE_BODY_LEN
    }
}

impl Encode for RefuseBody<'_> {
    fn encode<W: Sink<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        match &self.source {
            RefuseSource::Borrowed(bytes) => out.write_slice(bytes),
            RefuseSource::Owned(bytes) => out.write_slice(bytes),
        }
    }
}

impl Drop for RefuseBody<'_> {
    fn drop(&mut self) {
        let (bodies, guards, taken) = REFUSALS.get();
        REFUSALS.set((
            bodies + 1,
            guards + usize::from(self.guard.is_some()),
            taken + usize::from(self.guard.as_ref().is_some_and(Refusal::is_taken)),
        ));
    }
}

#[sark_fiber::request]
pub struct RefuseReq {
    #[header("x-name", default = "control")]
    pub mode: storage::Shared,
}

enum RefuseMode {
    Zero,
    One,
    Control,
}

#[sark_fiber::handler]
pub(crate) async fn refuse<'d>(request: RefuseReq) -> Output<(), RefuseBody<'d>, Encoded<true>> {
    Yield::new().await;
    let mode = match request.mode.as_slice() {
        b"0" => RefuseMode::Zero,
        b"1" => RefuseMode::One,
        _ => RefuseMode::Control,
    };
    drop(request);
    match mode {
        RefuseMode::Zero => Output::new(
            status::Code::OK,
            (),
            RefuseBody {
                source: RefuseSource::Borrowed(&REFUSE_BODY),
                guard: Some(Tracker::refuse(0)),
            },
        ),
        RefuseMode::One => {
            let guard = Tracker::refuse(1);
            let mut bytes = Vec::new();
            let Ok(()) = bytes.try_reserve_exact(REFUSE_BODY_LEN) else {
                unreachable!("reserve")
            };
            bytes.extend_from_slice(&REFUSE_BODY);
            Output::new(
                status::Code::OK,
                (),
                RefuseBody {
                    source: RefuseSource::Owned(bytes),
                    guard: Some(guard),
                },
            )
        }
        RefuseMode::Control => Output::new(
            status::Code::OK,
            (),
            RefuseBody {
                source: RefuseSource::Borrowed(&REFUSE_BODY),
                guard: None,
            },
        ),
    }
}

sark_fiber::define_task_route! {
    #[grpc]
    pub H2TaskApp: State => {
        POST "/decimal" => request(query) crate::common::route::baseline::sum,
        POST "/nested" => async(capacity = 8, body = json) nested,
        POST "/segmented" => segmented,
        POST "/large" => async(capacity = 8, body = json) large,
        POST "/quick" => async(capacity = 64, body = discarded) quick,
        POST "/physical" => async(capacity = 64, body = discarded) physical,
        POST "/unbounded" => unbounded,
        POST "/ingress-flood" => ingress_flood,
        POST "/ingress-probe" => ingress_probe,
        POST "/blocked" => async(capacity = 2, body = discarded) blocked,
        POST "/parked" => async(capacity = 8, body = discarded) repark,
        POST "/users/:user_id/teams/:team_id/retained-header" => request(path, header, query) async(capacity = 8, body = discarded) retained_header,
        GET "/pipeline" => crate::common::route::baseline::Full,
        GET "/lean" => crate::common::route::skip::Lean,
        GET "/no-date" => async(capacity = 1, body = discarded) crate::common::route::skip::no_date,
        HEAD "/pipeline" => crate::common::route::baseline::Full,
        POST "/tree0" => async(capacity = 1, body = discarded) quick,
        POST "/tree1" => async(capacity = 1, body = discarded) quick,
        POST "/tree2" => async(capacity = 1, body = discarded) quick,
        POST "/tree3" => async(capacity = 1, body = discarded) quick,
        POST "/tree4" => async(capacity = 1, body = discarded) quick,
        POST "/tree5" => async(capacity = 1, body = discarded) quick,
        POST "/tree6" => async(capacity = 1, body = discarded) quick,
        POST "/tree7" => async(capacity = 1, body = discarded) quick,
        scope "/guarded" guard (RejectHead,) => [
            POST "/body" => guarded,
            POST "/sync" => guarded,
            POST "/stream" => stream(capacity = 1) direct,
            CONNECT("sark-echo") "/duplex" => request(header) duplex_echo,
            POST "/task/:req" => request(path) async(capacity = 1, body = discarded) guarded_task,
        ],
        CONNECT "*" => request(header) duplex_echo,
        CONNECT("sark-echo") "/duplex" => request(header) duplex_echo,
        GET "/refuse" => request(header) async(capacity = 1, body = discarded) refuse,
        POST "/stream" => async stream(capacity = 2, body = discarded) stream_hold,
        POST "/direct/stream" => stream(capacity = 1) direct,
        POST "/direct/count" => request(query) stream(capacity = 1) crate::common::route::body::stream::counted,
        HEAD "/direct/count" => request(query) stream(capacity = 1) crate::common::route::body::stream::counted,
        HEAD "/count" => request(query) async stream(capacity = 1, body = discarded) crate::common::route::body::stream::counted_later,
    }
}

pub const LARGE_JSON_LEN: usize = 24 * 1024;

pub const LARGE_JSON: &[u8; LARGE_JSON_LEN] = &{
    let mut input = [b' '; LARGE_JSON_LEN];
    let prefix = b"{\"value\":1}";
    let mut index = 0;
    while index < prefix.len() {
        input[index] = prefix[index];
        index += 1;
    }
    input
};

pub const NESTED_JSON: &[u8] = br#"{"items":[{"id":-9223372036854775808,"value":"first","tags":["a"]},{"id":2,"value":"second","tags":["b","c"]}],"featured":{"id":9223372036854775807,"value":"retained","tags":[]}}"#;
