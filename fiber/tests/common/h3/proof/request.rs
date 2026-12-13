use std::{cell::Cell, num::NonZero};

use dope::core::driver::schedule::clock;
use o3::{
    base::time::Positive,
    buffer::storage,
    depot::{arena::slab::key, capacity, heap, heap::keyed},
};
use sark_core::{
    deadline::{
        Phase, Poll,
        config::Config,
        control::{Change, Control, Draft, Due, Policy, State},
        staging::Staging,
        timeline::Transition,
    },
    manifold::stream::Boundary,
};
use sark_h3::frame::{self, ErrorCode, Payload};
use sark_h3::manifold::requests;
use sark_http::field::{Entry, Lower, Pseudo, Source, Value};
use sark_http::literal;

use crate::common::h3::proof::Dispatch;

#[derive(Clone, Copy)]
pub struct Spec<'a> {
    pub(crate) connection: usize,
    pub head: Head<'a>,
    pub data: Data<'a>,
    pub expect: Expected<'a>,
    pub dispatch: Dispatch,
    pub read_after_polls: Option<(usize, usize)>,
}

impl<'a> Spec<'a> {
    pub fn new(path: &'a [u8], body: &'a [u8]) -> Self {
        Self {
            connection: 0,
            head: Head {
                method: b"POST",
                protocol: None,
                path,
                content_type: None,
                fields: None,
                wire: None,
            },
            data: Data {
                bytes: body,
                chunk_size: None,
                split: None,
                defer_tail: false,
                declared_body_len: None,
                boundary: Boundary::End,
                trailers: None,
            },
            expect: Expected {
                body: None,
                status: b"200",
                field: None,
                date: None,
                error: None,
                input_finished: true,
                connection_closed: false,
            },
            dispatch: Dispatch::Initial,
            read_after_polls: Some((0, 0)),
        }
    }

    pub fn response(mut self, status: &'a [u8], body: &'a [u8]) -> Self {
        self.expect.status = status;
        self.serves(body)
    }

    pub fn serves(mut self, body: &'a [u8]) -> Self {
        self.expect.body = Some(body);
        self
    }

    pub fn after(mut self, dispatch: Dispatch) -> Self {
        self.dispatch = dispatch;
        self
    }

    pub fn quick(dispatch: Dispatch) -> Self {
        Self::new(b"/async/quick", b"")
            .after(dispatch)
            .serves(b"quick")
    }

    pub fn split(mut self, at: usize) -> Self {
        self.data.split = Some(at);
        self
    }

    pub fn head(path: &'a [u8], bytes: &'a [u8]) -> Self {
        let mut request = Self::new(path, bytes).serves(b"");
        request.head.method = b"HEAD";
        request
    }

    pub fn json(path: &'a [u8], bytes: &'a [u8]) -> Self {
        let mut request = Self::new(path, bytes);
        request.head.content_type = Some(b"application/json");
        request
    }

    pub const INCOMPLETE: &'static str = "H3(Incomplete { stream_id: 0, buffered: 1, cause: VarInt(Underflow { actual: 0, required: 1 }) })";

    pub fn incomplete() -> Vec<u8> {
        let mut wire = [0x21, 0].repeat(33);
        wire.push(frame::TYPE_HEADERS.get() as u8);
        wire
    }

    pub const METADATA: [Entry<'static>; 7] = [
        Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"GET"))),
        Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))),
        Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/metadata"))),
        Entry::new(
            literal!(Lower::try_bytes(b"host")),
            literal!(Value::try_bytes(b"x")),
        ),
        Entry::new(
            literal!(Lower::try_bytes(b"x-ignored")),
            literal!(Value::try_bytes(b"discarded value")),
        ),
        Entry::new(
            literal!(Lower::try_bytes(b"x-name")),
            literal!(Value::try_bytes(b"alice")),
        ),
        Entry::fixed_len::<0>(),
    ];

    pub const POST_BODY: [Entry<'static>; 4] = [
        Entry::pseudo(Pseudo::Method, literal!(Value::try_bytes(b"POST"))),
        Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))),
        Entry::pseudo(
            Pseudo::Authority,
            literal!(Value::try_bytes(b"example.com")),
        ),
        Entry::pseudo(Pseudo::Path, literal!(Value::try_bytes(b"/body"))),
    ];

    pub fn length_head(len: usize) -> Result<Vec<u8>, String> {
        let length = len.to_string();
        let [method, scheme, host, path] = Self::POST_BODY;
        let fields = [
            method,
            scheme,
            host,
            path,
            Entry::new(
                literal!(Lower::try_bytes(b"content-length")),
                Value::try_bytes(length.as_bytes())
                    .map_err(|error| format!("decimal length: {error:?}"))?,
            ),
        ];

        Self::headers(fields)
    }

    pub fn headers(fields: impl Source) -> Result<Vec<u8>, String> {
        use sark_h3::qpack::encoder::Encoder;
        let mut block = Vec::new();
        Encoder::new()
            .encode(0, fields, &mut block)
            .map_err(|error| format!("request head: {error:?}"))?;
        let mut wire = Vec::new();
        Payload::encode(frame::TYPE_HEADERS, &block, &mut wire)
            .map_err(|error| format!("HEADERS frame: {error:?}"))?;
        Ok(wire)
    }

    pub fn bad_length(path: &'a [u8], body: &'a [u8], length: usize) -> Self {
        let mut request = Self::new(path, body);
        request.data.declared_body_len = Some(length);
        request.expect.error = Some(ErrorCode::Message);
        request.expect.input_finished = false;
        request
    }

    pub fn duplex(body: &'a [u8]) -> Self {
        let mut request = Self::new(b"/duplex", body);
        request.head.method = b"CONNECT";
        request.head.protocol = Some(b"sark-echo");
        request
    }

    pub fn reserved() -> Self {
        let mut request = Self::new(b"/body", b"");
        request.head.wire = Some(const { &[frame::TYPE_HEADERS.get() as u8] });
        request.data.boundary = Boundary::More;
        request.expect.input_finished = false;
        request
    }

    pub fn echo(body: &'a [u8]) -> Self {
        Self::new(b"/body", body).serves(body)
    }

    pub fn classic(body: &'a [u8]) -> Self {
        let mut request = Self::new(b"*", body);
        request.head.method = b"CONNECT";
        request
    }
}

#[derive(Clone, Copy)]
pub struct Head<'a> {
    pub(crate) method: &'a [u8],
    pub(crate) protocol: Option<&'a [u8]>,
    pub(crate) path: &'a [u8],
    pub content_type: Option<&'a [u8]>,
    pub fields: Option<&'a [Entry<'a>]>,
    pub wire: Option<&'a [u8]>,
}

#[derive(Clone, Copy)]
pub struct Data<'a> {
    pub bytes: &'a [u8],
    pub chunk_size: Option<NonZero<usize>>,
    pub split: Option<usize>,
    pub defer_tail: bool,
    pub declared_body_len: Option<usize>,
    pub boundary: Boundary,
    pub trailers: Option<&'a [Entry<'a>]>,
}

impl Data<'_> {
    pub(crate) fn end(&self) -> Boundary {
        if self.trailers.is_some() {
            Boundary::More
        } else {
            self.boundary
        }
    }
}

#[derive(Clone, Copy)]
pub struct Expected<'a> {
    pub body: Option<&'a [u8]>,
    pub status: &'a [u8],
    pub field: Option<(&'a [u8], &'a [u8])>,
    pub date: Option<bool>,
    pub error: Option<frame::ErrorCode>,
    pub input_finished: bool,
    pub connection_closed: bool,
}

#[sark_fiber::request]
pub(crate) struct BodyReq {
    #[raw_body]
    pub(crate) payload: storage::Shared,
}

#[sark_fiber::request]
pub(crate) struct StreamReq {
    #[path]
    pub(crate) kind: storage::Shared,
    #[raw_body]
    pub(crate) payload: storage::Shared,
}

#[sark_fiber::request]
pub(crate) struct SegmentReq {
    #[raw_body]
    pub(crate) payload: owned::Segments,
}

#[sark_fiber::request]
pub(crate) struct EmptyReq {}

#[sark_fiber::request]
pub(crate) struct NamedPathReq {
    /// Intentionally opposite to the route pattern.
    #[path]
    pub(crate) team_id: storage::Shared,
    #[path]
    pub(crate) user_id: storage::Shared,
}

#[sark_json::json(ordered, plain)]
pub(crate) struct JsonBody {
    pub(crate) value: storage::Shared,
}

#[sark_fiber::request(ordered)]
#[json_body(JsonBody)]
pub(crate) struct JsonReq {}

#[sark_json::json(ordered)]
pub(crate) struct LargeJson {
    pub(crate) value: u64,
}

#[sark_fiber::request(ordered)]
#[json_body(LargeJson)]
pub(crate) struct LargeJsonReq {}

#[sark_json::json(ordered)]
pub(crate) struct JsonItem {
    pub(crate) id: u64,
    pub(crate) value: storage::Shared,
    #[field(seq)]
    pub(crate) tags: Vec<storage::Shared>,
}

#[sark_json::json(ordered)]
pub(crate) struct JsonTree {
    #[field(seq, nested)]
    pub(crate) items: Vec<JsonItem>,
    #[field(nested)]
    pub(crate) featured: JsonItem,
}

#[sark_fiber::request(ordered)]
#[json_body(JsonTree)]
pub(crate) struct TreeReq {}

type Row = key::Handle<requests::Tag>;

pub struct HeadTimer<'a>(pub &'a Cell<Option<Row>>);

pub struct HeadState<'a, 'd> {
    opened: &'a Cell<Option<Row>>,
    timers: Control<'d, Row>,
}

impl<'a, 'd> Policy<'d, Row> for HeadTimer<'a> {
    type State = HeadState<'a, 'd>;

    fn try_state(&self, capacity: capacity::Count) -> Result<Self::State, heap::Error> {
        Ok(HeadState {
            opened: self.0,
            timers: Config::new(Phase::Head, Positive::from_secs::<3>()).try_state(capacity)?,
        })
    }
}

impl<'d> State<'d, Row> for HeadState<'_, 'd> {
    const ENABLED: bool = true;
    type Due = Due<Row>;
    type Staged = Staging<Row>;

    fn transition(
        &mut self,
        key: Row,
        step: Transition,
        now: clock::Moment<'d>,
    ) -> Result<Change, keyed::Error<Row>> {
        assert_eq!(self.opened.get(), Some(key));
        assert_eq!(
            self.timers.deadline().is_some(),
            step == Transition::HeadAdmitted
        );
        self.timers.transition(key, step, now)
    }

    fn config(&self) -> Option<&Config> {
        self.timers.config()
    }

    fn admit(&mut self, key: Row, draft: Draft<'d>) -> Result<Change, keyed::Error<Row>> {
        let change = self.timers.admit(key, draft)?;
        assert!(self.opened.replace(Some(key)).is_none());
        assert!(self.timers.deadline().is_some());
        Ok(change)
    }

    fn set_total(&mut self, key: Row, at: clock::Deadline<'d>) -> Result<(), keyed::Error<Row>> {
        self.timers.set_total(key, at)
    }

    fn cancel(&mut self, key: Row) -> Change {
        assert_eq!(self.opened.get(), Some(key));
        self.timers.cancel(key)
    }

    fn deadline(&self) -> Option<clock::Deadline<'d>> {
        self.timers.deadline()
    }

    fn poll_due(&mut self, now: clock::Moment<'d>) -> Poll<Self::Due> {
        self.timers.poll_due(now)
    }
}
