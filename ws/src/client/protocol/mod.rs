use std::{marker, mem, num, ops::ControlFlow};

use dope::core::{Backend, Errno, driver};
use dope::core::dope_sys::thread::Thread as _;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::app::Work;
use dope::core::io::socket;
use dope::manifold::app::dispatch::identity;
use dope::manifold::client::{app, attempt, close, conn, open, port};
use dope::manifold::client::app::admit::Registered;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::request;
use dope::manifold::client::session::app::drain::Ready;
use dope::manifold::client::session::{codec, policy, response, turns};
use dope::manifold::client::session::codec::{mode, staging, storage};
use dope::manifold::client::session::codec::staging::Buffered;
use dope::manifold::client::session::protocol::{Spec, Stored};
use dope::manifold::service::bindings;
use dope::manifold::network::connection::egress;
use o3::{
    alloc::StrExt as _,
    base::cell::region,
    buffer::{self, hold, resident, storage::Shared},
};
use policy::admit;
use port::error;
use sark_http::{
    h1::{
        codec::decode::response::Error as HeadError,
        head::{ParseError, response as http_response},
    },
    payload::response::{Method, status::Code},
};

use crate::{
    client::{
        self, CloseReason, Config, Fault,
        channel::{self, Port},
        headers,
        mode::{Local, event::Event},
        send,
    },
    frame::Plan,
    inbound,
    upgrade::{self, response::Admission},
};

pub(super) enum Phase {
    Connecting,
    Active(inbound::Inbound<inbound::ServerPeer>),
    Closed,
}

pub struct State {
    pub(super) phase: Phase,
}

fn more<'id, 'input, 'd, R: buffer::Cursor, T>(
    input: &codec::Input<'id, 'input, 'd, R>,
) -> codec::Parse<'id, T> {
    match input.need_more(None) {
        Some(need) => codec::Parse::More(need),
        None => codec::Parse::CapacityExhausted,
    }
}

impl Default for State {
    fn default() -> Self {
        Self {
            phase: Phase::Connecting,
        }
    }
}

#[derive(Default)]
enum Status {
    #[default]
    Idle,
    Connecting([u8; 28]),
    Open,
    Closing(CloseReason),
}

#[derive(Default)]
#[repr(transparent)]
pub struct Connection(Status);

pub(super) enum Handshake {
    Opened,
    Rejected,
}

impl Connection {
    pub(super) fn begin(&mut self, expected: [u8; 28]) {
        self.0 = Status::Connecting(expected);
    }

    pub(super) fn open(&mut self, accept: [u8; 28]) -> Handshake {
        match &mut self.0 {
            Status::Connecting(expected) if *expected == accept => {
                self.0 = Status::Open;
                Handshake::Opened
            }
            Status::Idle | Status::Connecting(_) | Status::Open | Status::Closing(_) => {
                Handshake::Rejected
            }
        }
    }

    pub(super) fn close(&mut self, reason: CloseReason) -> close::Directive {
        let cause = reason.lifecycle();
        match &mut self.0 {
            Status::Closing(_) => {}
            state @ (Status::Idle | Status::Connecting(_) | Status::Open) => {
                *state = Status::Closing(reason);
            }
        }
        close::Directive::reconnect(cause)
    }

    pub(super) fn take_reason(&mut self, cause: close::Reason) -> CloseReason {
        match mem::replace(&mut self.0, Status::Idle) {
            Status::Closing(reason) => reason,
            Status::Idle | Status::Connecting(_) | Status::Open => match cause {
                close::Reason::Local(origin) => CloseReason::Local(origin),
                close::Reason::Capacity(cause) => CloseReason::Capacity(cause),
                close::Reason::EndpointRetired => CloseReason::EndpointRetired,
                close::Reason::Transport => CloseReason::Transport,
                close::Reason::Timeout(kind) => CloseReason::Timeout(kind),
                close::Reason::Protocol | close::Reason::Remote => CloseReason::Protocol,
                close::Reason::Receive(error) => CloseReason::Receive(error),
                close::Reason::Ingress(cause) => CloseReason::Ingress(cause),
                close::Reason::Egress(cause) => CloseReason::Reserve(cause),
            },
        }
    }
}

const _: () = assert!(mem::size_of::<Connection>() == mem::size_of::<Status>());
const _: () = assert!(
    mem::size_of::<Connection>() <= mem::size_of::<CloseReason>() + mem::size_of::<usize>()
);

pub struct Codec {
    pub(super) config: Config,
    pub(super) staging: resident::staging::Plan,
}

impl Codec {
    pub(super) fn try_new(config: Config) -> Result<Self, resident::staging::Error> {
        let limit = config.max_frame_payload;
        let Ok(payload) = num::NonZero::<u32>::try_from(limit) else {
            return Err(resident::staging::Error::LimitTooLarge { limit });
        };
        let limit = Plan::capacity(payload).get().max(headers::MAX_BYTES);
        let staging = resident::staging::Plan::new(headers::MAX_BYTES, limit)?;
        Ok(Self { config, staging })
    }
}

impl codec::Codec for Codec {
    type Head<'input, 'd, R: buffer::Cursor>
        = ()
    where
        R: 'input,
        'd: 'input;
    type Error = Fault;
    type Staging = Buffered;

    fn staging(&self) -> Result<resident::staging::Plan, resident::staging::Error> {
        Ok(self.staging)
    }
}

/// The exact append-only source and its retained opening progress.
pub struct Storage<S> {
    source: S,
    progress: Progress,
}

enum Progress {
    Connecting(Open),
    Active,
    Failed(Fault),
}

impl Progress {
    fn new(state: &State) -> Self {
        match state.phase {
            Phase::Connecting => Self::Connecting(Open::new()),
            Phase::Active(_) | Phase::Closed => Self::Active,
        }
    }
}

struct Open {
    head: http_response::raw::State,
    fields: Result<Admission, upgrade::Error>,
    offset: usize,
}

impl Open {
    fn new() -> Self {
        use sark_http::h1::head::Limit;
        Self {
            head: http_response::raw::State::new(
                Method::Other,
                Limit::RESPONSE.with_bytes(headers::MAX_BYTES),
            ),
            fields: Ok(Admission::default()),
            offset: 0,
        }
    }
}

impl codec::Stateful for Codec {
    type State<'d> = State;
    type Storage<S> = Storage<S>;

    fn state<'d>(&self, _: resident::Budget<'d>) -> Self::State<'d> {
        State::default()
    }

    fn storage<'d, S>(&self, source: S, state: &State) -> Storage<S> {
        Storage {
            source,
            progress: Progress::new(state),
        }
    }

    fn source<S: buffer::raw::Source>(storage: &Storage<S>) -> &S {
        &storage.source
    }

    fn edit<S>(storage: &mut Storage<S>) -> storage::Edit<'_, S> {
        storage::Edit::new(&mut storage.source)
    }

    fn restart<'a, 'd, S>(
        &self,
        storage: &'a mut Storage<S>,
        state: &State,
    ) -> storage::Edit<'a, S> {
        storage.progress = Progress::new(state);
        Self::edit(storage)
    }
}

const MAX_CONNECTIONS: usize = u32::MAX as usize;

type Owner<'life, 'd, H, M, ID> =
    bindings::endpoint::State<'life, 'd, Port<'d, ID>, Logic<H, M, ID>, ID, MAX_CONNECTIONS>;

#[doc(hidden)]
pub struct Logic<H, M = Local, ID: Identity = KeyTag<0>> {
    handler: H,
    mode: marker::PhantomData<(M, ID)>,
}

impl<H, M, ID: Identity> Logic<H, M, ID> {
    pub const fn new(inner: H) -> Self {
        Self {
            handler: inner,
            mode: marker::PhantomData,
        }
    }

    fn close<'d>(
        parts: &mut turns::Parts<'_, 'd, Connection, Shared, ID>,
        reason: client::CloseReason,
    ) {
        let rule = parts.state.close(reason);
        parts.request(rule);
    }

    fn reply<'d>(
        port: &Port<'d, ID>,
        reply: inbound::Reply<'_>,
        ctx: &mut turns::Context<'_, 'd, Connection, Shared, ID>,
    ) -> Result<(), client::Error> {
        let mut parts = ctx.parts();
        let conn = parts.conn_id;
        if reply.opcode() == 0x8 && port.shared.is_closing(conn) {
            return Ok(());
        }
        send::Sender::new(conn, parts.sink, port, parts.driver.region_token()).reply(reply)
    }

    fn reject<'d>(
        port: &Port<'d, ID>,
        progress: &mut Progress,
        parser: &mut State,
        error: Fault,
        ctx: &mut turns::Context<'_, 'd, Connection, Shared, ID>,
    ) -> response::Direct {
        let sent = if matches!(parser.phase, Phase::Active(_)) {
            let bytes = (error.close_code() as u16).to_be_bytes();
            Self::reply(port, inbound::Reply::owed(0x8, &bytes), ctx)
        } else {
            Ok(())
        };
        match sent {
            Err(client::Error::Admission(_)) => {
                *progress = Progress::Failed(error);
                response::Direct::RetryInput
            }
            Err(cause) => {
                *progress = Progress::Active;
                Self::close(&mut ctx.parts(), client::CloseReason::Send(cause));
                response::Direct::Committed
            }
            Ok(()) => {
                *progress = Progress::Active;
                parser.phase = Phase::Closed;
                Self::close(&mut ctx.parts(), client::CloseReason::Decode(error));
                response::Direct::Committed
            }
        }
    }

    fn opened<'d>(
        &mut self,
        port: &Port<'d, ID>,
        accept: [u8; 28],
        ctx: &mut turns::Context<'_, 'd, Connection, Shared, ID>,
    )
    where
        M: Event<'d, H, ID>,
    {
        let mut parts = ctx.parts();
        let conn = parts.conn_id;
        match parts.state.open(accept) {
            Handshake::Opened => match port.shared.conn_id.bind(conn, channel::Connection::Open) {
                identity::Bind::Bound => {}
                identity::Bind::Occupied => {
                    Self::close(
                        &mut parts,
                        client::CloseReason::Local(close::LocalOrigin::Superseded),
                    );
                    return;
                }
            },
            Handshake::Rejected => {
                Self::close(&mut parts, client::CloseReason::Protocol);
                return;
            }
        }
        port.shared.wake_waiter();
        port.shared.wake();
        M::open(&mut self.handler, port, &mut parts);
    }

    fn frame<'id, 'input, 'd, S>(
        &mut self,
        port: &Port<'d, ID>,
        input: codec::Input<'id, 'input, 'd, S>,
        parser: &mut State,
        progress: &mut Progress,
        ctx: &mut turns::Context<'_, 'd, Connection, Shared, ID>,
    ) -> Result<codec::Parse<'id, response::Direct>, response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d>,
        M: Event<'d, H, ID>,
    {
        let inbound = match &mut parser.phase {
            Phase::Active(inbound) => inbound,
            Phase::Connecting | Phase::Closed => return Ok(more(&input)),
        };
        let bytes = input.as_slice();
        let frame = match inbound.decode(bytes, port.codec.config.max_frame_payload.get()) {
            Ok(inbound::Decode::Ready(frame)) => frame,
            Ok(inbound::Decode::NeedMore) => {
                return Ok(match inbound.required() {
                    Some(target) => match input.need_to(target) {
                        Some(need) => codec::Parse::More(need),
                        None => codec::Parse::CapacityExhausted,
                    },
                    None => more(&input),
                });
            }
            Err(error) => {
                return Err(Self::reject(port, progress, parser, Fault::Frame(error), ctx));
            }
        };
        let consumed = match input.try_consumed(frame.frame_len()) {
            Ok(consumed) => consumed,
            Err(error) => {
                return Err(Self::reject(port, progress, parser, Fault::Input(error), ctx));
            }
        };
        let range = frame.range();
        // SAFETY: decode admitted this complete frame within the same unchanged
        // bytes borrow, so its private payload range remains in bounds.
        let payload = unsafe { bytes.get_unchecked(range) };
        let prepared = match frame.prepare(payload) {
            Ok(prepared) => prepared,
            Err(error) => {
                return Err(Self::reject(port, progress, parser, Fault::Frame(error), ctx));
            }
        };
        match prepared {
            inbound::Prepared::Message(message) => {
                let message = message.commit();
                let message = match &message {
                    crate::fragment::Message::WholeText(text) => client::Message::Text(text),
                    crate::fragment::Message::WholeBinary(bytes) => client::Message::Binary(bytes),
                    crate::fragment::Message::JoinedText(text) => client::Message::Text(text),
                    crate::fragment::Message::JoinedBinary(bytes) => client::Message::Binary(bytes),
                };
                M::message(&mut self.handler, message, &mut ctx.parts());
            }
            inbound::Prepared::Fragment(fragment) => fragment.commit(),
            inbound::Prepared::Pong(pong) => {
                M::message(
                    &mut self.handler,
                    client::Message::Pong(pong.commit()),
                    &mut ctx.parts(),
                );
            }
            inbound::Prepared::Required(need) => {
                let sent = Self::reply(port, need.reply(), ctx);
                if matches!(&sent, Err(client::Error::Admission(_))) {
                    return Ok(codec::Parse::Item {
                        head: response::Direct::RetryInput,
                        consumed,
                    });
                }
                let event = need.commit();
                if let Err(error) = sent {
                    Self::close(&mut ctx.parts(), client::CloseReason::Send(error));
                } else {
                    let mut parts = ctx.parts();
                    match event {
                        inbound::Event::Ping(bytes) => {
                            M::message(
                                &mut self.handler,
                                client::Message::Ping(bytes),
                                &mut parts,
                            );
                        }
                        inbound::Event::Close(close) => {
                            parser.phase = Phase::Closed;
                            port.shared.conn_id.clear(parts.conn_id);
                            port.shared.wake();
                            let reason = match close.reason().try_to_owned() {
                                Ok(reason) => client::CloseReason::RemoteClose {
                                    code: close.code(),
                                    reason,
                                },
                                Err(error) => client::CloseReason::Allocation(error),
                            };
                            Self::close(&mut parts, reason);
                        }
                    }
                }
            }
        }
        Ok(codec::Parse::Item { head: response::Direct::Committed, consumed })
    }
    fn handshake<'d>(
        &mut self,
        port: &Port<'d, ID>,
        state: &mut Connection,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<headers::Encoded, client::Error>
    where
        M: Event<'d, H, ID>,
    {
        let mut bytes = mem::MaybeUninit::uninit();
        let nonce = Backend::entropy::<16>(&mut bytes).map_err(client::Error::Entropy)?;
        let key = crate::upgrade::Key::from_nonce(*nonce);
        state.begin(key.accept());
        let req = headers::Request::new(&port.codec.config, key.as_bytes());
        M::handshake(&mut self.handler, req, region)
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M>
    Spec<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    type Codec = Codec;
    type Connect = Full;
    type ConnState = Connection;
    type Failure = Observed;
    type Mode = mode::Stored;
    type Receipt = ();
    type Requests = request::Enabled;
    type Response = response::Immediate;
    type Send = Shared;

    fn codec<'a>(owner: &'a Owner<'life, 'd, H, M, ID>) -> &'a Self::Codec {
        &owner.root().codec
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M: Event<'d, H, ID>>
    Stored<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn decode<S>(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: conn::Id<'d, ID>,
        storage: &mut Storage<S>,
        parser: &mut State,
        budget: &resident::Budget<'d>,
        limit: staging::Limit,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let port = owner.root();
        let logic = owner.logic_mut();
        let progress = match storage.progress {
            Progress::Active => None,
            _ => Some(mem::replace(&mut storage.progress, Progress::Active)),
        };
        let ready = match progress {
            Some(Progress::Connecting(mut open)) => {
                use sark_http::h1::head::Limit;
                let source = storage.source.as_ref();
                'opening: loop {
                    // SAFETY: completed heads admit offset in this unchanged input;
                    // source edits restart Open before another read.
                    let input = unsafe { source.get_unchecked(open.offset..) };
                    loop {
                        let field = match unsafe { open.head.read_from(input) } {
                            Ok(Some(field)) => field,
                            Ok(None) => break,
                            Err(error) => break 'opening Err(Fault::Open(HeadError::Head(error))),
                        };
                        if let Ok(fields) = &mut open.fields
                            && let Err(error) = fields.push(field.name(), field.value())
                        {
                            open.fields = Err(error);
                        }
                    }
                    let Some(head) = open.head.parts() else {
                        storage.progress = Progress::Connecting(open);
                        return codec::Input::wait(&storage.source, budget, limit, None);
                    };
                    let head = match head.admit() {
                        Ok(head) => head,
                        Err(error) => break Err(Fault::Open(HeadError::Framing(error))),
                    };
                    let wire = num::NonZero::<usize>::MIN
                        .saturating_add(open.offset + head.wire_len().get() as usize - 1);
                    let fields = mem::replace(&mut open.fields, Ok(Admission::default()));
                    if head.status().is_info() && head.status() != Code::SWITCHING_PROTOCOLS {
                        open.offset = wire.get();
                        open.head = http_response::raw::State::new(
                            Method::Other,
                            Limit::RESPONSE.with_bytes(headers::MAX_BYTES - open.offset),
                        );
                        continue;
                    }
                    break fields
                        .map_err(ParseError::Sink)
                        .map_err(HeadError::Head)
                        .map_err(Fault::Open)
                        .and_then(|fields| {
                            fields
                                .finish(head.version(), head.status(), head.control().connection())
                                .map_err(Fault::Handshake)
                        })
                        .map(|accept| (wire, accept));
                }
            }
            Some(Progress::Failed(error)) => Err(error),
            None | Some(Progress::Active) => {
                return codec::Input::commit(&mut storage.source, budget, limit, |input| {
                    logic.frame(port, input, parser, &mut storage.progress, ctx)
                });
            }
        };
        let (wire, accept) = match ready {
            Ok(ready) => ready,
            Err(error) => {
                return codec::Step::rejected(Self::reject(
                    port, &mut storage.progress, parser, error, ctx,
                ));
            }
        };
        let step = codec::Input::commit(&mut storage.source, budget, limit, |input| {
            let consumed = match input.try_consumed(wire) {
                Ok(consumed) => consumed,
                Err(error) => {
                    return Err(Self::reject(
                        port, &mut storage.progress, parser, Fault::Input(error), ctx,
                    ));
                }
            };
            logic.opened(port, accept, ctx);
            Ok(codec::Parse::Item { head: response::Direct::Committed, consumed })
        });
        if step.has_consumed() {
            parser.phase = Phase::Active(inbound::Inbound::new(
                port.codec.config.max_message_size.get(),
            ));
        }
        step
    }

    fn finish<S>(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        input: &mut (Storage<S>, State),
        _: &resident::Budget<'d>,
        _: staging::Limit,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) -> Result<codec::Finish<response::Direct>, response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (storage, parser) = input;
        let progress = mem::replace(&mut storage.progress, Progress::Active);
        let error = if let Progress::Failed(error) = progress {
            Some(error)
        } else {
            storage.progress = progress;
            let actual = storage.source.as_ref().len();
            match &parser.phase {
                Phase::Connecting if actual != 0 => Some(Fault::OpenTail { actual }),
                Phase::Active(_) if actual != 0 => Some(Fault::FrameTail { actual }),
                Phase::Connecting | Phase::Active(_) | Phase::Closed => None,
            }
        };
        match error {
            Some(error) => Err(Self::reject(
                owner.root(), &mut storage.progress, parser, error, ctx,
            )),
            None => Ok(codec::Finish::Empty),
        }
    }
}
impl<'life, 'd: 'life, ID: Identity, H, M>
    admit::Register<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn register(
        owner: &Owner<'life, 'd, H, M, ID>,
        entry: &conn::Activation<'_, 'd, ID>,
    ) -> app::Admission {
        match owner.root().io.try_activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(error::Open::Unknown | error::Open::Exhausted) => app::Admission::Rejected(
                close::Directive::cut_final(close::Reason::Capacity(close::Capacity::Transport)),
            ),
            Err(error::Open::Occupied) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Local(close::LocalOrigin::ResourceFailure),
            )),
        }
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M: Event<'d, H, ID>>
    policy::Connected<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    type Activation = Registered;

    fn connect(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        _: socket::Addr,
        mut ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        let port = owner.root();
        let logic = owner.logic_mut();
        let req = match logic.handshake(port, ctx.state, ctx.driver.region_token()) {
            Ok(req) => req,
            Err(error) => {
                ctx.close
                    .request(ctx.state.close(client::CloseReason::Handshake(error)));
                return;
            }
        };
        match ctx
            .sink
            .try_enqueue(ctx.driver.region_token(), req.into_shared())
        {
            Ok(()) => {}
            Err(rejected) => {
                ctx.close.request(
                    ctx.state
                        .close(client::CloseReason::Egress(*rejected.error())),
                );
            }
        }
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life, H, M: Event<'d, H, ID>>
    policy::Lifecycle<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    type Drain = Ready;

    fn io_fail(
        _: &mut Owner<'life, 'd, H, M, ID>,
        error: Errno,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
    ) {
        Self::close(&mut ctx.parts(), client::CloseReason::Io(error));
    }

    fn clear_send<'turn>(
        owner: &Owner<'life, 'd, H, M, ID>,
        conn: conn::Id<'d, ID>,
        ctx: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        let (work, region) = ctx.parts();
        let mut drain = match owner.root().io.retire(conn, work, region) {
            ControlFlow::Break(done) => return done,
            ControlFlow::Continue(drain) => drain,
        };
        while let o3::mem::quota::Admission::Item(payload) = drain.take() {
            drop(payload);
        }
        drain.finish()
    }

    fn quarantine(
        owner: &Owner<'life, 'd, H, M, ID>,
        conn: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let shared = &owner.root().shared;
        shared.conn_id.clear(conn);
        shared.wake_waiter();
        shared.wake();
    }

    fn disconnect(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        mut ctx: turns::Retired<'_, 'd, Self::ConnState, ID, Owner<'life, 'd, H, M, ID>>,
    ) {
        let reason = ctx.reason();
        let transmit = ctx.take_transmit();
        let (link, state, region) = ctx.into_parts();
        let conn = link.connection();
        let port = owner.root();
        let logic = owner.logic_mut();
        port.shared.conn_id.clear(conn);
        port.shared.wake_waiter();
        port.shared.wake();
        let closed = client::Closed {
            reason: state.take_reason(reason),
            transmit,
        };
        M::close(&mut logic.handler, closed, region);
    }
}

impl<'life, 'd: 'life, ID: Identity + 'life, H, M>
    policy::Output<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn flush<'w, W: dope::manifold::network::wire::Spec + 'w>(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, ID>,
        _: dope::manifold::client::session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        owner.root().shared.wake_waiter()
    }

    fn sent(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        owner.root().shared.wake_waiter();
    }

    fn cancel(
        owner: &Owner<'life, 'd, H, M, ID>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        owner.root().shared.wake_waiter();
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M>
    policy::Requests<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn drain(
        owner: &Owner<'life, 'd, H, M, ID>,
        reqs: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = owner.root();
        if port.io.drain_ready(reqs).is_some_and(|sender| {
            port.shared
                .send_plan
                .get()
                .is_some_and(|plan| sender.can_admit(plan))
        }) {
            port.shared.wake_waiter();
        }
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M>
    policy::Scheduling<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn park<'turn>(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        work: Work<'turn, 'd>,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        owner.root().shared.flush_wake(work);
    }

    fn shutdown(owner: &mut Owner<'life, 'd, H, M, ID>) {
        owner.root().shared.wake_waiter();
        owner.root().shared.wake();
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M>
    policy::Failed<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn failed(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        owner.root().shared.wake();
    }
}

impl<'life, 'd: 'life, ID: Identity, H, M>
    policy::Exhausted<'life, 'd, Port<'d, ID>, ID, MAX_CONNECTIONS> for Logic<H, M, ID>
{
    fn exhaust(
        owner: &mut Owner<'life, 'd, H, M, ID>,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        owner.root().shared.exhaust(cause);
    }
}
