use std::{marker, mem, num, ops::ControlFlow};

use dope::core::dope_sys::thread::Thread as _;
use dope::core::driver::route::{Identity, KeyTag};
use dope::core::driver::schedule::{self, app::Work};
use dope::core::io::transfer;
use dope::core::{Backend, Errno, driver};
use dope::manifold::app::receive::Failure;
use dope::manifold::client::app::connect::Full;
use dope::manifold::client::app::failure::Observed;
use dope::manifold::client::app::request;
use dope::manifold::client::close::Request as _;
use dope::manifold::client::session::codec::staging::Buffered;
use dope::manifold::client::session::codec::storage;
use dope::manifold::client::session::{self, codec, response};
use dope::manifold::client::{app, attempt, close, conn, open, port};
use dope::manifold::network::connection::identity;
use dope::manifold::network::{
    connection::egress,
    wire,
};
use o3::{
    alloc::StrExt as _,
    base::cell::region,
    buffer::{self, resident, storage::Shared},
};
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

impl codec::Codec for Codec {
    type Staging = Buffered;

    fn staging(&self) -> Result<resident::staging::Plan, resident::staging::Error> {
        Ok(self.staging)
    }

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

#[doc(hidden)]
pub struct Logic<'s, 'd, H, M = Local, ID: Identity = KeyTag<0>> {
    root: &'s Port<'d, ID>,
    handler: H,
    mode: marker::PhantomData<M>,
}

impl<'s, 'd, H, M, ID: Identity + 's> dope::core::client::Provider<'d> for Logic<'s, 'd, H, M, ID> {
    type Client<'app>
        = client::Handle<'app, 'app, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: dope::core::client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        client::Handle {
            port: source.get_ref().root,
            _bound: bound,
        }
    }
}

impl<'s, 'd, H, M, ID: Identity> Logic<'s, 'd, H, M, ID> {
    pub const fn new(root: &'s Port<'d, ID>, handler: H) -> Self
    where
        'd: 's,
    {
        Self {
            root,
            handler,
            mode: marker::PhantomData,
        }
    }

    fn close(state: &mut Connection, close: &impl close::Request, reason: client::CloseReason) {
        close.request(state.close(reason));
    }

    fn reply(
        port: &Port<'d, ID>,
        id: conn::Id<'d, ID>,
        sink: egress::Queue<'_, 'd, Shared>,
        region: &mut region::Token<region::Identity<'d>>,
        reply: inbound::Reply<'_>,
    ) -> Result<(), client::Error> {
        if reply.opcode() == 0x8 && port.shared.is_closing(id) {
            return Ok(());
        }
        send::Sender::new(id, sink, port, region).reply(reply)
    }

    fn reject(
        port: &Port<'d, ID>,
        progress: &mut Progress,
        parser: &mut State,
        state: &mut Connection,
        pending: &mut response::flow::Pending<!>,
        error: Fault,
        id: conn::Id<'d, ID>,
        close: &impl close::Request,
        sink: egress::Queue<'_, 'd, Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> bool {
        let sent = if matches!(parser.phase, Phase::Active(_)) {
            let bytes = (error.close_code() as u16).to_be_bytes();
            Self::reply(port, id, sink, region, inbound::Reply::owed(0x8, &bytes))
        } else {
            Ok(())
        };
        match sent {
            Err(client::Error::Admission(_)) => {
                *progress = Progress::Failed(error);
                *pending = response::flow::Pending::InputBlocked;
                false
            }
            Err(cause) => {
                *progress = Progress::Active;
                Self::close(state, close, client::CloseReason::Send(cause));
                true
            }
            Ok(()) => {
                *progress = Progress::Active;
                parser.phase = Phase::Closed;
                Self::close(state, close, client::CloseReason::Decode(error));
                true
            }
        }
    }

    fn opened(
        &mut self,
        accept: [u8; 28],
        id: conn::Id<'d, ID>,
        state: &mut Connection,
        close: &conn::Closing,
        sink: egress::Queue<'_, 'd, Shared>,
        region: &mut region::Token<region::Identity<'d>>,
    ) where
        M: Event<'d, H, ID>,
    {
        let port = self.root;
        match state.open(accept) {
            Handshake::Opened => match port.shared.conn_id.bind(id, channel::Connection::Open) {
                identity::Bind::Bound => {}
                identity::Bind::Occupied => {
                    Self::close(
                        state,
                        close,
                        client::CloseReason::Local(close::LocalOrigin::Superseded),
                    );
                    return;
                }
            },
            Handshake::Rejected => {
                Self::close(state, close, client::CloseReason::Protocol);
                return;
            }
        }
        port.shared.wake_waiter();
        port.shared.wake();
        M::open(&mut self.handler, port, id, sink, region);
    }

    fn handshake(
        &mut self,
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
        let req = headers::Request::new(&self.root.codec.config, key.as_bytes());
        M::handshake(&mut self.handler, req, region)
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> session::Parser<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    type Codec = Codec;
    type Pending = !;

    fn codec(&self) -> &Self::Codec {
        &self.root.codec
    }

    fn decode<A: response::work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let more = 'decode: {
            let (storage, parser, state, pending) = conn.parts();
            let port = self.root;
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
                                Err(error) => {
                                    break 'opening Err(Fault::Open(HeadError::Head(error)));
                                }
                            };
                            if let Ok(fields) = &mut open.fields
                                && let Err(error) = fields.push(field.name(), field.value())
                            {
                                open.fields = Err(error);
                            }
                        }
                        let Some(head) = open.head.parts() else {
                            storage.progress = Progress::Connecting(open);
                            conn.direct();
                            return conn.wait(None);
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
                                    .finish(
                                        head.version(),
                                        head.status(),
                                        head.control().connection(),
                                    )
                                    .map_err(Fault::Handshake)
                            })
                            .map(|accept| (wire, accept));
                    }
                }
                Some(Progress::Failed(error)) => Err(error),
                None | Some(Progress::Active) => {
                    let inbound = match &mut parser.phase {
                        Phase::Active(inbound) => inbound,
                        Phase::Connecting | Phase::Closed => {
                            conn.direct();
                            return conn.wait(None);
                        }
                    };
                    let frame = match inbound.decode(
                        storage.source.as_ref(),
                        port.codec.config.max_frame_payload.get(),
                    ) {
                        Ok(inbound::Decode::Ready(frame)) => frame,
                        Ok(inbound::Decode::NeedMore) => {
                            let required = inbound.required();
                            conn.direct();
                            return conn.wait(required);
                        }
                        Err(error) => {
                            Self::reject(
                                port,
                                &mut storage.progress,
                                parser,
                                state,
                                pending,
                                Fault::Frame(error),
                                id,
                                close,
                                sink,
                                driver.region_token(),
                            );
                            break 'decode false;
                        }
                    };
                    let consumed =
                        match buffer::raw::Input::from(&mut storage.source)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, frame.frame_len())
                        {
                            Ok(consumed) => consumed,
                            Err(error) => {
                                Self::reject(
                                    port,
                                    &mut storage.progress,
                                    parser,
                                    state,
                                    pending,
                                    Fault::Input(error),
                                    id,
                                    close,
                                    sink,
                                    driver.region_token(),
                                );
                                break 'decode false;
                            }
                        };
                    let range = frame.range();
                    // SAFETY: decode admitted this complete frame within the same unchanged
                    // bytes borrow, so its private payload range remains in bounds.
                    let payload = unsafe { consumed.view().as_slice().get_unchecked(range) };
                    let prepared = match frame.prepare(payload) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            Self::reject(
                                port,
                                &mut storage.progress,
                                parser,
                                state,
                                pending,
                                Fault::Frame(error),
                                id,
                                close,
                                sink,
                                driver.region_token(),
                            );
                            break 'decode false;
                        }
                    };
                    match prepared {
                        inbound::Prepared::Message(message) => {
                            let message = message.commit();
                            let message = match &message {
                                crate::fragment::Message::WholeText(text) => {
                                    client::Message::Text(text)
                                }
                                crate::fragment::Message::WholeBinary(bytes) => {
                                    client::Message::Binary(bytes)
                                }
                                crate::fragment::Message::JoinedText(text) => {
                                    client::Message::Text(text)
                                }
                                crate::fragment::Message::JoinedBinary(bytes) => {
                                    client::Message::Binary(bytes)
                                }
                            };
                            M::message(&mut self.handler, message, driver.region_token());
                        }
                        inbound::Prepared::Fragment(fragment) => fragment.commit(),
                        inbound::Prepared::Pong(pong) => {
                            M::message(
                                &mut self.handler,
                                client::Message::Pong(pong.commit()),
                                driver.region_token(),
                            );
                        }
                        inbound::Prepared::Required(need) => {
                            let sent =
                                Self::reply(port, id, sink, driver.region_token(), need.reply());
                            if matches!(&sent, Err(client::Error::Admission(_))) {
                                *pending = response::flow::Pending::InputBlocked;
                                break 'decode false;
                            }
                            let event = need.commit();
                            if let Err(error) = sent {
                                Self::close(state, close, client::CloseReason::Send(error));
                            } else {
                                match event {
                                    inbound::Event::Ping(bytes) => {
                                        M::message(
                                            &mut self.handler,
                                            client::Message::Ping(bytes),
                                            driver.region_token(),
                                        );
                                    }
                                    inbound::Event::Close(frame) => {
                                        parser.phase = Phase::Closed;
                                        port.shared.conn_id.clear(id);
                                        port.shared.wake();
                                        let reason = match frame.reason().try_to_owned() {
                                            Ok(reason) => client::CloseReason::RemoteClose {
                                                code: frame.code(),
                                                reason,
                                            },
                                            Err(error) => client::CloseReason::Allocation(error),
                                        };
                                        Self::close(state, close, reason);
                                    }
                                }
                            }
                        }
                    }
                    consumed.commit();
                    break 'decode true;
                }
            };
            let (wire, accept) = match ready {
                Ok(ready) => ready,
                Err(error) => {
                    Self::reject(
                        port,
                        &mut storage.progress,
                        parser,
                        state,
                        pending,
                        error,
                        id,
                        close,
                        sink,
                        driver.region_token(),
                    );
                    break 'decode false;
                }
            };
            let consumed = match buffer::raw::Input::from(&mut storage.source)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, wire)
            {
                Ok(consumed) => consumed,
                Err(error) => {
                    Self::reject(
                        port,
                        &mut storage.progress,
                        parser,
                        state,
                        pending,
                        Fault::Input(error),
                        id,
                        close,
                        sink,
                        driver.region_token(),
                    );
                    break 'decode false;
                }
            };
            self.opened(accept, id, state, close, sink, driver.region_token());
            consumed.commit();
            parser.phase = Phase::Active(inbound::Inbound::new(
                port.codec.config.max_message_size.get(),
            ));
            true
        };
        conn.direct();
        Ok(more)
    }

    fn decode_eof<A: response::work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        if !conn.admit(work) {
            return Ok(false);
        }
        let (storage, parser, state, pending) = conn.parts();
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
        if let Some(error) = error
            && !Self::reject(
                self.root,
                &mut storage.progress,
                parser,
                state,
                pending,
                error,
                id,
                close,
                sink,
                driver.region_token(),
            )
        {
            return Ok(false);
        }
        conn.clear(&self.root.codec);
        Ok(true)
    }
}
impl<'s, 'w, 'd: 'w, ID: Identity, H, M, W> app::Application<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    type ConnState = Connection;
    type Continuation = app::resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Enabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, ID>,
    ) {
        self.root.shared.wake_waiter();
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.root.shared.wake_waiter();
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.root.shared.wake_waiter();
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, ID>,
        state: &mut Self::ConnState,
        close: &impl close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        Self::close(state, close, client::CloseReason::Io(error));
    }

    fn clear_send(
        &mut self,
        id: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        work: Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let mut drain = match self.root.io.retire(id, work, driver.region_token()) {
            ControlFlow::Break(done) => return done,
            ControlFlow::Continue(drain) => drain,
        };
        while let o3::mem::quota::Admission::Item(payload) = drain.take() {
            drop(payload);
        }
        drain.finish()
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.root.shared.conn_id.clear(id);
        self.root.shared.wake_waiter();
        self.root.shared.wake();
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, ID, Self>,
        state: &mut Self::ConnState,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let transmit = transmit.take();
        let id = proof.connection();
        self.root.shared.conn_id.clear(id);
        self.root.shared.wake_waiter();
        self.root.shared.wake();
        let closed = client::Closed {
            reason: state.take_reason(*reason),
            transmit,
        };
        M::close(&mut self.handler, closed, driver.region_token());
    }

    fn park(
        &mut self,
        work: Work<'_, 'd>,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.root.shared.flush_wake(work);
    }

    fn shutdown(&mut self) {
        self.root.shared.wake_waiter();
        self.root.shared.wake();
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity, H, M, W> app::Connected<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn register(&self, entry: &conn::Activation<'_, 'd, ID>) -> app::Admission {
        match self.root.io.try_activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(error::Open::Unknown | error::Open::Exhausted) => app::Admission::Rejected(
                close::Directive::cut_final(close::Reason::Capacity(close::Capacity::Transport)),
            ),
            Err(error::Open::Occupied) => app::Admission::Rejected(close::Directive::cut_final(
                close::Reason::Local(close::LocalOrigin::ResourceFailure),
            )),
        }
    }

    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, ID>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        sink: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let req = match self.handshake(state, driver.region_token()) {
            Ok(req) => req,
            Err(error) => {
                close.request(state.close(client::CloseReason::Handshake(error)));
                return;
            }
        };
        if let Err(rejected) = sink.try_enqueue(driver.region_token(), req.into_shared()) {
            close.request(state.close(client::CloseReason::Egress(*rejected.error())));
        }
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> app::Requests<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let port = self.root;
        if port.io.drain_ready(requests).is_some_and(|sender| {
            port.shared
                .send_plan
                .get()
                .is_some_and(|plan| sender.can_admit(plan))
        }) {
            port.shared.wake_waiter();
        }
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity, H, M, W> app::Failed<'w, 'd, W, ID> for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        _: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.shared.wake();
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity, H, M, W> app::Exhausted<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, ID>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.root.shared.exhaust(cause);
    }
}
