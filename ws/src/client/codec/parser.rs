use crate::{
    client::{
        self, CloseReason, Fault,
        codec::{
            Codec, Logic,
            inputs::{Phase, Progress},
            opening,
        },
        mode::event::Event,
        send::Sender,
    },
    fragment, inbound,
    upgrade::response::Admission,
};
use dope::core::{
    driver::{
        self,
        route::Identity,
        schedule::{app::Work, ready},
    },
    io::transfer,
};
use dope::manifold::{
    app::receive::Failure,
    client::{
        close, conn,
        session::{
            self,
            response::{self, work},
        },
    },
    network::{
        conn::{egress, egress::metadata::Queue},
        wire,
    },
};
use o3::{
    alloc::StrExt as _,
    base::cell::region,
    buffer::{self, resident, storage::Shared},
    mem::quota,
};
use sark_http::{h1::head::ParseError, payload::response::status::Code};
use std::{convert::Infallible, mem, num::NonZero, ops::ControlFlow};

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, H, M, W> session::Parser<'w, 'd, W, ID>
    for Logic<'s, 'd, H, M, ID>
where
    M: Event<'d, H, ID>,
    W: wire::Spec + 'd,
{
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
        while let quota::Admission::Item(payload) = drain.take() {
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

    type Observation = ();
    type Codec = Codec;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.root.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        sink: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let (storage, parser, state, pending) = conn.parts();
        let port = self.root;
        let region = driver.region_token();
        let result = 'step: {
            let fault = 'read: {
                match &mut storage.progress {
                    Progress::Failed(error) => break 'read *error,
                    Progress::Connecting(open) => {
                        let source = storage.source.as_ref();
                        let (wire, accept) = loop {
                            // SAFETY: Storage resets opening progress on source edits. Previous
                            // complete heads bound this offset in the unchanged prefix.
                            let input = unsafe { source.get_unchecked(open.offset..) };
                            loop {
                                // SAFETY: this head retains the same prefix across incremental reads.
                                let field = match unsafe { open.head.read_from(input) } {
                                    Ok(Some(field)) => field,
                                    Ok(None) => break,
                                    Err(error) => break 'read Fault::Head(error),
                                };
                                if let Ok(fields) = &mut open.fields
                                    && let Err(error) = fields.push(field.name(), field.value())
                                {
                                    open.fields = Err(error);
                                }
                            }
                            let Some(head) = open.head.parts() else {
                                break 'step ControlFlow::Break(None);
                            };
                            let head = match head.admit() {
                                Ok(head) => head,
                                Err(error) => break 'read Fault::Framing(error),
                            };
                            let wire = NonZero::<usize>::MIN
                                .saturating_add(open.offset + head.wire_len().get() as usize - 1);
                            if head.status().is_info() && head.status() != Code::SWITCHING_PROTOCOLS
                            {
                                *open = opening::Opening::new(wire.get());
                                continue;
                            }
                            let fields =
                                match mem::replace(&mut open.fields, Ok(Admission::default())) {
                                    Ok(fields) => fields,
                                    Err(error) => break 'read Fault::Head(ParseError::Sink(error)),
                                };
                            let accept = match fields.finish(
                                head.version(),
                                head.status(),
                                head.control().connection(),
                            ) {
                                Ok(accept) => accept,
                                Err(error) => break 'read Fault::Handshake(error),
                            };
                            break (wire, accept);
                        };
                        storage.progress = Progress::Active;
                        let consumed = match buffer::raw::Input::from(&mut storage.source)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, wire)
                        {
                            Ok(input) => input,
                            Err(error) => break 'read Fault::Input(error),
                        };
                        state.open(accept, self, id, close, sink, region);
                        consumed.commit();
                        parser.phase = Phase::Active(inbound::Inbound::new(
                            port.codec.config.max_message_size.get(),
                        ));
                    }
                    Progress::Active => {
                        let Phase::Active(inbound) = &mut parser.phase else {
                            break 'step ControlFlow::Break(None);
                        };
                        let frame = match inbound.decode(
                            storage.source.as_ref(),
                            port.codec.config.max_frame_payload.get(),
                        ) {
                            Ok(inbound::Decode::Ready(frame)) => frame,
                            Ok(inbound::Decode::NeedMore) => {
                                break 'step ControlFlow::Break(inbound.required());
                            }
                            Err(error) => break 'read Fault::Frame(error),
                        };
                        let consumed = match buffer::raw::Input::from(&mut storage.source)
                            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(
                                frame.range().start,
                                frame.frame_len(),
                            ) {
                            Ok(input) => input,
                            Err(error) => break 'read Fault::Input(error),
                        };
                        let prepared = match frame.prepare(consumed.view().as_slice()) {
                            Ok(prepared) => prepared,
                            Err(error) => break 'read Fault::Frame(error),
                        };
                        match prepared {
                            inbound::Prepared::Message(message) => {
                                let message = message.commit();
                                let value = match &message {
                                    fragment::Message::WholeText(text) => {
                                        client::Message::Text(text)
                                    }
                                    fragment::Message::WholeBinary(bytes) => {
                                        client::Message::Binary(bytes)
                                    }
                                    fragment::Message::JoinedText(text) => {
                                        client::Message::Text(text)
                                    }
                                    fragment::Message::JoinedBinary(bytes) => {
                                        client::Message::Binary(bytes)
                                    }
                                };
                                M::message(&mut self.handler, value, region);
                            }
                            inbound::Prepared::Fragment(fragment) => fragment.commit(),
                            inbound::Prepared::Pong(pong) => {
                                M::message(
                                    &mut self.handler,
                                    client::Message::Pong(pong.commit()),
                                    region,
                                );
                            }
                            inbound::Prepared::Required(need) => {
                                let sent = Sender::new(id, sink, port, region).reply(need.reply());
                                if matches!(&sent, Err(client::Error::Admission(_))) {
                                    *pending = response::raw::Pending::InputBlocked;
                                    break 'step ControlFlow::Continue(false);
                                }
                                let event = need.commit();
                                match (sent, event) {
                                    (Err(error), _) => state.close(close, CloseReason::Send(error)),
                                    (Ok(()), inbound::Event::Ping(bytes)) => {
                                        M::message(
                                            &mut self.handler,
                                            client::Message::Ping(bytes),
                                            region,
                                        );
                                    }
                                    (Ok(()), inbound::Event::Close(frame)) => {
                                        parser.phase = Phase::Closed;
                                        port.shared.conn_id.clear(id);
                                        port.shared.wake();
                                        let reason = match frame.reason().try_to_owned() {
                                            Ok(reason) => CloseReason::RemoteClose {
                                                code: frame.code(),
                                                reason,
                                            },
                                            Err(error) => CloseReason::Allocation(error),
                                        };
                                        state.close(close, reason);
                                    }
                                }
                            }
                        }
                        consumed.commit();
                    }
                }
                break 'step ControlFlow::Continue(true);
            };
            let _ = storage.reject(
                parser,
                state,
                pending,
                fault,
                close,
                &mut Sender::new(id, sink, port, region),
            );
            ControlFlow::Continue(false)
        };
        conn.direct();
        match result {
            ControlFlow::Continue(more) => Ok(more),
            ControlFlow::Break(target) => conn.wait(target),
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        id: conn::Id<'d, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        sink: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let (storage, parser, state, pending) = conn.parts();
        if let Some(error) = storage.eof(parser) {
            let mut sender = Sender::new(id, sink, self.root, driver.region_token());
            if storage
                .reject(parser, state, pending, error, close, &mut sender)
                .is_pending()
            {
                return Ok(false);
            }
        }
        conn.clear(&self.root.codec);
        Ok(true)
    }
}
