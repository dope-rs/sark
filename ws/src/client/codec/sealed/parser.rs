use crate::{
    client::{
        self, CloseReason, Fault,
        codec::{
            Codec, Logic,
            inputs::{Phase, Progress},
            sealed::read,
        },
        headers,
        mode::event::Event,
        send::Sender,
    },
    fragment, inbound,
};
use dope::core::{
    driver::{self, route::Identity, schedule::app::Work},
    io::transfer,
};
use dope::manifold::client::port::Drain;
use dope::manifold::{
    app::receive::Failure,
    client::{
        Destination, close, conn,
        session::{
            self,
            response::{self, work},
        },
    },
    network::{conn::egress, wire},
};
use o3::{
    alloc::StrExt as _,
    base::cell::region,
    buffer::{self, resident, storage::Shared},
};
use std::{convert::Infallible, ops::ControlFlow};

impl<'w, 'd: 'w, ID: Identity + 'd, H, M, W> session::Parser<'w, 'd, W, ID>
    for Logic<'_, 'd, H, M, ID>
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
        Drain::discard(self.root.io.retire(id, work, driver.region_token()))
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
        output: Destination<'_, 'd, Shared, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        let id = output.id();
        let sink = output.queue();
        if !conn.next(work, false)? {
            return Ok(false);
        }
        let (storage, parser, state, pending) = conn.parts();
        let port = self.root;
        let region = driver.region_token();
        let result = 'step: {
            let fault = 'read: {
                match &mut storage.progress {
                    Progress::Failed(cause) => break 'read *cause,
                    Progress::Connecting(open) => {
                        let (wire, accept) = match read(open, storage.source.as_ref()) {
                            Ok(Some(head)) => head,
                            Ok(None) => break 'step ControlFlow::Break(None),
                            Err(cause) => break 'read cause,
                        };
                        storage.progress = Progress::Active;
                        // SAFETY: the parser admitted this exact source's unchanged opening
                        // prefix within the cumulative limit, and its borrow has ended.
                        let consumed = unsafe {
                            buffer::raw::Input::from(&mut storage.source).prefix::<{
                                headers::MAX_BYTES as u32
                            }>(
                                0, wire
                            )
                        };
                        state.open(accept, self, id, close, sink, region);
                        consumed.commit();
                        parser.phase = Phase::Active(inbound::Inbound::new(
                            port.codec.config.max_message_size.get(),
                        ));
                    }
                    Progress::Active => {
                        let source = &mut storage.source;
                        let Phase::Active(inbound) = &mut parser.phase else {
                            break 'step ControlFlow::Break(None);
                        };
                        let frame = match inbound
                            .decode(source.as_ref(), port.codec.config.max_frame_payload.get())
                        {
                            Ok(inbound::Decode::Ready(frame)) => frame,
                            Ok(inbound::Decode::NeedMore) => {
                                break 'step ControlFlow::Break(inbound.required());
                            }
                            Err(error) => break 'read Fault::Frame(error),
                        };
                        let consumed =
                            match buffer::raw::Input::from(source)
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
        output: Destination<'_, 'd, Shared, ID>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure> {
        if conn.admit(work).is_pending() {
            return Ok(false);
        }
        let (storage, parser, state, pending) = conn.parts();
        if let Some(error) = storage.eof(parser) {
            let mut sender = Sender::new(
                output.id(),
                output.queue(),
                self.root,
                driver.region_token(),
            );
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
