use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::{Disposition, handler::Change};
use std::{net::SocketAddr, pin::Pin, rc};

use dope_quic::{
    conn::{
        id, scope,
        stream::{self, BoundEvent},
        wire::ingress::events,
    },
    errors::{self, detail::Diagnostic},
    runtime::mux::{
        self,
        handler::{self, writable},
    },
    rustls,
    stream::{Retain, release},
    wire::stream::Id,
};
use o3::buffer::hold::evidence;
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::{
        field::{Entry, Lower, Pseudo, Value, metadata::block::Connect},
        payload::compress::dynamic::hash,
    },
    literal,
};
use sark_h3::{
    conn::{
        event::{Completion, Event},
        io::Step,
        options::plan,
    },
    frame::ErrorCode,
    link::Flush,
    manifold::{Notification, Session},
    stream::Owned,
};

use crate::common::h3::{
    apps::{cancel_stream, stop_stream},
    proof::{
        CancelAction, DIALER, Dispatch, Failure, Metric, Readiness, Shared, connection_key,
        request::Data,
    },
};

pub(crate) struct Link<'d> {
    pub(crate) h3: Session<'d>,
    pub(crate) handle: id::Handle<id::Driver<'d>, DIALER>,
    pub(crate) sent: bool,
    deferred: Vec<(usize, Owned)>,
}

pub(crate) struct Client<'a> {
    pub(crate) seed: hash::Seed,
    pub(crate) proof: rc::Rc<Shared<'a>>,
}

impl<'a> Client<'a> {
    pub(crate) fn new(seed: hash::Seed, proof: rc::Rc<Shared<'a>>) -> Self {
        Self { seed, proof }
    }
}

impl<'d> Link<'d> {
    fn send_tail(&mut self, (stream, data): (Id, Data<'_>)) -> Result<(), Failure> {
        self.h3
            .send()
            .data(stream, data.bytes, data.end())
            .map_err(Failure::Send)?;
        if let Some(trailers) = data.trailers {
            self.h3
                .send()
                .headers(stream, trailers, data.boundary)
                .map_err(Failure::Send)?;
        }
        Ok(())
    }

    pub(crate) fn try_send<B: Retain<'d>>(
        &mut self,
        proof: &Shared<'_>,
        quic: &mut scope::Access<'_, 'd, DIALER, B>,
        dispatch: Dispatch,
    ) -> Result<(), Failure> {
        let proof = &mut *proof.write()?;
        if let Dispatch::Tail(slot) = dispatch {
            self.send_tail(proof.tail(slot)?.ok_or(Failure::MissingTail(slot))?)?;
            self.h3
                .egress()
                .settle_scope(quic)
                .map_err(Failure::Flush)?;
            return Ok(());
        }
        let index = usize::try_from(self.handle.index()).map_err(Failure::Index)?;
        let requests = &proof.requests;
        for (slot, request) in requests.iter().enumerate() {
            if request.connection != index || request.dispatch != dispatch {
                continue;
            }
            let target = if dispatch == Dispatch::AfterGoAway {
                let pending = self
                    .deferred
                    .iter()
                    .position(|(pending, _)| *pending == slot)
                    .ok_or_else(|| {
                        Failure::Scenario("missing deferred H3 request stream".to_owned())
                    })?;
                self.deferred.swap_remove(pending).1
            } else {
                self.h3.egress().open_scope(quic).map_err(Failure::Flush)?
            };
            let stream = target.stream_id();
            proof
                .replies
                .register(slot, connection_key(self.handle), stream)?;
            if let Some(wire) = request.head.wire {
                if let Some(fields) = request.head.fields {
                    self.h3
                        .send()
                        .bind(target)
                        .map_err(Failure::Send)?
                        .headers(fields, Boundary::More)
                        .map_err(Failure::Send)?;
                    let flushed = self
                        .h3
                        .egress()
                        .settle_scope(quic)
                        .map_err(Failure::Flush)?;
                    if flushed != Flush::Drained {
                        return Err(Failure::Scenario("pending request headers".to_owned()));
                    }
                }
                let send = quic
                    .registry()
                    .resolve_send(stream)
                    .map_err(Failure::Stream)?;
                quic.sender().send(send, wire).map_err(Failure::Stream)?;
                if request.data.boundary == Boundary::End {
                    quic.sender().finish(send).map_err(Failure::Stream)?;
                }
                continue;
            }
            let mut target = self.h3.send().bind(target).map_err(Failure::Send)?;
            let length = match request.data.declared_body_len {
                Some(length) => length,
                None => request.data.bytes.len(),
            }
            .to_string();
            let boundary = if request.data.bytes.is_empty() {
                request.data.end()
            } else {
                Boundary::More
            };
            let method = Entry::pseudo(Pseudo::Method, Value::try_bytes(request.head.method)?);
            let scheme =
                const { Entry::pseudo(Pseudo::Scheme, literal!(Value::try_bytes(b"https"))) };
            let host = const {
                Entry::pseudo(
                    Pseudo::Authority,
                    literal!(Value::try_bytes(b"example.com")),
                )
            };
            let path = Entry::pseudo(Pseudo::Path, Value::try_bytes(request.head.path)?);
            let length = Entry::new(
                literal!(Lower::try_bytes(b"content-length")),
                Value::try_bytes(length.as_bytes())?,
            );
            let mut fields = [method, scheme, host, path, length, length];
            let count = if let Some(protocol) = request.head.protocol {
                fields[4] = Entry::pseudo(Pseudo::Protocol, Value::try_bytes(protocol)?);
                5
            } else if request.head.method == b"CONNECT" {
                fields[1] = const {
                    Entry::pseudo(
                        Pseudo::Authority,
                        literal!(Value::try_bytes(b"example.com:443")),
                    )
                };
                fields[2] = length;
                2 + usize::from(request.data.declared_body_len.is_some())
            } else if let Some(media) = request.head.content_type {
                fields[4] = Entry::new(
                    literal!(Lower::try_bytes(b"content-type")),
                    Value::try_bytes(media)?,
                );
                6
            } else {
                5
            };
            target
                .headers(request.head.fields.unwrap_or(&fields[..count]), boundary)
                .map_err(Failure::Send)?;
            if !request.data.bytes.is_empty() {
                if let Some(split) = request.data.split {
                    let (first, rest) =
                        request
                            .data
                            .bytes
                            .split_at_checked(split)
                            .ok_or(Failure::Split {
                                length: request.data.bytes.len(),
                                at: split,
                            })?;
                    target.data(first, Boundary::More).map_err(Failure::Send)?;
                    if request.data.defer_tail {
                        continue;
                    }
                    target
                        .data(rest, request.data.end())
                        .map_err(Failure::Send)?;
                } else {
                    let size = request
                        .data
                        .chunk_size
                        .map_or(request.data.bytes.len(), |n| n.get());
                    let mut chunks = request.data.bytes.chunks(size).peekable();
                    while let Some(bytes) = chunks.next() {
                        let boundary = if chunks.peek().is_none() {
                            request.data.end()
                        } else {
                            Boundary::More
                        };
                        target.data(bytes, boundary).map_err(Failure::Send)?;
                    }
                }
            }
            if let Some(trailers) = request.data.trailers {
                target
                    .headers(trailers, request.data.boundary)
                    .map_err(Failure::Send)?;
            }
        }
        if dispatch == Dispatch::Initial {
            for (slot, request) in requests.iter().enumerate() {
                if request.connection == index && request.dispatch == Dispatch::AfterGoAway {
                    let target = self.h3.egress().open_scope(quic).map_err(Failure::Flush)?;
                    self.deferred.push((slot, target));
                }
            }
        }
        self.h3
            .egress()
            .settle_scope(quic)
            .map_err(Failure::Flush)?;
        if dispatch == Dispatch::Initial {
            self.sent = true;
        }
        if let Some(cancel) = proof.cancel.request
            && cancel.readiness == Readiness::Sent
            && requests[0].dispatch == dispatch
            && let Some((_, stream)) = proof.replies.streams[0]
        {
            let code = ErrorCode::RequestCancelled;
            match cancel.action {
                CancelAction::StopSending => stop_stream(quic, stream, code),
                _ => cancel_stream(quic, stream, code),
            }
            .map_err(Failure::Stream)?;
            proof.cancel.issued = true;
            proof.cancel.retired = cancel.action != CancelAction::StopSending;
        }
        Ok(())
    }
}

impl Client<'_> {
    pub(crate) fn try_collect<'d, B: Retain<'d>>(
        &self,
        link: &mut Link<'d>,
        quic: &mut scope::Access<'_, 'd, DIALER, B>,
    ) -> Result<(), Failure> {
        loop {
            let result = link
                .h3
                .ingress()
                .consume(quic, |event| -> Result<_, Failure> {
                    let done = event.completion();
                    let mut tail = None;
                    'headers: {
                        let (stream, fields) = match event {
                            Event::Settings(_) if !link.sent => break 'headers,
                            Event::Rejected {
                                stream_id: id,
                                error,
                            } => {
                                return Err(Failure::Receive(error.into_error(*id).into()));
                            }
                            Event::Headers { message, head, .. } => {
                                (message.stream_id(), head.fields())
                            }
                            Event::Trailers { message, head, .. } => {
                                (message.stream_id(), head.fields())
                            }
                            Event::Data { message, data, .. } => {
                                let stream = message.stream_id();
                                let mut proof = self.proof.write()?;
                                let Some(slot) = proof.slot(connection_key(link.handle), stream)
                                else {
                                    return Ok(None);
                                };
                                if let Some(data) = data {
                                    let body = &mut proof.replies.bodies[slot];
                                    for segment in data {
                                        body.extend_from_slice(segment);
                                    }
                                }
                                break 'headers;
                            }
                            Event::Finished { .. } => break 'headers,
                            Event::GoAway { id } => {
                                self.proof.write()?.network.goaway = Some(*id);
                                break 'headers;
                            }
                            Event::Reset {
                                stream_id: stream,
                                error_code: code,
                                ..
                            }
                            | Event::Stopped {
                                stream_id: stream,
                                error_code: code,
                                ..
                            } => {
                                let mut proof = self.proof.write()?;
                                let Some(slot) = proof.slot(connection_key(link.handle), *stream)
                                else {
                                    return Ok(None);
                                };
                                match proof.requests[slot].expect.error {
                                    Some(expected) if expected.wire_value() == code.get() => {
                                        proof.replies.error_ok[slot] = true;
                                        if !proof.replies.finished[slot] {
                                            proof.replies.finished[slot] = true;
                                            proof.replies.completion_order.push(slot);
                                        }
                                        proof.stop_done();
                                        if proof.cancel.request.is_some_and(|cancel| {
                                            cancel.readiness == Readiness::Refused
                                        }) && proof.has_failed()
                                        {
                                            proof.cancel.ready = true;
                                        }
                                        if proof.requests[slot].dispatch == Dispatch::AfterGoAway
                                            && let Some(pending) =
                                                proof.requests.iter().position(|request| {
                                                    matches!(
                                                        request.dispatch,
                                                        Dispatch::Established | Dispatch::Initial
                                                    ) && request.data.defer_tail
                                                })
                                        {
                                            tail = proof.tail(pending)?;
                                        }
                                    }
                                    Some(expected) => proof.fail(Failure::Scenario(format!(
                                        "stream {} failed with H3 code {}, expected {}",
                                        stream.get(),
                                        code.get(),
                                        expected.wire_value()
                                    ))),
                                    None if matches!(done, Completion::Stopped { .. })
                                        && code.get()
                                            == ErrorCode::RequestCancelled.wire_value() =>
                                    {
                                        proof.replies.error_ok[slot] = true;
                                    }
                                    None if proof.cancel.issued
                                        && slot == 0
                                        && code.get()
                                            == ErrorCode::RequestCancelled.wire_value() => {}
                                    None => proof.fail(Failure::Scenario(format!(
                                        "stream {} failed with H3 code {}",
                                        stream.get(),
                                        code.get()
                                    ))),
                                }
                                break 'headers;
                            }
                            _ => break 'headers,
                        };
                        let mut proof = self.proof.write()?;
                        let Some(slot) = proof.slot(connection_key(link.handle), stream) else {
                            return Ok(None);
                        };
                        let request = proof.requests[slot];
                        if let Some((name, value)) = request.expect.field
                            && !fields
                                .iter()
                                .any(|field| field.name == name && field.value == value)
                        {
                            return Err(Failure::Scenario(format!(
                                "stream {} missing response field {name:?} = {value:?}",
                                stream.get()
                            )));
                        }
                        if let Some(wanted) = request.expect.date
                            && wanted
                                != fields.iter().any(|field| {
                                    field.name == b"date"
                                        && field.value.len() == 29
                                        && field.value.ends_with(b" GMT")
                                })
                        {
                            return Err(Failure::Scenario(format!(
                                "stream {} response date presence is not {wanted}",
                                stream.get()
                            )));
                        }
                        proof.facts.rows[slot].reply.status_ok = Some(fields.iter().any(|field| {
                            field.name == b":status" && field.value == request.expect.status
                        }));
                        tail = proof.tail(slot)?;
                    }
                    if let Completion::End(stream) = done {
                        let mut proof = self.proof.write()?;
                        if let Some(slot) = proof.slot(connection_key(link.handle), stream) {
                            if proof.requests[slot].expect.error.is_some() {
                                return Err(Failure::Scenario(format!(
                                    "stream {} ended successfully instead of failing",
                                    stream.get()
                                )));
                            }
                            if !proof.replies.finished[slot] {
                                proof.replies.finished[slot] = true;
                                proof.replies.completion_order.push(slot);
                            }
                            proof.stop_done();
                        }
                    }
                    Ok(tail)
                })
                .map_err(Failure::Receive)?;
            match result {
                Step::Item(result) => {
                    if let Some(tail) = result? {
                        link.send_tail(tail)?;
                    }
                }
                Step::More => {}
                Step::Idle => break,
            }
        }
        Ok(())
    }
    fn try_stream<'scope, 'd, B: Retain<'d>>(
        &self,
        link: &mut Link<'d>,
        conn: &mut scope::Access<'scope, 'd, DIALER, B>,
        event: BoundEvent<'scope>,
    ) -> Result<Disposition, Failure> {
        let mut decoder = None;
        if let stream::Event::Readable { id } = event.event() {
            let mut proof = self.proof.write()?;
            let late = proof.cancel.feedback == Some(0);
            if late && link.sent && id.get() == 7 {
                if !proof.is_cancelled() {
                    return Ok(Disposition::Defer);
                }
                let out = Id::new(6).ok_or(Failure::Stream(stream::Error::InvalidStream))?;
                decoder = Some((out, conn.view().try_buffered(out).map_err(Failure::Stream)?));
            }
            if let Some(slot) = proof.slot(connection_key(link.handle), id) {
                match proof.requests[slot].read_after_polls {
                    None if proof.cancel.feedback.is_some() && proof.is_cancelled() => {}
                    Some((0, _)) => {}
                    Some((polls, drops)) if proof.stream.polls.get() >= polls => {
                        assert_eq!(proof.stream.drops.get(), drops);
                        proof.requests[slot].read_after_polls = Some((0, 0));
                    }
                    _ => return Ok(Disposition::Defer),
                }
            }
        }
        link.h3
            .ingress()
            .ingest(conn, Notification::resident(event))
            .map_err(Failure::Receive)?;
        self.try_collect(link, conn)?;
        let draining = {
            let proof = self.proof.read()?;
            proof.network.goaway.is_some()
                && !proof.cancel.followup
                && proof
                    .requests
                    .iter()
                    .any(|request| request.dispatch == Dispatch::AfterGoAway)
        };
        if draining {
            link.try_send(&self.proof, conn, Dispatch::AfterGoAway)?;
            self.proof.write()?.cancel.followup = true;
        } else if !link.sent && link.h3.h3().settings().peer().is_some() {
            let requires = self
                .proof
                .read()?
                .requests
                .iter()
                .any(|request| request.head.protocol.is_some());
            if requires
                && !link
                    .h3
                    .h3()
                    .settings()
                    .peer()
                    .is_some_and(|settings| matches!(settings.connect(), Connect::Enabled))
            {
                return Err(Failure::Scenario(
                    "generated extended route did not advertise H3 CONNECT support".to_owned(),
                ));
            }
            link.try_send(&self.proof, conn, Dispatch::Initial)?;
        } else if link.sent {
            link.h3
                .egress()
                .settle_scope(conn)
                .map_err(Failure::Flush)?;
        }
        if let Some((id, before)) = decoder {
            let after = conn.view().try_buffered(id).map_err(Failure::Stream)?;
            self.proof.write()?.cancel.feedback =
                Some(after.checked_sub(before).ok_or(Failure::Counter(
                    Metric::OutgoingBytes,
                    after,
                    before,
                ))?);
        }
        Ok(Disposition::Accept)
    }
}

impl<'d, B: Retain<'d>> handler::Handler<'d, DIALER, B, id::Driver<'d>> for Client<'_> {
    type Connection = Link<'d>;
    type Writable = writable::Off;

    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: scope::Access<'scope, 'd, DIALER, B>,
        handle: id::Handle<id::Driver<'d>, DIALER>,
    ) -> Result<Self::Connection, handler::Rejected> {
        let this = self.get_mut();
        let protocol = match this.proof.read() {
            Ok(proof) => proof.network.protocol.clone(),
            Err(error) => {
                this.proof.fail(error);
                return Err(handler::Rejected);
            }
        };
        let h3 = plan::Config::new(protocol)
            .and_then(|protocol| Session::from_seed(&protocol, this.seed.clone()));
        match h3 {
            Ok(h3) => Ok(Link {
                h3,
                handle,
                sent: false,
                deferred: Vec::new(),
            }),
            Err(error) => {
                this.proof.fail(Failure::Session(error));
                Err(handler::Rejected)
            }
        }
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        link: &'scope mut Self::Connection,
        mut conn: scope::Access<'scope, 'd, DIALER, B>,
        _: id::Handle<id::Driver<'d>, DIALER>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        if let Change::Established(_) = change {
            let this = self.get_mut();
            if let Some(params) = &conn.view().peer().transport_params
                && params.identity().retry().is_some()
            {
                match this.proof.write() {
                    Ok(mut proof) => proof.network.retried = true,
                    Err(error) => this.proof.fail(error),
                }
            }
            if let Err(error) = link
                .h3
                .egress()
                .start_scope(&mut conn)
                .map_err(Failure::Flush)
                .and_then(|_| link.try_send(&this.proof, &mut conn, Dispatch::Established))
            {
                this.proof.fail(error);
            }
        }
        Disposition::Accept
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        link: &'scope mut Self::Connection,
        mut conn: scope::Access<'scope, 'd, DIALER, B>,
        _: id::Handle<id::Driver<'d>, DIALER>,
        event: BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let this = self.get_mut();
        match this.try_stream(link, &mut conn, event) {
            Ok(outcome) => outcome,
            Err(error) => {
                this.proof.fail(error);
                Disposition::Accept
            }
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, _: errors::Receive, _: usize) {
        self.proof.reject();
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, DIALER>> for Pin<&mut Client<'_>> {
    type Mode = evidence::Off;
}

impl<I, P> events::Certificate<I, P> for Pin<&mut Client<'_>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.proof.reject();
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<P> events::Packet<P> for Pin<&mut Client<'_>> {
    fn packet(&mut self, _: P, _: usize, _: &Diagnostic) {
        self.proof.reject();
    }
}
