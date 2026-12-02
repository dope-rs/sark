use std::num::NonZero;

use conn::{scope, stream::Error};
use dope_quic::{
    conn,
    conn::stream::resident,
    stream,
    wire::stream::{Direction, Id, Kind},
};
use io::ingress::schedule::Credit;
use o3::buffer::hold;
use sark_core::life::{self, mode};
use sark_http::{
    self,
    field::metadata::{
        block,
        section::{rules, state::Selected},
    },
    owner::{self, cause},
};

use crate::{
    conn::{event, io, io::write::Gate},
    manifold::{self, flow::report, owners},
};

/// Exclusive ingress authority borrowed from one HTTP/3 session.
#[repr(transparent)]
pub struct Ingress<'session, 'd, P: rules::Policy, H: block::Initial> {
    session: &'session mut manifold::Session<'d, P, H>,
}

impl<'session, 'd, P: rules::Policy, H: block::Initial> Ingress<'session, 'd, P, H> {
    pub(in crate::manifold) const fn new(sess: &'session mut manifold::Session<'d, P, H>) -> Self {
        Self { session: sess }
    }

    /// Ingests one transport event within its original QUIC scope.
    pub fn ingest<'scope, const ID: u8, B>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        event: manifold::Notification<'scope>,
    ) -> Result<(), manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let event = event.bind(self.session, quic)?;
        self.drive::<ID, B, (), mode::Disabled>(quic, event, &mut mode::Disabled, ())?;
        self.session.egress().settle_scope(quic)?;
        Ok(())
    }

    pub(in crate::manifold) fn drive<'scope, const ID: u8, B, C: Copy, O: life::Mode<C, Id>>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        note: manifold::BoundNote<'scope>,
        life: &mut O,
        handle: C,
    ) -> Result<Option<report::Report>, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let manifold::BoundNote {
            event,
            owner,
            handle: bound,
        } = note;
        let key = bound.map(|handle| handle.local().key());
        let (id, result, cause) = match event {
            manifold::Event::Writable => {
                self.session.h3.session.set_gate(Gate::Open)?;
                return Ok(None);
            }
            manifold::Event::Readable { stream_id: id } => {
                if let Some(handle) = bound {
                    match quic.try_attach(handle)? {
                        resident::Attach::Added => {
                            if id.kind() == Kind::ClientBidi && H::REQUEST {
                                quic.try_prepare(handle)?;
                            }
                        }
                        resident::Attach::Present => {}
                    }
                }
                let mut net =
                    super::Transport::new(quic, &mut self.session.receive_credits, owner, bound);
                if let Some(key) = key {
                    crate::link::Pump::new(&mut net, &mut self.session.h3)
                        .token(id, key.raw().get())?;
                } else {
                    crate::link::Pump::new(&mut net, &mut self.session.h3).event(id)?;
                }
                if id.direction() == Direction::Uni
                    && let Some(handle) = bound
                    && !io::ingress::schedule::Status::new(&self.session.h3).retains(handle.local())
                {
                    quic.try_release(handle)?;
                }
                return self.negotiate::<ID, B, C, O>(quic, life, handle);
            }
            manifold::Event::Reset {
                stream_id: id,
                error_code: code,
            } => (
                id,
                io::Receive::new(&mut self.session.h3).reset(
                    id,
                    manifold::resident_token(key)?,
                    code,
                ),
                cause::Staging::Reset,
            ),
            manifold::Event::Stopped {
                stream_id: id,
                error_code: code,
            } => (
                id,
                io::Receive::new(&mut self.session.h3).stop(
                    id,
                    manifold::resident_token(key)?,
                    code,
                ),
                cause::Staging::PeerRetired,
            ),
        };
        let charge = result.map_err(|(error, retired)| {
            Self::unstage(life, handle, id, retired, cause);
            error
        })?;
        Self::unstage(life, handle, id, charge, cause);
        if let Some(handle) = bound {
            quic.try_attach(handle)?;
        }
        Ok(None)
    }

    /// Consumes one event synchronously within its original QUIC scope.
    /// The callback borrows the event; its payload and held credit return afterward.
    /// Terminal bindings retire through the same resident proof as server ingress.
    pub fn consume<'scope, const ID: u8, B, R>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        consume: impl FnOnce(
            &event::Event<'d, Selected<P>, P::Block, Id, std::convert::Infallible, H>,
        ) -> R,
    ) -> Result<io::Step<R>, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let event = match self.poll(quic)? {
            io::Step::Item(event) => event,
            io::Step::More => return Ok(io::Step::More),
            io::Step::Idle => return Ok(io::Step::Idle),
        };
        let mut handle = None;
        let event = match event {
            event::Event::QpackCancelled { stream_id } => {
                let Some(bound) = self.cancel(quic, stream_id, &mut mode::Disabled, ())? else {
                    return Ok(io::Step::More);
                };
                handle = Some(bound);
                event::Event::Stopped {
                    stream_id,
                    error_code: dope_quic::errors::Code::from_u16(
                        crate::frame::ErrorCode::RequestCancelled.wire_code(),
                    ),
                    origin: event::Origin::Transport,
                }
            }
            event::Event::Settings(settings) => event::Event::Settings(settings),
            event::Event::Headers { message, head } => event::Event::Headers {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                head,
            },
            event::Event::Trailers { message, head } => event::Event::Trailers {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                head,
            },
            event::Event::Data { message, data } => event::Event::Data {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                data,
            },
            event::Event::PushPromise {
                message,
                push_id,
                head,
            } => event::Event::PushPromise {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                push_id,
                head,
            },
            event::Event::CancelPush { push_id } => event::Event::CancelPush { push_id },
            event::Event::Finished { stream_id } => event::Event::Finished {
                stream_id: {
                    let selected = Self::identity(quic, stream_id)?;
                    handle = Some(selected);
                    selected.id()
                },
            },
            event::Event::Reset {
                stream_id,
                error_code,
                origin,
                released,
            } => event::Event::Reset {
                stream_id: match origin {
                    event::Origin::Wire => {
                        Id::new(stream_id.raw()).ok_or_else(|| crate::conn::Error::Identity {
                            raw: stream_id.raw(),
                        })?
                    }
                    event::Origin::Transport => {
                        let selected = Self::identity(quic, stream_id)?;
                        handle = Some(selected);
                        selected.id()
                    }
                },
                error_code,
                origin,
                released,
            },
            event::Event::Rejected { stream_id, error } => event::Event::Rejected {
                stream_id: {
                    let selected = Self::identity(quic, stream_id)?;
                    handle = Some(selected);
                    selected.id()
                },
                error,
            },
            event::Event::Stopped {
                stream_id,
                error_code,
                origin,
            } => event::Event::Stopped {
                stream_id: match origin {
                    event::Origin::Wire => {
                        Id::new(stream_id.raw()).ok_or_else(|| crate::conn::Error::Identity {
                            raw: stream_id.raw(),
                        })?
                    }
                    event::Origin::Transport => {
                        let selected = Self::identity(quic, stream_id)?;
                        handle = Some(selected);
                        selected.id()
                    }
                },
                error_code,
                origin,
            },
            event::Event::PushHeaders {
                message,
                push_id,
                head,
            } => event::Event::PushHeaders {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                push_id,
                head,
            },
            event::Event::PushTrailers {
                message,
                push_id,
                head,
            } => event::Event::PushTrailers {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                push_id,
                head,
            },
            event::Event::PushData {
                message,
                push_id,
                data,
            } => event::Event::PushData {
                message: event::Message::new(
                    {
                        let selected = Self::identity(quic, message.stream_id())?;
                        handle = Some(selected);
                        selected.id()
                    },
                    message.boundary(),
                ),
                push_id,
                data,
            },
            event::Event::GoAway { id } => event::Event::GoAway { id },
        };

        let done = event.completion();
        if let Some(handle) = handle
            && matches!(
                done,
                event::Completion::More | event::Completion::Stopped { .. }
            )
        {
            quic.try_slot(handle)?;
        }
        if let event::Event::Reset { released, .. } = &event
            && let Some(handle) = handle
        {
            self.reconcile(quic, handle.id(), *released, 0)?;
        }
        if let event::Event::Rejected { stream_id, .. } = &event
            && let Some(handle) = handle
        {
            self.reject(quic, *stream_id)?;
            self.session
                .h3
                .queues
                .discard(*stream_id)
                .map_err(|(error, _retired)| error)?;
            let code =
                dope_quic::errors::Code::from_u16(crate::frame::ErrorCode::Message.wire_code());
            quic.try_stop(handle, code)?;
            if matches!(stream_id.direction(), Direction::Bidi) {
                quic.try_reset(
                    handle,
                    code,
                    &mut owners::Projection::new(&mut mode::Disabled, ()),
                )?;
            }
            if !io::ingress::schedule::Status::new(&self.session.h3).rejected(*stream_id) {
                quic.try_release(handle)?;
            }
        }
        let output = consume(&event);
        let consumed = match &event {
            event::Event::Data { message, data } | event::Event::PushData { message, data, .. } => {
                Some((
                    message.stream_id(),
                    data.as_ref().map_or(0, |data| data.len().get()),
                ))
            }
            _ => None,
        };
        drop(event);
        if let Some((stream, bytes)) = consumed
            && Credit::new(&mut self.session.h3).is_held()
        {
            self.consumed(quic, stream, bytes)?;
        }
        if let Some(handle) = handle {
            let release = match done {
                event::Completion::End(_) | event::Completion::Reset { .. } => true,
                event::Completion::Stopped { .. } => {
                    (handle.id().direction() == Direction::Uni || quic.try_recv_eof(handle)?)
                        && !io::ingress::schedule::Status::new(&self.session.h3)
                            .retains(handle.local())
                }
                event::Completion::More => false,
            };
            if release {
                quic.try_release(handle)?;
            }
        }
        Ok(io::Step::Item(output))
    }

    pub(in crate::manifold) fn poll<'scope, const ID: u8, B>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
    ) -> Result<
        io::Step<event::Event<'d, Selected<P>, P::Block, event::Token, Id, H>>,
        manifold::Error,
    >
    where
        B: stream::Retain<'d>,
    {
        let owner = self.session.bind_scope(quic)?.owner();
        let mut net = super::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        crate::link::Pump::new(&mut net, &mut self.session.h3).credit()?;
        self.session.h3.events().poll_token().map_err(Into::into)
    }

    pub(in crate::manifold) fn identity<'scope, const ID: u8, B: stream::Recv>(
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        token: event::Token,
    ) -> Result<conn::stream::resident::Handle<'scope>, manifold::Error> {
        let key = manifold::resident_key(token)?;
        quic.resident_handle_key(key)
            .ok_or(Error::InvalidStream.into())
    }

    pub(in crate::manifold) fn cancelled<
        const ID: u8,
        B: stream::Recv,
        C: Copy,
        O: life::Mode<C, Id>,
    >(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
        life: &mut O,
        handle: C,
    ) -> Result<bool, manifold::Error>
    where
        O::Retention: dope_quic::stream::release::Mode,
    {
        if !io::ingress::schedule::Status::new(&self.session.h3).cancelled(Some(id)) {
            return Ok(false);
        }
        self.session.validate(quic)?;
        self.cancel(quic, id, life, handle)?;
        Ok(true)
    }

    pub(in crate::manifold) fn cancel<'scope, const ID: u8, B, C: Copy, O>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B>,
        id: Id,
        life: &mut O,
        handle: C,
    ) -> Result<Option<conn::stream::resident::Handle<'scope>>, manifold::Error>
    where
        B: stream::Recv,
        O: life::Mode<C, Id>,
        O::Retention: dope_quic::stream::release::Mode,
    {
        // Native H3 admits requests; unidirectional output has no push-carrier proof.
        if id.kind() != Kind::ClientBidi || !H::REQUEST && quic.resident_handle(id).is_none() {
            return Ok(None);
        }
        let send = quic.resolve_send(id)?;
        let code = dope_quic::errors::Code::from_u16(
            crate::frame::ErrorCode::RequestCancelled.wire_code(),
        );
        quic.abandon_with(send, code, &mut owners::Projection::new(life, handle))?;
        let cause = cause::Staging::PeerRetired;
        let charge = self
            .session
            .h3
            .queues
            .discard(id)
            .map_err(|(error, retired)| {
                Self::unstage(life, handle, id, retired, cause);
                error
            })?;
        Self::unstage(life, handle, id, charge, cause);
        let bound = quic.resident_handle(id);
        if let Some(bound) = bound {
            quic.try_attach(bound)?;
        }
        Ok(bound)
    }

    pub(in crate::manifold) fn consumed<const ID: u8, B: stream::Retain<'d>>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
        bytes: usize,
    ) -> Result<(), manifold::Error> {
        self.release(quic, id, bytes)?;
        self.resume(quic, id)
    }

    pub(in crate::manifold) fn release<const ID: u8, B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
        bytes: usize,
    ) -> Result<(), manifold::Error> {
        let Some(bytes) = NonZero::<usize>::new(bytes) else {
            return Ok(());
        };
        let credit = self.session.receive_credits.try_take(id, bytes)?;
        if let Err(error) = Credit::new(&mut self.session.h3).release(bytes.get()) {
            return Err(manifold::Error::Budget { error, credit });
        }
        credit.release(quic)?;
        Ok(())
    }

    pub(in crate::manifold) fn resume<const ID: u8, B: stream::Retain<'d>>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
    ) -> Result<(), manifold::Error> {
        Credit::new(&mut self.session.h3).resume(id)?;
        let owner = self.session.bind_scope(quic)?.owner();
        let mut net = super::Transport::new(quic, &mut self.session.receive_credits, owner, None);
        crate::link::Pump::new(&mut net, &mut self.session.h3).credit()
    }

    pub(in crate::manifold) fn discard<const ID: u8, B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
    ) -> Result<(), manifold::Error> {
        self.clear(quic, id, false)
    }

    pub(in crate::manifold) fn reject<const ID: u8, B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
    ) -> Result<(), manifold::Error> {
        self.clear(quic, id, true)
    }

    fn clear<const ID: u8, B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
        retain: bool,
    ) -> Result<(), manifold::Error> {
        let credit = Credit::new(&mut self.session.h3);
        let discarded = if retain {
            let open = match quic.resident_handle(id) {
                Some(handle) if !quic.try_recv_eof(handle)? => Some(handle),
                _ => None,
            };
            let token = manifold::resident_token(open.map(|handle| handle.local().key()))?;
            let discarded = credit.reject(id, token)?;
            if let Some(handle) = open {
                quic.try_attach(handle)?;
            }
            discarded
        } else {
            credit.discard(id)?
        };
        let (stored, bytes) = discarded.into_parts();
        let token = match stored {
            Some(token) => Some(token),
            None => {
                let key = quic.resident_key(id);
                manifold::resident_token(key)?
            }
        };
        let (queued, bytes) = match token {
            Some(token) => Credit::new(&mut self.session.h3).discard_for(token, bytes)?,
            None => (0, bytes),
        };
        self.reconcile(quic, id, bytes, queued)
    }

    pub(in crate::manifold) fn reconcile<const ID: u8, B: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        id: Id,
        bytes: usize,
        queued: usize,
    ) -> Result<(), manifold::Error> {
        let Some(credit) = self.session.receive_credits.remove(id) else {
            return if bytes == 0 && queued == 0 {
                Ok(())
            } else {
                Err(manifold::Credit::Absent {
                    stream_id: id,
                    retained: bytes,
                    queued,
                }
                .into())
            };
        };
        let Some(held) = credit
            .len()
            .checked_sub(bytes)
            .filter(|held| queued <= *held)
        else {
            return Err(manifold::Credit::Reconcile {
                stream_id: id,
                retained: bytes,
                queued,
                credit,
            }
            .into());
        };
        if let Err(error) = Credit::new(&mut self.session.h3).release(held) {
            return Err(manifold::Error::Budget { error, credit });
        }
        credit.release(quic)?;
        Ok(())
    }

    fn negotiate<const ID: u8, B, C: Copy, O: life::Mode<C, Id>>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B>,
        life: &mut O,
        handle: C,
    ) -> Result<Option<report::Report>, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        if self.session.h3.control().has_encoder() {
            return Ok(None);
        }
        let cap = self.session.h3.qpack.qpack_encoder.maximum();
        if cap == 0 {
            return Ok(None);
        }
        let mut opened = self
            .session
            .egress()
            .settle_as::<ID, B, C, O>(quic, life, handle)?;
        let bound = quic.open_handle(Direction::Uni)?;
        self.session
            .h3
            .control()
            .open_encoder(manifold::resident_target(bound))?;
        let next = self
            .session
            .egress()
            .settle_as::<ID, B, C, O>(quic, life, handle)?;
        opened = opened.merged(next);
        self.session.h3.control().set_capacity(cap)?;
        Ok(Some(opened))
    }

    fn unstage<C: Copy, O: life::Mode<C, Id>>(
        life: &mut O,
        handle: C,
        id: Id,
        charge: hold::Charge,
        cause: cause::Staging,
    ) {
        if !O::ENABLED || charge.is_empty() {
            return;
        }
        owners::Projection::new(life, handle).unstage(owner::Effect::new(
            id,
            charge,
            owner::Change::StagingReleased(cause),
        ));
    }
}
