use std::{convert::Infallible, num::NonZero};

use conn::{scope, stream::Error};
use dope_quic::{
    conn,
    conn::stream::resident,
    errors::Code,
    stream,
    stream::release,
    wire::stream::{Direction, Id, Kind},
};
use io::ingress::schedule::{Credit, Status};
use sark_core::life::{self, mode};
use sark_http::{
    self,
    field::metadata::{
        block,
        section::{rules, state::Selected},
    },
    owner::cause,
};

use crate::{
    conn::{event, io},
    frame::ErrorCode,
    manifold::{self, owners},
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
    pub fn ingest<'scope, const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        event: manifold::Notification<'scope>,
    ) -> Result<(), manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let event = event.bind(self.session, quic)?;
        event.drive(self.session, quic, &mut mode::Disabled, ())?;
        self.session.egress().settle_scope(quic)?;
        Ok(())
    }

    fn message<'scope, const ID: u8, B: stream::Recv, const TRACKED: usize>(
        quic: &scope::Access<'scope, 'd, ID, B, TRACKED>,
        handle: &mut Option<resident::Handle<'scope>>,
        message: event::Message<event::Token>,
    ) -> Result<event::Message<Id>, manifold::Error> {
        let selected = Self::identity(quic, message.stream_id())?;
        *handle = Some(selected);
        Ok(event::Message::new(selected.id(), message.boundary()))
    }

    /// Consumes one event synchronously within its original QUIC scope.
    /// The callback borrows the event; its payload and held credit return afterward.
    /// Terminal bindings retire through the same resident proof as server ingress.
    pub fn consume<'scope, const ID: u8, B, R, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        consume: impl FnOnce(&event::Event<'d, Selected<P>, P::Block, Id, Infallible, H>) -> R,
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
            event::Event::QpackCancelled { stream_id: id } => {
                let Some(bound) = self.cancel(quic, id, &mut mode::Disabled, ())? else {
                    return Ok(io::Step::More);
                };
                handle = Some(bound);
                event::Event::Stopped {
                    stream_id: id,
                    error_code: Code::from_u16(ErrorCode::RequestCancelled.wire_code()),
                    origin: event::Origin::Transport,
                }
            }
            event::Event::Settings(settings) => event::Event::Settings(settings),
            event::Event::Headers { message, head } => event::Event::Headers {
                message: Self::message(quic, &mut handle, message)?,
                head,
            },
            event::Event::Trailers { message, head } => event::Event::Trailers {
                message: Self::message(quic, &mut handle, message)?,
                head,
            },
            event::Event::Data { message, data } => event::Event::Data {
                message: Self::message(quic, &mut handle, message)?,
                data,
            },
            event::Event::PushPromise {
                message,
                push_id,
                head,
            } => event::Event::PushPromise {
                message: Self::message(quic, &mut handle, message)?,
                push_id,
                head,
            },
            event::Event::CancelPush { push_id } => event::Event::CancelPush { push_id },
            event::Event::Finished { stream_id: id } => event::Event::Finished {
                stream_id: handle.insert(Self::identity(quic, id)?).id(),
            },
            event::Event::Reset {
                stream_id: id,
                error_code: code,
                origin,
                released,
            } => event::Event::Reset {
                stream_id: match origin {
                    event::Origin::Wire => Id::new(id.raw())
                        .ok_or_else(|| crate::conn::Error::Identity { raw: id.raw() })?,
                    event::Origin::Transport => handle.insert(Self::identity(quic, id)?).id(),
                },
                error_code: code,
                origin,
                released,
            },
            event::Event::Rejected {
                stream_id: id,
                error,
            } => event::Event::Rejected {
                stream_id: handle.insert(Self::identity(quic, id)?).id(),
                error,
            },
            event::Event::Stopped {
                stream_id: id,
                error_code: code,
                origin,
            } => event::Event::Stopped {
                stream_id: match origin {
                    event::Origin::Wire => Id::new(id.raw())
                        .ok_or_else(|| crate::conn::Error::Identity { raw: id.raw() })?,
                    event::Origin::Transport => handle.insert(Self::identity(quic, id)?).id(),
                },
                error_code: code,
                origin,
            },
            event::Event::PushHeaders {
                message,
                push_id,
                head,
            } => event::Event::PushHeaders {
                message: Self::message(quic, &mut handle, message)?,
                push_id,
                head,
            },
            event::Event::PushTrailers {
                message,
                push_id,
                head,
            } => event::Event::PushTrailers {
                message: Self::message(quic, &mut handle, message)?,
                push_id,
                head,
            },
            event::Event::PushData {
                message,
                push_id,
                data,
            } => event::Event::PushData {
                message: Self::message(quic, &mut handle, message)?,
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
            handle.try_slot(quic)?;
        }
        if let event::Event::Reset { released, .. } = &event
            && let Some(handle) = handle
        {
            self.reconcile(quic, handle.id(), *released, 0)?;
        }
        if let event::Event::Rejected { stream_id: id, .. } = &event
            && let Some(handle) = handle
        {
            self.reject(quic, *id)?;
            self.session
                .h3
                .queues
                .discard(*id)
                .map_err(|(error, _retired)| error)?;
            let code = Code::from_u16(ErrorCode::Message.wire_code());
            quic.sender().try_stop(handle, code)?;
            if matches!(id.direction(), Direction::Bidi) {
                quic.sender().try_reset(
                    handle,
                    code,
                    &mut owners::Projection::new(&mut mode::Disabled, ()),
                )?;
            }
            if !Status::new(&self.session.h3).rejected(*id) {
                handle.try_release(quic)?;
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
                    (handle.id().direction() == Direction::Uni
                        || quic.registry().try_recv_eof(handle)?)
                        && !Status::new(&self.session.h3).retains(handle.local())
                }
                event::Completion::More => false,
            };
            if release {
                handle.try_release(quic)?;
            }
        }
        Ok(io::Step::Item(output))
    }

    pub(in crate::manifold) fn poll<'scope, const ID: u8, B, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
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

    pub(in crate::manifold) fn identity<
        'scope,
        const ID: u8,
        B: stream::Recv,
        const TRACKED: usize,
    >(
        quic: &scope::Access<'scope, 'd, ID, B, TRACKED>,
        token: event::Token,
    ) -> Result<resident::Handle<'scope>, manifold::Error> {
        let key = manifold::resident_key(token)?;
        quic.registry()
            .handle_key(key)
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
    ) -> Result<bool, ErrorCode>
    where
        O::Retention: release::Mode,
    {
        if !Status::new(&self.session.h3).cancelled(Some(id)) {
            return Ok(false);
        }
        self.session.validate(quic).map_err(|error| error.code())?;
        self.cancel(quic, id, life, handle)
            .map_err(|error| error.code())?;
        Ok(true)
    }

    pub(in crate::manifold) fn cancel<'scope, const ID: u8, B, C: Copy, O, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        id: Id,
        life: &mut O,
        handle: C,
    ) -> Result<Option<resident::Handle<'scope>>, manifold::Error>
    where
        B: stream::Recv,
        O: life::Mode<C, Id>,
        O::Retention: release::Mode,
    {
        if id.kind() != Kind::ClientBidi || !H::REQUEST && quic.registry().handle(id).is_none() {
            return Ok(None);
        }
        let send = quic.registry().resolve_send(id)?;
        let code = Code::from_u16(ErrorCode::RequestCancelled.wire_code());
        quic.sender()
            .abandon_with(send, code, &mut owners::Projection::new(life, handle))?;
        let cause = cause::Staging::PeerRetired;
        let charge = self
            .session
            .h3
            .queues
            .discard(id)
            .map_err(|(error, retired)| {
                owners::Projection::new(life, handle).retired(id, retired, cause);
                error
            })?;
        owners::Projection::new(life, handle).retired(id, charge, cause);
        let bound = quic.registry().handle(id);
        if let Some(bound) = bound {
            bound.try_attach(quic)?;
        }
        Ok(bound)
    }

    pub(in crate::manifold) fn consumed<
        const ID: u8,
        B: stream::Retain<'d>,
        const TRACKED: usize,
    >(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        id: Id,
        bytes: usize,
    ) -> Result<(), manifold::Error> {
        self.release(quic, id, bytes)?;
        self.resume(quic, id)
    }

    pub(in crate::manifold) fn release<const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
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

    pub(in crate::manifold) fn resume<const ID: u8, B: stream::Retain<'d>, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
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

    pub(in crate::manifold) fn reject<const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        id: Id,
    ) -> Result<(), manifold::Error> {
        self.clear(quic, id, true)
    }

    fn clear<const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
        id: Id,
        retain: bool,
    ) -> Result<(), manifold::Error> {
        let credit = Credit::new(&mut self.session.h3);
        let retired = if retain {
            let open = match quic.registry().handle(id) {
                Some(handle) if !quic.registry().try_recv_eof(handle)? => Some(handle),
                _ => None,
            };
            let token = manifold::resident_token(open.map(|handle| handle.local().key()))?;
            let retired = credit.reject(id, token)?;
            if let Some(handle) = open {
                handle.try_attach(quic)?;
            }
            retired
        } else {
            credit.discard(id)?
        };
        let (stored, bytes) = retired.into_parts();
        let token = match stored {
            Some(token) => Some(token),
            None => {
                let key = quic.registry().resident_key(id);
                manifold::resident_token(key)?
            }
        };
        let (queued, bytes) = match token {
            Some(token) => Credit::new(&mut self.session.h3).discard_for(token, bytes)?,
            None => (0, bytes),
        };
        self.reconcile(quic, id, bytes, queued)
    }

    pub(in crate::manifold) fn reconcile<const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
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
}
