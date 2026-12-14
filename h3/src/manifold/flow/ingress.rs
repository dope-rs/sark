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
use o3::{buffer::segments, mem::slot};
use sark_core::http::{
    field::metadata::{block, section::rules},
    owner::cause,
};
use sark_core::{
    life::{self, mode},
    manifold::stream::Boundary,
};

use crate::{
    conn::{event, io},
    frame::ErrorCode,
    manifold::{self, owners},
};

type Held<'a, 'd, P, H> = slot::Occupied<'a, event::Event<'d, event::Token, P, H>>;

/// Exclusive ingress authority borrowed from one HTTP/3 session.
#[repr(transparent)]
pub struct Ingress<'session, 'd, P: rules::Policy, H: block::Initial> {
    session: &'session mut manifold::Session<'d, P, H>,
}

enum Settlement<'scope> {
    Idle,
    End(resident::Handle<'scope>),
    Stopped(resident::Handle<'scope>),
    Data(resident::Handle<'scope>, Boundary, usize),
}

impl<'scope> Settlement<'scope> {
    fn release<'d, P, H, const ID: u8, B, const TRACKED: usize>(
        self,
        ingress: &mut Ingress<'_, 'd, P, H>,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
    ) -> Result<(), manifold::Error>
    where
        P: rules::Policy,
        H: block::Initial,
        B: stream::Retain<'d>,
    {
        let handle = match self {
            Self::Idle => return Ok(()),
            Self::End(handle) => handle,
            Self::Stopped(handle) => {
                let done = handle.id().direction() == Direction::Uni
                    || quic.registry().try_recv_eof(handle)?;
                if !done || Status::new(&ingress.session.h3).contains(handle.local()) {
                    return Ok(());
                }
                handle
            }
            Self::Data(handle, boundary, bytes) => {
                ingress.consumed(quic, handle.id(), bytes)?;
                if boundary == Boundary::More {
                    return Ok(());
                }
                handle
            }
        };
        handle.try_release(quic)?;
        Ok(())
    }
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
        let (owner, bound) = manifold::select(self.session, quic, event.event, event.key)?;
        let mut net = super::Transport::new(quic, &mut self.session.receive_credits, owner, bound);
        let h3 = &mut self.session.h3;
        let mut life = mode::Disabled(());
        manifold::ingest::<true, P, H, _, _, _>(&mut net, h3, event.event, &mut life, (), None)?;
        let _ = net.pump::<true, _, _, _, _>(h3, &mut life, ())?;
        Ok(())
    }

    fn message<'scope, const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &scope::Access<'scope, 'd, ID, B, TRACKED>,
        duty: &mut Settlement<'scope>,
        message: event::Message<event::Token>,
        data: Option<&Option<segments::raw::Data<'d, (), Infallible>>>,
    ) -> Result<event::Message<Id>, manifold::Error> {
        let selected = Self::identity(quic, message.stream_id())?;
        let boundary = message.boundary();
        *duty = match data {
            Some(data) if Credit::new(&mut self.session.h3).is_held() => {
                let bytes = data.as_ref().map_or(0, |data| data.len().get());
                Settlement::Data(selected, boundary, bytes)
            }
            _ if boundary == Boundary::End => Settlement::End(selected),
            _ => Settlement::Idle,
        };
        Ok(event::Message::new(selected.id(), boundary))
    }

    fn terminal<'scope, const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        duty: &mut Settlement<'scope>,
        token: event::Token,
        origin: event::Origin,
        released: Option<usize>,
    ) -> Result<Id, manifold::Error> {
        if origin == event::Origin::Wire {
            let raw = token.raw();
            return Ok(Id::new(raw).ok_or(crate::conn::Error::Identity { raw })?);
        }
        let handle = Self::identity(quic, token)?;
        *duty = match released {
            Some(bytes) => {
                self.reconcile(quic, handle.id(), bytes, 0)?;
                Settlement::End(handle)
            }
            None => Settlement::Stopped(handle),
        };
        Ok(handle.id())
    }

    /// Consumes one event synchronously within its original QUIC scope.
    /// The callback borrows the event; its payload and held credit return afterward.
    /// Terminal bindings retire through the same resident proof as server ingress.
    pub fn consume<'scope, const ID: u8, B, R, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        consume: impl FnOnce(&event::Event<'d, Id, P, H>) -> R,
    ) -> Result<io::Step<R>, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        let event = match self.session.ingress().poll(quic)? {
            io::Step::Item(held) => held.into_inner(),
            io::Step::More => return Ok(io::Step::More),
            io::Step::Idle => return Ok(io::Step::Idle),
        };
        let mut duty = Settlement::Idle;
        let event = match event {
            event::Event::QpackCancelled { cancel } => {
                let Some(bound) = self.cancel(quic, cancel, &mut mode::Disabled(()), ())? else {
                    return Ok(io::Step::More);
                };
                duty = Settlement::Stopped(bound);
                event::Event::Stopped {
                    stream_id: cancel.stream(),
                    error_code: Code::from_u16(ErrorCode::RequestCancelled.wire_code()),
                    origin: event::Origin::Transport,
                }
            }
            event::Event::Settings(settings) => event::Event::Settings(settings),
            event::Event::Headers { message, head } => {
                event::Event::from((self.message(quic, &mut duty, message, None)?, head))
            }
            event::Event::Trailers { message, head } => {
                event::Event::from((head, self.message(quic, &mut duty, message, None)?))
            }
            event::Event::Data { message, data } => event::Event::Data {
                message: self.message(quic, &mut duty, message, Some(&data))?,
                data,
            },
            event::Event::PushPromise {
                message,
                push_id,
                head,
            } => event::Event::PushPromise {
                message: self.message(quic, &mut duty, message, None)?,
                push_id,
                head,
            },
            event::Event::CancelPush { push_id } => event::Event::CancelPush { push_id },
            event::Event::Finished { stream_id: id } => {
                let handle = Self::identity(quic, id)?;
                duty = Settlement::End(handle);
                event::Event::Finished {
                    stream_id: handle.id(),
                }
            }
            event::Event::Reset {
                stream_id: id,
                error_code: code,
                origin,
                released,
            } => event::Event::Reset {
                stream_id: self.terminal(quic, &mut duty, id, origin, Some(released))?,
                error_code: code,
                origin,
                released,
            },
            event::Event::Rejected {
                stream_id: id,
                error,
            } => {
                let handle = Self::identity(quic, id)?;
                let id = handle.id();
                self.reject(quic, id)?;
                self.session
                    .h3
                    .queues
                    .discard(id)
                    .map_err(|(error, _retired)| error)?;
                let code = Code::from_u16(ErrorCode::Message.wire_code());
                quic.sender().try_stop(handle, code)?;
                if id.direction() == Direction::Bidi {
                    quic.sender().try_reset(
                        handle,
                        code,
                        &mut owners::Projection::new(&mut mode::Disabled(()), ()),
                    )?;
                }
                if !Status::new(&self.session.h3).is_rejected(id) {
                    handle.try_release(quic)?;
                }
                event::Event::Rejected {
                    stream_id: id,
                    error,
                }
            }
            event::Event::Stopped {
                stream_id: id,
                error_code: code,
                origin,
            } => event::Event::Stopped {
                stream_id: self.terminal(quic, &mut duty, id, origin, None)?,
                error_code: code,
                origin,
            },
            event::Event::PushHeaders {
                message,
                push_id,
                head,
            } => {
                let message = self.message(quic, &mut duty, message, None)?;
                event::Event::from(((message, push_id), head))
            }
            event::Event::PushTrailers {
                message,
                push_id,
                head,
            } => {
                let message = self.message(quic, &mut duty, message, None)?;
                event::Event::from((head, (message, push_id)))
            }
            event::Event::PushData {
                message,
                push_id,
                data,
            } => event::Event::PushData {
                message: self.message(quic, &mut duty, message, Some(&data))?,
                push_id,
                data,
            },
            event::Event::GoAway { id } => event::Event::GoAway { id },
        };

        let output = consume(&event);
        drop(event);
        duty.release(self, quic)?;
        Ok(io::Step::Item(output))
    }

    pub(in crate::manifold) fn poll<'scope, const ID: u8, B, const TRACKED: usize>(
        mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
    ) -> Result<io::Step<Held<'session, 'd, P, H>>, manifold::Error>
    where
        B: stream::Retain<'d>,
    {
        self.credits(quic)?;
        self.session.h3.events().poll_held().map_err(Into::into)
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

    pub(in crate::manifold) fn cancel<'scope, const ID: u8, B, C: Copy, O, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        cancel: event::Cancellation,
        life: &mut O,
        handle: C,
    ) -> Result<Option<resident::Handle<'scope>>, manifold::Error>
    where
        B: stream::Recv,
        O: life::Mode<C, Id>,
        O::Retention: release::Mode,
    {
        let id = cancel.stream();
        if id.kind() != Kind::ClientBidi {
            return Ok(None);
        }
        if cancel.is_settled() {
            return Ok(quic.registry().handle(id));
        }
        if !H::REQUEST && quic.registry().handle(id).is_none() {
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
        self.credits(quic)
    }

    fn credits<const ID: u8, B: stream::Retain<'d>, const TRACKED: usize>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, B, TRACKED>,
    ) -> Result<(), manifold::Error> {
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
