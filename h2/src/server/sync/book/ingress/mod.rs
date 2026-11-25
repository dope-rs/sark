use o3::buffer::resident;
use sark_core::{
    decode::{self, request},
    manifold::{
        schedule,
        server::Event,
        stream::{Boundary, Message as _, Section},
    },
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine},
    frame::numbers,
    server::{
        self, payload,
        state::exchange::{Deferred, Routed},
        sync::book::{self, Book, phase::Phase},
    },
    stream,
};

type Connection<'d, P> = machine::Connection<
    crate::ServerRole,
    P,
    resident::Shared<'d>,
    rules::RejectPush,
    event::Ignore,
>;
type Incoming<'d, P> = Event<Connection<'d, P>>;
pub(in crate::server::sync) mod head;

pub(in crate::server::sync) struct Ingress<'a, 'd: 'a, R: decode::Decode<'d>> {
    book: &'a mut Book<'d, R>,
    connection: &'a mut Connection<'d, R::Plan>,
}

impl<'a, 'd: 'a, R> Ingress<'a, 'd, R>
where
    R: decode::Decode<'d>,
    R::Prepared: request::Synchronous<'d>,
    <<R::Head as request::Head<'d>>::Start as request::Selection>::Deferred<
        Routed<'d, R>,
    >: Deferred<'d, R>,
{
    pub(in crate::server::sync) fn new(
        book: &'a mut Book<'d, R>,
        conn: &'a mut Connection<'d, R::Plan>,
    ) -> Self {
        Self {
            book,
            connection: conn,
        }
    }

    fn try_receive(
        &mut self,
        stream: stream::Key,
        input: crate::server::state::exchange::Buffered<'d, R::Prepared>,
    ) -> Result<(), crate::server::state::exchange::Buffered<'d, R::Prepared>> {
        let Some(slot) = self.book.runtime.vacant(stream) else {
            return Err(input);
        };
        slot.store(Phase::Receiving(input), None);
        Ok(())
    }

    fn discard(&mut self, stream: stream::Key) -> Result<(), payload::Error> {
        if let Some(entry) = self.book.runtime.entry(stream) {
            // SAFETY: the phase is removed from the runtime beside this account.
            unsafe { book::raw::close(entry.into_inner(), &mut self.book.credit, self.connection) }?;
        }
        Ok(())
    }

    fn reset(&mut self, stream: stream::Key, error: numbers::ErrorCode) {
        let error = match self.discard(stream) {
            Ok(()) => error,
            Err(error) => error.code(),
        };
        self.connection.streams().cancel(stream, error);
    }

    fn reject(&mut self, failure: schedule::Insert<stream::Key, Phase<'d, R>>) {
        let (stream, error) = match &failure {
            schedule::Insert::Full { stream, .. } => (*stream, numbers::ErrorCode::EnhanceYourCalm),
            schedule::Insert::Occupied { stream, .. }
            | schedule::Insert::Excluded { stream, .. } => {
                (*stream, numbers::ErrorCode::InternalError)
            }
        };
        self.reset(stream, error);
    }

    fn admit(&mut self, stream: stream::Key, phase: Phase<'d, R>, limits: server::Config) {
        let block = match &phase {
            Phase::Routed(_) => Some(conn::DataBlock::Egress),
            _ if self.connection.output().len() >= limits.max_outbound_bytes => {
                Some(conn::DataBlock::Egress)
            }
            _ => None,
        };
        if let Err(failure) = self
            .book
            .runtime
            .try_insert(stream, phase, schedule::Activation::control(block))
        {
            self.reject(failure);
        }
    }

    fn data(
        &mut self,
        stream: stream::Key,
        data: event::DataPayload<resident::Shared<'d>>,
        boundary: Boundary,
        limits: server::Config,
    ) {
        let Some(entry) = self.book.runtime.entry(stream) else {
            data.discard();
            return;
        };
        let mut entry = entry.into_inner();
        let pushed = unsafe {
            book::raw::try_push(entry.get_mut(), &mut self.book.credit, data, limits)
        };
        match pushed {
            Ok(payload::Push::Accepted) => {}
            Ok(payload::Push::Rejected { input, error }) => {
                input.discard();
                // SAFETY: removal consumes the same entry selected beside this account.
                let error = match unsafe {
                    book::raw::close(entry, &mut self.book.credit, self.connection)
                } {
                    Ok(()) => error.code(),
                    Err(error) => error.code(),
                };
                self.connection.streams().cancel(stream, error);
                return;
            }
            Err(data) => {
                data.discard();
                return;
            }
        }
        if matches!(boundary, Boundary::End) {
            // SAFETY: DATA retained the original occupied entry and its account.
            unsafe {
                book::raw::finish(
                    entry,
                    &mut self.book.credit,
                    self.connection,
                    stream,
                    limits,
                )
            };
        }
    }

    fn finish(&mut self, stream: stream::Key, limits: server::Config) {
        if let Some(entry) = self.book.runtime.entry(stream) {
            // SAFETY: this entry and account are selected from the same table.
            unsafe {
                book::raw::finish(
                    entry.into_inner(),
                    &mut self.book.credit,
                    self.connection,
                    stream,
                    limits,
                )
            };
        }
    }

    pub(in crate::server::sync) fn event<O: Copy, P>(
        &mut self,
        router: &R,
        limits: server::Config,
        event: Incoming<'d, R::Plan>,
        owner: O,
        report: &mut P,
    ) where
        P: crate::server::app::Diagnostic<std::convert::Infallible, O>,
        <R::Head as request::Head<'d>>::Start: head::Begin<'d, R>,
    {
        match event {
            Event::Head {
                message: frame,
                head,
                section: part,
            } => {
                let stream = frame.key();
                let boundary = frame.boundary();
                if matches!(part, Section::Trailing) {
                    if matches!(boundary, Boundary::End) {
                        self.finish(stream, limits);
                    }
                    return;
                }
                let head = match head.try_request() {
                    Ok(head) => head,
                    Err(_) => {
                        self.reset(stream, numbers::ErrorCode::ProtocolError);
                        return;
                    }
                };
                if let Some(start) = self.select(router, stream, head, boundary, limits) {
                    head::Begin::begin(start, self, router, stream, limits, owner, report);
                }
            }
            Event::Data {
                message: frame,
                data,
            } => self.data(frame.key(), data, frame.boundary(), limits),
            Event::Reset { stream, .. } => {
                let result = self.discard(stream);
                if let Err(error) = result {
                    self.connection.streams().cancel(stream, error.code());
                }
            }
            Event::Retired(retired) => match retired {},
            Event::Control | Event::Established => {}
        }

    }
}
