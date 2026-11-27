use std::{convert::Infallible, marker::PhantomData, mem::ManuallyDrop};

use o3::buffer::resident;
use sark_core::{
    body::credit,
    manifold::{schedule, server::Event, stream::{Boundary, Message as _, Section}},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine},
    frame::numbers,
    server::{self, payload, sync::{Dispatch, book::{self, Book, phase::Phase}}},
    stream,
};

type Connection<'d, R> = machine::Connection<
    'd, crate::ServerRole, <R as sark_core::decode::Decode<'d>>::Plan,
    resident::Shared<'d>, rules::RejectPush, event::Ignore,
>;

pub struct Input<'a, 'd, R: Dispatch<'d>, O: credit::Origin> {
    pub(in crate::server::sync::book) connection: &'a mut Connection<'d, R>,
    pub(in crate::server::sync::book) limits: server::Config,
    pub(in crate::server::sync::book) origin: PhantomData<fn(O) -> O>,
}

impl<'d, R: Dispatch<'d>, O: credit::Origin> Input<'_, 'd, R, O> {
    pub fn connection(&mut self) -> &mut Connection<'d, R> { self.connection }
    pub fn limits(&self) -> server::Config { self.limits }
    pub fn headers_ready(&mut self) -> bool { self.connection.streams().headers().is_ready() }
    pub fn blocked(&self) -> bool {
        self.connection.output().len() >= self.limits.max_outbound_bytes
    }
    pub fn reset(&mut self, key: stream::Key, error: numbers::ErrorCode) {
        self.connection.streams().cancel(key, error);
    }

    pub fn discard(
        &mut self,
        input: credit::Loan<o3::mem::slot::Occupied<'_, book::phase::Entry<'_, 'd, R>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
    ) -> Result<(), payload::Error> {
        book::raw::close_bound(input, ledger, self.connection)
    }
}

impl<'d, R: Dispatch<'d>> Book<'d, R> {
    fn discard(
        &mut self,
        connection: &mut Connection<'d, R>,
        key: stream::Key,
    ) -> Result<(), payload::Error> {
        if let Some(entry) = self.runtime.entry(key) {
            unsafe { book::raw::close(entry.into_inner(), &mut self.credit, connection) }?;
        }
        Ok(())
    }

    fn reset(
        &mut self,
        connection: &mut Connection<'d, R>,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) {
        let error = match self.discard(connection, key) {
            Ok(()) => error,
            Err(error) => error.code(),
        };
        connection.streams().cancel(key, error);
    }

    fn status(
        &mut self,
        connection: &mut Connection<'d, R>,
        key: stream::Key,
        status: sark_http::payload::response::status::Code,
        limits: server::Config,
    ) {
        let blocked = (connection.output().len() >= limits.max_outbound_bytes)
            .then_some(conn::DataBlock::Egress);
        if let Err(failure) = self.runtime.try_insert(
            key, Phase::Status(status), schedule::Activation::control(blocked),
        ) {
            let (key, error) = match failure {
                schedule::Insert::Full { stream, .. } => (stream, numbers::ErrorCode::EnhanceYourCalm),
                schedule::Insert::Occupied { stream, .. }
                | schedule::Insert::Excluded { stream, .. } => (stream, numbers::ErrorCode::InternalError),
            };
            self.reset(connection, key, error);
        }
    }

    fn finish<C: Copy, P: server::app::Diagnostic<Infallible, C>>(
        &mut self,
        router: &R,
        connection: &mut Connection<'d, R>,
        key: stream::Key,
        limits: server::Config,
        owner: C,
        report: &mut P,
    ) {
        let Some(entry) = self.runtime.entry(key) else { return; };
        let mut entry = ManuallyDrop::new(entry.into_inner());
        self.credit.scope(|mut ledger| {
            let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
            let mut native = Input { connection, limits, origin: PhantomData };
            router.finish(input, &mut ledger, &mut native, owner, report);
        });
    }

    pub(in crate::server::sync) fn event<C: Copy, P: server::app::Diagnostic<Infallible, C>>(
        &mut self,
        router: &R,
        connection: &mut Connection<'d, R>,
        limits: server::Config,
        event: Event<'d, Connection<'d, R>>,
        owner: C,
        report: &mut P,
    ) {
        match event {
            Event::Head { message, head, section } => {
                let key = message.key();
                let boundary = message.boundary();
                if matches!(section, Section::Trailing) {
                    if matches!(boundary, Boundary::End) {
                        self.finish(router, connection, key, limits, owner, report);
                    }
                    return;
                }
                let head = match head.try_request() {
                    Ok(head) => head,
                    Err(_) => {
                        self.reset(connection, key, numbers::ErrorCode::ProtocolError);
                        return;
                    }
                };
                let head = match router.try_head(head) {
                    Ok(head) => head,
                    Err(error) => {
                        self.status(connection, key, error.status(), limits);
                        return;
                    }
                };
                let mut selected = ManuallyDrop::new(self.runtime.vacant(key));
                self.credit.scope(|mut ledger| {
                    let input = unsafe { ledger.bind_mut(&mut *selected).into_slot() };
                    let mut native = Input { connection, limits, origin: PhantomData };
                    router.begin(
                        head, input, &mut ledger, &mut native, key, boundary, owner, report,
                    );
                });
            }
            Event::Data { message, data } => {
                let Some(entry) = self.runtime.entry(message.key()) else {
                    data.discard();
                    return;
                };
                let mut entry = ManuallyDrop::new(entry.into_inner());
                self.credit.scope(|mut ledger| {
                    let input = unsafe { ledger.bind_mut(&mut *entry).into_slot() };
                    let mut native = Input { connection, limits, origin: PhantomData };
                    router.push(
                        input, &mut ledger, &mut native, data, message.boundary(), owner, report,
                    );
                });
            }
            Event::Reset { stream, .. } => {
                if let Err(error) = self.discard(connection, stream) {
                    connection.streams().cancel(stream, error.code());
                }
            }
            Event::Retired(retired) => match retired {},
            Event::Control | Event::Established => {}
        }
    }
}
