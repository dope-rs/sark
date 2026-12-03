use std::convert::Infallible;

use o3::buffer::{pool, resident, segments, storage};
use sark_core::{
    life::{self, session},
    manifold::client::io,
};
use sark_http::field::metadata::section::rules;

use crate::{
    ClientRole, client,
    conn::{event, machine},
    stream,
};

mod control;
mod drain;
pub mod state;

pub use control::Control;
pub use drain::Drain;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Opened {
    Ready,
    Idle,
}

const _: () = {
    assert!(core::mem::size_of::<Opened>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Opened>() == core::mem::align_of::<bool>());
};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(in crate::conn::machine) enum Shutdown {
    Immediate,
    Drain,
}

const _: () = {
    assert!(core::mem::size_of::<Shutdown>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Shutdown>() == core::mem::align_of::<bool>());
};

#[repr(transparent)]
pub struct Transfer<
    'a,
    'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(in crate::conn::machine) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

impl<'d, 'a, R, F, C, A, E> Transfer<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> + 'a,
    A: rules::Push,
    E: event::Evidence,
{
    pub(in crate::conn::machine) fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
    ) -> Self {
        Self { conn }
    }

    pub fn drain(&mut self, n: usize) {
        self.conn.egress.outbound.transfer().drain(n);
        self.flush_resets();
    }

    pub fn drain_into(&mut self, buf: &mut [u8]) -> usize {
        let written = {
            let (first, second) = self.conn.output();
            let left = first.len().min(buf.len());
            buf[..left].copy_from_slice(&first[..left]);
            let right = second.len().min(buf.len() - left);
            buf[left..left + right].copy_from_slice(&second[..right]);
            left + right
        };
        self.drain(written);
        written
    }

    pub fn discard<I: Copy, M: life::Mode<I, stream::Key>>(&mut self, conn: I, mode: &mut M) {
        if let Some(key) = self.conn.egress.headers.pending() {
            let _ = self.conn.egress.headers.discard(key);
        }
        self.conn
            .egress
            .outbound
            .payloads
            .clear(&mut self.conn.state, conn, mode);
    }

    pub(crate) fn has_write(&mut self) -> bool {
        self.flush_resets() != 0 || self.conn.egress.outbound.len() != 0
    }

    pub fn take_write(
        &mut self,
        buf: &mut [u8],
    ) -> Result<io::Output<segments::raw::Data<'d, (), Infallible>>, io::Error> {
        self.flush_resets();
        let write = self
            .conn
            .egress
            .outbound
            .transfer()
            .take_write::<R>(&mut self.conn.state, buf)?;
        self.flush_resets();
        Ok(write)
    }

    fn flush_resets(&mut self) -> usize {
        let pending = self.conn.state.active_streams.reset_len();
        if pending != 0 {
            self.conn.state.flush_resets(&mut self.conn.egress.outbound);
        }
        pending
    }
}

impl<'d, 'a, F, C> Transfer<'a, 'd, ClientRole, F, C>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> + 'a,
{
    /// Borrows the exact client output head across final-link admission.
    pub fn prepare(mut self, prefix: pool::Cursor) -> Result<client::Prepared<'a, 'd>, io::Reject> {
        self.flush_resets();
        let conn = self.conn;
        let write = conn.egress.outbound.transfer().bind_write(prefix)?;
        Ok(client::Prepared::new(&mut conn.state, write))
    }
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Transfer<'static, 'static, crate::ClientRole>>() == size_of::<usize>());
    assert!(align_of::<Transfer<'static, 'static, crate::ClientRole>>() == align_of::<usize>());
};
