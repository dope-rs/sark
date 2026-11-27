use o3::{buffer::storage, depot::{arena::linked::slots, raw::Proof}};
use sark_core::{
    life::session,
    manifold::{
        schedule,
        stream::Boundary,
    },
};
use sark_h2::{conn, stream};

use crate::{
    Reason,
    client::{call, receive::policies, state::State},
    message,
};

mod buffer;
mod driver;

use buffer::Buffer;
pub(super) use driver::Pending;

pub(in crate::client) trait RequestBody: AsRef<[u8]> + Sized {
    fn try_send<'d, C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>>(
        &mut self,
        conn: &mut crate::client::state::Connection<'d, C>,
        key: stream::Key,
        header: &[u8; message::HEADER_LEN],
        boundary: Boundary,
    ) -> Result<conn::DataOutcome, conn::Error>;
    /// # Safety
    /// `total` and `used` describe this same body's exact H2-admitted prefix.
    unsafe fn into_pending(
        self,
        header: [u8; message::HEADER_LEN],
        total: usize,
        used: usize,
        boundary: Boundary,
    ) -> Result<driver::Pending, crate::Status>;
}

impl RequestBody for storage::Shared {
    fn try_send<'d, C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>>(
        &mut self,
        conn: &mut crate::client::state::Connection<'d, C>,
        key: stream::Key,
        header: &[u8; message::HEADER_LEN],
        boundary: Boundary,
    ) -> Result<conn::DataOutcome, conn::Error> {
        conn.streams().retained().try_parts(key, header, self, 0, boundary)
    }

    unsafe fn into_pending(
        self,
        header: [u8; message::HEADER_LEN],
        total: usize,
        used: usize,
        boundary: Boundary,
    ) -> Result<driver::Pending, crate::Status> {
        Ok(driver::Pending::message(
            header, self, total, used, boundary,
        ))
    }
}

impl<'d, C> State<'d, C>
where
    C: session::Storage + o3::buffer::raw::Convert<o3::buffer::resident::Shared<'d>>,
{
    pub(in crate::client) fn reserve<D: crate::Codec>(
        &self,
        codec: &mut D,
        value: &D::Encode,
    ) -> call::Admission<storage::Shared> {
        let Some(lease) = self.egress.acquire() else {
            return call::Admission::Pending;
        };
        match codec.encode(value, lease) {
            Ok(payload) => call::Admission::Ready(payload),
            Err(status) => call::Admission::Rejected(status),
        }
    }

    pub(super) fn finish_request<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let mut entry = self.calls.records.entry(stream).ok_or_else(|| {
            crate::Status::new(crate::Code::Internal, Reason::RequestUnknown)
        })?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            if record.response.is_none() && record.requests.is_empty() {
                entry.discard();
            }
            return Ok(());
        }
        if let Some(back) = record.requests.back() {
            unsafe { self.calls.requests.back_mut(back) }.finish();
            record.boundary = Boundary::End;
            entry.activate(schedule::Activation::data(None));
            self.calls.drive(
                &mut self.connection, schedule::Egress::Unchanged, &mut self.ingress, policy,
            )?;
            return Ok(());
        }
        match self.connection.streams().try_to(stream, &[], &[], Boundary::End, conn::machine::streams::Limit::QUANTUM) {
            Ok(conn::DataOutcome::Ended | conn::DataOutcome::Sent(_)) => {
                record.boundary = Boundary::End;
                if record.response.is_none() {
                    entry.discard();
                }
            }
            Ok(conn::DataOutcome::Blocked(block)) => {
                let permit = self.calls.requests.permit().ok_or_else(|| {
                    crate::Status::new(crate::Code::ResourceExhausted, Reason::PendingRequests)
                })?;
                let claim = permit.claim(Pending::End);
                slots::Live::push_back(unsafe { Proof::new((claim, &mut record.requests)) });
                record.boundary = Boundary::End;
                entry.activate(schedule::Activation::data(Some(block)));
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    pub(in crate::client) fn send_bytes<R: policies::Policy>(
        &mut self,
        stream: stream::Key,
        body: &[u8],
        boundary: Boundary,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let result = Self::send_body(
            &mut self.calls, &mut self.connection, &mut self.ingress,
            stream, Buffer::new(body, &self.egress), boundary, policy,
        );
        if result.is_err() {
            self.cancel(stream, policy);
        }
        result
    }

    pub(in crate::client) fn send_body<B: RequestBody, R: policies::Policy>(
        calls: &mut super::calls::Store<'d>,
        conn: &mut crate::client::state::Connection<'d, C>,
        input: &mut crate::client::receive::Assembler<'d>,
        stream: stream::Key,
        mut body: B,
        boundary: Boundary,
        policy: &R,
    ) -> Result<(), crate::Status> {
        let len = body.as_ref().len();
        if len > calls.max_message_len {
            return Err(crate::Status::new(crate::Code::ResourceExhausted, Reason::MessageLarge));
        }
        let header = message::Frame::header(message::Compression::Plain, len as u32);
        let total = header.len() + len;
        let force = calls.records.has_work();
        let mut entry = calls.records.entry(stream).ok_or_else(|| {
            crate::Status::new(crate::Code::Internal, Reason::RequestUnknown)
        })?;
        let record = entry.get_mut();
        if matches!(record.boundary, Boundary::End) {
            return Err(crate::Status::new(crate::Code::Internal, Reason::RequestClosed));
        }
        let queued = !record.requests.is_empty() || force;
        let (used, wait) = if queued {
            (0, None)
        } else {
            match body.try_send(conn, stream, &header, boundary) {
                Ok(conn::DataOutcome::Sent(used)) if used.get() == total => {
                    record.boundary = boundary;
                    if record.response.is_none() && matches!(boundary, Boundary::End) {
                        entry.discard();
                    }
                    return Ok(());
                }
                Ok(conn::DataOutcome::Sent(used)) => (used.get(), None),
                Ok(conn::DataOutcome::Ended) => (0, None),
                Ok(conn::DataOutcome::Blocked(block)) => (0, Some(block)),
                Err(error) => return Err(error.into()),
            }
        };
        let permit = calls.requests.permit().ok_or_else(|| {
            crate::Status::new(crate::Code::ResourceExhausted, Reason::PendingRequests)
        })?;
        // The same H2 attempt admitted exactly `used` bytes of this body,
        // or the unchanged queued/blocked path supplies zero.
        let item = unsafe { body.into_pending(header, total, used, boundary) }?;
        let claim = permit.claim(item);
        slots::Live::push_back(unsafe { Proof::new((claim, &mut record.requests)) });
        record.boundary = boundary;
        entry.activate(schedule::Activation::data(wait));
        if queued {
            calls.drive(conn, schedule::Egress::Unchanged, input, policy)?;
        }
        Ok(())
    }
}
