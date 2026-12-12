use dope_quic::wire::stream::Direction;
use o3::buffer::storage::inline;
use sark_http::field::metadata::{block, section::rules};

use crate::{conn, conn::io::write::feedback::Feedback, frame, stream};

/// Exclusive capability for mutating one connection's critical H3 streams.
#[repr(transparent)]
pub struct Control<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
}

impl<'a, 'd, P: rules::Policy, A: rules::Push, H: block::Initial> Control<'a, 'd, P, A, H> {
    pub(crate) const STREAMS: usize = 3;

    pub(in crate::conn) const fn new(conn: &'a mut conn::Connection<'d, P, A, H>) -> Self {
        Self { conn }
    }

    pub fn open(&mut self, target: impl Into<stream::Target>) -> Result<(), conn::Error> {
        let conn = &mut *self.conn;
        let target = target.into();
        let id = target.stream_id();
        if matches!(id.direction(), Direction::Bidi) {
            return Err(conn::Error::StreamKind {
                stream_id: id.get(),
            });
        }
        if let Some(existing) = conn.session.control {
            return Err(conn::Error::ControlExists {
                existing: existing.stream_id().get(),
                attempted: id.get(),
            });
        }
        let prefix = conn.settings.local_settings.try_prefix()?;
        conn.queues.enqueue::<true>(target, prefix)?;
        conn.session.control = Some(target);
        Ok(())
    }

    pub fn open_encoder(&mut self, target: impl Into<stream::Target>) -> Result<(), conn::Error> {
        let conn = &mut *self.conn;
        let target = target.into();
        if let Some(existing) = conn.session.qpack_encoder {
            return Err(conn::Error::EncoderExists {
                existing: existing.stream_id().get(),
                attempted: target.stream_id().get(),
            });
        }
        let id = target.stream_id();
        if matches!(id.direction(), Direction::Bidi) {
            return Err(conn::Error::StreamKind {
                stream_id: id.get(),
            });
        }
        const TYPE: u8 = {
            assert!(frame::STREAM_TYPE_QPACK_ENCODER.encoded_len() == 1);
            frame::STREAM_TYPE_QPACK_ENCODER.get() as u8
        };
        let prefix = frame::Prefix::Inline(inline::Bytes::from([TYPE]));
        conn.queues.enqueue::<true>(target, prefix)?;
        conn.session.qpack_encoder = Some(target);
        Ok(())
    }

    pub fn open_decoder(&mut self, target: impl Into<stream::Target>) -> Result<(), conn::Error> {
        let conn = &mut *self.conn;
        let target = target.into();
        let id = target.stream_id();
        if matches!(id.direction(), Direction::Bidi) {
            return Err(conn::Error::StreamKind {
                stream_id: id.get(),
            });
        }
        if let Some(existing) = conn.session.qpack_decoder {
            return Err(conn::Error::DecoderExists {
                existing: existing.stream_id().get(),
                attempted: id.get(),
            });
        }
        let prefix = frame::STREAM_TYPE_QPACK_DECODER.get() as u8;
        Feedback::new(&mut conn.qpack.feedback, &mut conn.queues.write_budget)
            .try_prepend(prefix)?;
        conn.session.qpack_decoder = Some(target);
        Ok(())
    }

    pub(crate) fn has_encoder(&self) -> bool {
        self.conn.session.qpack_encoder.is_some()
    }

    pub fn set_capacity(&mut self, capacity: usize) -> Result<(), conn::Error> {
        let conn = &mut *self.conn;
        let target = conn
            .session
            .qpack_encoder
            .ok_or(conn::Error::EncoderMissing)?;
        let limit = conn
            .qpack
            .qpack_encoder
            .plan_limit(capacity)
            .map_err(conn::Error::Encode)?;
        let prefix = crate::frame::Prefix::from(&limit);
        conn.queues.enqueue::<true>(target, prefix)?;
        limit.commit();
        Ok(())
    }
}

const _: () =
    assert!(core::mem::size_of::<Control<'static, 'static>>() == core::mem::size_of::<usize>());
