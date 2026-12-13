use dope_quic::wire::stream::Id;
use sark_core::manifold::stream::Boundary;
use sark_core::{
    http::field::metadata::{
        block,
        section::rules::{RejectPush, RetainRaw},
    },
    literal,
};
use sark_h3::conn::{
    Connection,
    io::{Receive, Send},
    options::{self, Config},
    output::Write,
};

use crate::common::{
    conn::{build::Delivery, next_event},
    field::entry,
    stream::Error,
};

type Sender<'d> = Connection<'d, RetainRaw, RejectPush, block::Plan>;

pub struct Setup {
    egress: options::Egress,
}

impl Setup {
    pub fn with_writes(writes: usize) -> Self {
        Self {
            egress: options::Egress {
                write_capacity: writes,
                ..options::Egress::default()
            },
        }
    }

    pub fn new(writes: usize, wire: usize, resident: usize) -> Self {
        Self {
            egress: options::Egress {
                write_capacity: writes,
                wire_bytes: wire,
                resident_bytes: resident,
            },
        }
    }

    pub fn try_build<'d>(self) -> Result<Sender<'d>, options::Error> {
        Connection::with_config(Config {
            egress: self.egress,
            ..Config::default()
        })
    }

    pub fn try_recover<'d>(mut conn: Sender<'d>, stream: Id) -> Result<Write<'d>, Delivery> {
        let before = conn.events().poll_write().map_err(Delivery::PollWrite)?;
        assert!(before.is_none());
        let charge = Send::new(&mut conn)
            .headers(stream, [literal!(entry(b":status", b"204"))], Boundary::End)
            .map_err(Delivery::Send)?;
        assert!(charge.is_empty());
        let queued = conn.events().poll_write().map_err(Delivery::PollWrite)?;
        let write = queued.ok_or(Delivery::MissingWrite)?;
        assert_eq!(write.stream_id(), stream);
        let after = conn.events().poll_write().map_err(Delivery::PollWrite)?;
        assert!(after.is_none());
        Ok(write)
    }

    /// Prepares a 256-byte QPACK table with one permitted blocked stream.
    pub fn try_dynamic<'d>(writes: usize, bytes: usize) -> Result<Sender<'d>, Error> {
        const SETTINGS: &[u8] = &[0, 4, 5, 1, 0x41, 0, 7, 1];
        let mut conn = Self::new(writes, bytes, options::Egress::default().resident_bytes)
            .try_build()
            .map_err(Error::Config)?;
        let encoder = Id::try_from(3).map_err(Error::Id)?;
        let control = Id::try_from(2).map_err(Error::Id)?;
        conn.control()
            .open_encoder(encoder)
            .map_err(Error::Connection)?;
        let _ = conn.events().poll_write().map_err(Error::Connection)?;
        Receive::new(&mut conn)
            .append(control, SETTINGS, Boundary::More)
            .map_err(Error::Connection)?;
        let _ = next_event(&mut conn).map_err(Error::Connection)?;
        conn.control()
            .set_capacity(256)
            .map_err(Error::Connection)?;
        let _ = conn.events().poll_write().map_err(Error::Connection)?;
        Ok(conn)
    }
}
