use o3::buffer::{hold, pool::Pool, storage::Shared};
use sark_core::{
    life::{self, audit},
    manifold::stream::Boundary,
};
use sark_h2::{
    conn::{
        self, config,
        event::{self, Event},
        machine::Connection,
    },
    stream::{Id, Key},
};
use sark_http::field::metadata::block::Plan;
use sark_http::owner;
use std::{fmt, ops::ControlFlow, ptr};

use crate::common::protocol::Session;

#[derive(Debug)]
pub enum Error {
    Config(config::Error),
    Connection(conn::Error),
    Data(ControlFlow<conn::DataBlock, usize>),
    Payload,
}

pub trait Frames {
    fn data(self, count: usize) -> Vec<u8>;

    /// A full plaintext owner containing DATA and a non-flow-controlled extension.
    fn record(self, ping: Option<[u8; 8]>) -> [u8; 16_384];
}

impl Frames for Id {
    fn data(self, count: usize) -> Vec<u8> {
        let mut wire = Vec::new();
        for _ in 0..count {
            wire.extend_from_slice(&[0, 0, 5, 0, 0]);
            wire.extend_from_slice(&self.into_u32().to_be_bytes());
            wire.extend_from_slice(b"abcde");
        }
        wire
    }

    fn record(self, ping: Option<[u8; 8]>) -> [u8; 16_384] {
        let mut record = [0u8; 16_384];
        record[..5].copy_from_slice(&[0, 2, 0, 0, 0]);
        record[5..9].copy_from_slice(&self.into_u32().to_be_bytes());
        record[9..521].fill(b'x');
        record[521..530].copy_from_slice(&[0, 61, 238, 255, 0, 0, 0, 0, 0]);
        if let Some(opaque) = ping {
            record[523] = 221;
            record[16_367..16_376].copy_from_slice(&[0, 0, 8, 6, 0, 0, 0, 0, 0]);
            record[16_376..].copy_from_slice(&opaque);
        }
        record
    }
}

pub trait Ingress<'d> {
    fn try_owned(&mut self, bytes: &[u8]) -> Result<(), conn::Error>;
    fn try_chunks(&mut self, frame: &[u8; 14]) -> Result<(), conn::Error>;
    fn try_data(&mut self) -> Result<Option<event::DataPayload<'d>>, conn::Error>;
}

impl<'d> Ingress<'d> for Connection<'d, Plan> {
    fn try_owned(&mut self, bytes: &[u8]) -> Result<(), conn::Error> {
        let _ = self.ingress().ingest(Shared::try_copy(bytes)?)?;
        Ok(())
    }

    fn try_chunks(&mut self, frame: &[u8; 14]) -> Result<(), conn::Error> {
        for chunk in fragments(frame) {
            self.try_owned(chunk)?;
        }
        Ok(())
    }

    fn try_data(&mut self) -> Result<Option<event::DataPayload<'d>>, conn::Error> {
        while let Some(mut event) = Session::new(&mut *self).try_next()? {
            if let Event::Data {
                stream_id: id,
                data,
                boundary,
            } = unsafe { event.get_mut() }
            {
                let key = matches!(boundary, Boundary::End).then_some(*id);
                // SAFETY: move the DATA owner once and finish its event before borrowing the connection again.
                let data = unsafe { ptr::read(data) };
                unsafe { event.finish::<false>(key) };
                return Ok(Some(data));
            }
            event.discard();
        }
        Ok(None)
    }
}

pub(crate) fn fragments(frame: &[u8; 14]) -> [&[u8]; 5] {
    [
        &frame[..10],
        &frame[10..11],
        &frame[11..12],
        &frame[12..13],
        &frame[13..],
    ]
}

pub const GOAWAY: [u8; 4096] = {
    let mut record = [0u8; 4096];
    record[2] = 12;
    record[3] = 7;
    record[17] = b'b';
    record[18] = b'y';
    record[19] = b'e';
    record[20] = b'!';
    record[22] = 15;
    record[23] = 226;
    record[24] = 255;
    record
};

pub struct Release<'a> {
    pub pool: &'a Pool,
    pub stream: Id,
    pub charge: hold::Charge,
    pub count: usize,
}

impl life::Observer<(), Key> for Release<'_> {
    fn observe(&mut self, event: life::Event<(), Key>) {
        if let life::Event::ResponseOwnership(effect) = event {
            assert!(
                effect.change() == owner::Change::StagingReleased(owner::cause::Staging::Closed,)
            );
            assert_eq!(
                self.pool.available(),
                1,
                "owner released before notification"
            );
            assert_eq!(effect.key().stream().id(), self.stream);
            assert_eq!(effect.charge(), self.charge);
            self.count += 1;
        }
    }

    fn diagnostic<E: fmt::Debug>(&mut self, _: &E) {
        self.count += 1;
    }

    fn audit(&mut self, _: (), _: audit::Snapshot) {
        self.count += 1;
    }
}
