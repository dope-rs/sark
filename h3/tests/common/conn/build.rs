use dope_quic::wire::stream::Id;
use o3::{alloc, buffer::write::Sink};
use sark_core::http::field::{
    self,
    metadata::{block, section::rules},
};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn::{
        self,
        event::Event,
        io::{Receive, Send},
    },
    frame,
    qpack::encoder::{self, Encoder},
};

use crate::common::conn::{next_event, payload::Write as _};

#[derive(Debug)]
pub enum Error {
    Encoder(encoder::BuildError),
    Encode(encoder::Error),
}

#[derive(Debug)]
pub enum Build {
    Fields(encoder::Error),
    Frame(frame::EncodeError),
}

#[derive(Debug)]
pub enum Delivery {
    Send(conn::Error),
    PollWrite(conn::Error),
    MissingWrite,
    Bytes(alloc::Error),
    Receive(conn::Error),
    PollEvent(conn::Error),
}

pub trait Fields: field::Source + Sized {
    fn try_deliver(
        self,
        sender: &mut conn::Connection<'_, rules::RetainRaw, rules::RejectPush, block::Response>,
        receiver: &mut conn::Connection<'_, rules::RetainRaw, rules::RejectPush, block::Plan>,
    ) -> Result<(), Delivery> {
        let stream = Id::ZERO;
        let charge = Send::new(sender)
            .headers(stream, self, Boundary::More)
            .map_err(Delivery::Send)?;
        let write = sender
            .events()
            .poll_write()
            .map_err(Delivery::PollWrite)?
            .ok_or(Delivery::MissingWrite)?;
        let actual = write.charge();
        let bytes = write.try_bytes().map_err(Delivery::Bytes)?;
        Receive::new(receiver)
            .append(stream, bytes, Boundary::More)
            .map_err(Delivery::Receive)?;
        let headers = matches!(
            next_event(receiver).map_err(Delivery::PollEvent)?,
            Some(Event::Headers { message, .. }) if message.stream_id() == stream.into()
        );
        assert_eq!(actual, Some(charge));
        assert!(headers);
        Ok(())
    }

    fn try_block(self) -> Result<Vec<u8>, encoder::Error> {
        let mut block = Vec::new();
        Encoder::new().encode(0, self, &mut block)?;
        Ok(block)
    }

    fn try_headers(self) -> Result<Vec<u8>, Build> {
        let block = self.try_block().map_err(Build::Fields)?;
        let mut wire = Vec::new();
        frame::Payload::encode(frame::TYPE_HEADERS, &block, &mut wire).map_err(Build::Frame)?;
        Ok(wire)
    }
}
impl<T: field::Source> Fields for T {}

pub trait Settings {
    fn try_wire(&self) -> Result<Vec<u8>, frame::EncodeError>;
}
impl Settings for frame::Settings {
    fn try_wire(&self) -> Result<Vec<u8>, frame::EncodeError> {
        let mut payload = Vec::new();
        self.encode(&mut payload)
            .map_err(|error| frame::EncodeError::Reserve {
                required: self.encoded_len(),
                error,
            })?;
        try_settings(&payload)
    }
}

pub(crate) fn try_settings(payload: &[u8]) -> Result<Vec<u8>, frame::EncodeError> {
    let mut wire = Vec::new();
    let prefix = frame::STREAM_TYPE_CONTROL.pack();
    wire.write_slice(prefix.as_ref())
        .map_err(|error| frame::EncodeError::Reserve {
            required: prefix.len(),
            error,
        })?;
    frame::Payload::encode(frame::TYPE_SETTINGS, payload, &mut wire)?;
    Ok(wire)
}
