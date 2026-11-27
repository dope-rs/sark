use o3::alloc;
use sark_core::manifold::stream::Boundary;
use sark_grpc::client::session;
use sark_h2::{
    ServerRole,
    conn::{self, machine::Connection},
    frame::{numbers::ErrorCode, payload::GoAway},
    stream,
};

use crate::common::grpc::wire::{Failure, Peer, transfer};
use crate::common::headers;

pub fn try_peer<'d>(
    client: &mut session::Session<'_, 'd>,
) -> Result<(Connection<'d, ServerRole>, Vec<stream::Key>), Failure> {
    let (mut server, streams) = Peer::try_server(client)?;
    transfer::try_response(client, &mut server)?;
    Ok((server, streams))
}

#[derive(Debug)]
pub enum Error {
    Encode(alloc::Error),
    Protocol(conn::Error),
    Goaway { last: stream::Id, code: ErrorCode },
}

pub trait Last {
    fn try_goaway(self, code: ErrorCode) -> Result<Vec<u8>, Error>;
}

impl Last for stream::Id {
    fn try_goaway(self, code: ErrorCode) -> Result<Vec<u8>, Error> {
        let mut wire = Vec::new();
        GoAway::new(self, code, b"peer retirement")
            .ok_or(Error::Goaway { last: self, code })?
            .encode(&mut wire)
            .map_err(Error::Encode)?;
        Ok(wire)
    }
}

pub trait Server {
    fn try_finish(&mut self, stream: stream::Key) -> Result<(), Error>;
}

impl Server for Connection<'_, ServerRole> {
    fn try_finish(&mut self, stream: stream::Key) -> Result<(), Error> {
        let fields = [
            headers::status(b"200"),
            headers::field(b"content-type", b"application/grpc+proto"),
            headers::field(b"grpc-status", b"0"),
        ];
        self.streams()
            .headers()
            .respond(stream.id(), &fields, Boundary::End)
            .map_err(Error::Protocol)
    }
}
