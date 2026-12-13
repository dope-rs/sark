use std::mem;

use dope::core::Errno;
use dope::core::driver::schedule::ready::wake::table;
use dope::manifold::client::conn::open;
use dope::manifold::client::{close, conn};
use dope::manifold::network::conn::egress::reserve::exact;
use o3::{
    buffer::{hold, write::consume::scope},
    depot::{arena::linked::fifo, queue::resident},
};
use sark_core::manifold::client::io;

use crate::client::session;

#[derive(Debug)]
pub enum Error {
    Input(scope::Error),
    Retention(hold::Error),
    NotConnected,
    Exhausted(open::Exhaustion),
    StaleCapability,
    Change(resident::Refusal),
    Cancel(fifo::Conflict),
    Completion(table::Error),
    Sender(resident::Reject),
    Disconnected(close::Reason),
    Transport(Errno),
    Transmit(conn::Transmit),
    Protocol(crate::Status),
    Create(session::Create),
    Prepare(io::Error),
    Payload(io::Failure),
    Reserve(exact::Failure),
}

const _: () = {
    assert!(mem::size_of::<Option<Error>>() == mem::size_of::<Error>());
    assert!(mem::size_of::<Result<(), Error>>() == mem::size_of::<Error>());
    assert!(mem::size_of::<Error>() <= mem::size_of::<(crate::Status, u8)>());
};

impl From<crate::Status> for Error {
    fn from(status: crate::Status) -> Self {
        Self::Protocol(status)
    }
}
