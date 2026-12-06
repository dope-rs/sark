use dope_quic::wire::{stream::Id, varint};
use sark_core::manifold::stream::Boundary;
use sark_h3::{
    conn,
    conn::{
        event::{Event, Rejection, Role},
        io::{Receive, Send, Step},
        options,
        output::Content,
    },
};
use sark_http::field::metadata::block;
use sark_http::field::metadata::section::rules;

use crate::common::{conn::next_event, message::promise::Authority};

pub const UNCLASSIFIED: [&[u8]; 2] = [&[], &[0x40]];
pub const RESPONSES: [&[u8]; 3] = [b"103", b"100", b"200"];

#[derive(Debug)]
pub enum Error {
    Config(options::Error),
    Connection(conn::Error),
    Id(varint::Error),
    Control,
}

pub trait Stream {
    fn malformed(&mut self, id: Id) -> Result<bool, conn::Error>;
    fn allow_push(&mut self, role: Role, maximum: u64) -> Result<(), Error>;
    fn promise(&mut self, id: u64) -> Result<(), conn::Error>;
}
impl<P: rules::Policy, A: rules::Push, H: block::Initial> Stream for conn::Connection<'_, P, A, H> {
    fn malformed(&mut self, id: Id) -> Result<bool, conn::Error> {
        Ok(
            matches!(next_event(self)?, Some(Event::Rejected { stream_id, error: Rejection::Malformed { kind: conn::Kind::Request } }) if stream_id == id.into()),
        )
    }

    fn allow_push(&mut self, role: Role, maximum: u64) -> Result<(), Error> {
        let control = Id::try_from(2).map_err(Error::Id)?;
        match role {
            Role::Client => {
                self.control().open(control).map_err(Error::Connection)?;
                let _ = self.events().poll_write().map_err(Error::Connection)?;
                Send::new(self)
                    .max_push(maximum)
                    .map_err(Error::Connection)?;
                let _ = self.events().poll_write().map_err(Error::Connection)?;
            }
            Role::Server => {
                let mut peer =
                    conn::Connection::<_, _, block::Response>::new().map_err(Error::Config)?;
                peer.control().open(control).map_err(Error::Connection)?;
                Send::new(&mut peer)
                    .max_push(maximum)
                    .map_err(Error::Connection)?;
                if self.settings().peer().is_some() {
                    let _ = peer.events().poll_write().map_err(Error::Connection)?;
                }
                while let Some(write) = peer.events().poll_write().map_err(Error::Connection)? {
                    let Content::Wire {
                        prefix,
                        payload: None,
                    } = &write.content
                    else {
                        return Err(Error::Control);
                    };
                    Receive::new(self)
                        .append(write.stream_id(), prefix.as_ref(), Boundary::More)
                        .map_err(Error::Connection)?;
                }
                while let Step::Item(_) | Step::More =
                    self.events().poll_token().map_err(Error::Connection)?
                {}
            }
        }
        Ok(())
    }
    fn promise(&mut self, id: u64) -> Result<(), conn::Error> {
        Send::new(self).promise(Id::ZERO, id, Authority)?;
        Ok(())
    }
}
