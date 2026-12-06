use o3::buffer::write::{Sink as _, consume, consume::Consume};

use crate::{
    inbound,
    server::{
        self,
        app::{Sink, opening},
        output::Output,
        sources,
    },
};

pub(in crate::server) struct Frames<'a, H> {
    user: &'a H,
    limit: usize,
}

impl<'a, H: Sink> Frames<'a, H> {
    pub(in crate::server) const fn new(user: &'a H, limit: usize) -> Self {
        Self { user, limit }
    }

    pub(in crate::server) fn append<P>(&self, state: &mut server::ConnState<P>, chunk: &[u8]) {
        let buffered = state.acc.remaining();
        if let Err(error) = consume::Error::check(chunk.len(), server::WS_MAX_ACC - buffered) {
            if matches!(
                state.phase,
                server::Phase::Handshake | server::Phase::Opening
            ) {
                self.user.failed(opening::too_large(buffered + chunk.len()));
                state.phase = server::Phase::Closed;
            } else {
                state.phase = server::Phase::MessageTooBig;
                state.acc.clear();
                self.user.failed(server::Error::Capacity(error));
            }
            return;
        }
        if let Err(error) = state.acc.write_slice(chunk) {
            self.user.failed(server::Error::Allocate(error));
            state.phase = server::Phase::Closed;
        }
    }

    pub(in crate::server) fn pump<P>(
        &self,
        state: &mut server::ConnState<P>,
        out: &mut Output<'_>,
    ) {
        match state.phase {
            server::Phase::Active => self.drive(state, out),
            server::Phase::Rejected(code) if out.response.close_code(code as u16).is_ok() => {
                state.phase = server::Phase::Closed;
            }
            _ => {}
        }
        if state.phase == server::Phase::MessageTooBig {
            if let Err(error) = out.response.close_code(1009) {
                self.user.failed(server::Error::Capacity(error));
            }
            state.phase = server::Phase::Closed;
        }
    }

    pub(in crate::server) fn drive<P>(
        &self,
        state: &mut server::ConnState<P>,
        out: &mut Output<'_>,
    ) {
        let bytes = match state.acc.try_as_mut() {
            Ok(bytes) => bytes,
            Err(error) => {
                self.user.failed(server::Error::Allocate(error));
                state.phase = server::Phase::Closed;
                return;
            }
        };
        let before = bytes.len();
        let (phase, left) = self.drive_source(bytes, &mut (), &mut state.inbound, out);
        state.acc.consume_max(before - left);
        if phase != server::Phase::Active {
            state.phase = phase;
        }
    }

    pub(in crate::server) fn chunk<P>(
        &self,
        temp: &mut Vec<u8>,
        state: &mut server::ConnState<P>,
        chunk: &[u8],
        out: &mut Output<'_>,
    ) -> server::Phase {
        let (phase, tail) = self.drive_source(chunk, temp, &mut state.inbound, out);
        state.acc.clear();
        if phase == server::Phase::Active
            && let Err(error) = state.acc.write_slice(tail)
        {
            self.user.failed(server::Error::Allocate(error));
            return server::Phase::Closed;
        }
        phase
    }

    /// Discards terminal input without allocating after its cause has been retained.
    fn drive_source<S: sources::Frame>(
        &self,
        mut src: S,
        scratch: &mut S::Scratch,
        input: &mut inbound::Inbound<inbound::ClientPeer>,
        out: &mut Output<'_>,
    ) -> (server::Phase, S::Tail) {
        let phase = loop {
            let tail = src.tail();
            if out.body.is_some() {
                return (server::Phase::Active, tail);
            }
            match src.read(input, self.limit, scratch, self, out) {
                Ok(Some((sources::Mask::Commit(server::Phase::Active), next))) => src = next,
                Ok(Some((sources::Mask::Commit(next), _))) => break next,
                Ok(Some((sources::Mask::Restore, _))) | Ok(None) => {
                    return (server::Phase::Active, tail);
                }
                Err(server::Error::Frame(error)) => {
                    break self.reject_frame(&mut out.response, error);
                }
                Err(error) => {
                    self.user.failed(error);
                    break server::Phase::Closed;
                }
            }
        };
        (phase, S::EMPTY)
    }

    fn reject_frame(&self, out: &mut server::Response<'_>, error: inbound::Fault) -> server::Phase {
        let code = error.code();
        let result = out.close_code(code as u16);
        self.user.failed(server::Error::Frame(error));
        if result.is_ok() {
            server::Phase::Closed
        } else {
            server::Phase::Rejected(code)
        }
    }

    pub(in crate::server) fn consume(
        &self,
        frame: inbound::Admission<'_, inbound::ClientPeer>,
        payload: &[u8],
        out: &mut Output<'_>,
    ) -> Result<sources::Mask, server::Error> {
        Ok(
            match frame.prepare(payload).map_err(server::Error::Frame)? {
                inbound::Prepared::Message(message) => {
                    let result = match self.user.capacity(message.len()) {
                        Ok(capacity) => out.try_message(capacity, message, self.user),
                        Err(error) => Err(error),
                    };
                    match result {
                        Ok(Some(next)) => sources::Mask::Commit(next),
                        Ok(None) => sources::Mask::Restore,
                        Err(error) => {
                            self.user.failed(error);
                            sources::Mask::Commit(server::Phase::Closed)
                        }
                    }
                }
                inbound::Prepared::Fragment(fragment) => {
                    fragment.commit();
                    sources::Mask::Commit(server::Phase::Active)
                }
                inbound::Prepared::Pong(pong) => {
                    pong.commit();
                    sources::Mask::Commit(server::Phase::Active)
                }
                inbound::Prepared::Required(need) => {
                    let next = match out.response.try_reply(need) {
                        Ok(inbound::Event::Close(_)) => server::Phase::Closed,
                        Ok(inbound::Event::Ping(_)) => server::Phase::Active,
                        Err(_) => return Ok(sources::Mask::Restore),
                    };
                    sources::Mask::Commit(next)
                }
            },
        )
    }
}
