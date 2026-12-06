use std::net::Shutdown;

use dope_test::harness::{
    GUARD,
    peer::{self, Stream, TcpAcceptor},
};
use sark_client::protocol::codec::output;

use crate::common::client::{
    pool,
    response::framing,
    runtime::{
        calls,
        peer::{Error, Request, Socket, input},
    },
};

/// One accepted HTTP connection with owned request framing state.
pub struct Conn<S> {
    stream: S,
    input: input::Input,
    frame: Option<input::Frame>,
}

impl<S: Socket> Conn<S> {
    pub const fn new(stream: S) -> Self {
        Self {
            stream,
            input: input::Input::new(),
            frame: None,
        }
    }

    /// Reads the next fully framed request.
    pub fn try_request(&mut self) -> Result<Option<Request<'_>>, Error<S::Error>> {
        self.discard();
        let Some(frame) = self.input.next(&mut self.stream)? else {
            return Ok(None);
        };
        self.frame = Some(frame);
        self.input.request(frame).map(Some)
    }

    /// Attempts one immediate raw read after the current request.
    pub fn try_read(&mut self, output: &mut [u8]) -> Result<Option<usize>, S::Error> {
        self.discard();
        let copied = self.input.copy_into(output);
        if copied != 0 || output.is_empty() {
            return Ok(Some(copied));
        }
        self.stream.try_read(output)
    }

    pub fn try_fill(&mut self) -> Result<(), Error<S::Error>> {
        for _ in 0..pool::SATURATION_INFLIGHT {
            self.try_request()?
                .ok_or(Error::UnexpectedEof)?
                .try_line()?;
        }
        Ok(())
    }

    pub fn try_probe(&mut self) -> Result<bool, Error<S::Error>> {
        match self.try_read(&mut [0])? {
            Some(0) => Err(Error::UnexpectedEof),
            Some(_) => Ok(true),
            None => Ok(false),
        }
    }

    pub fn try_release(&mut self) -> Result<(), Error<S::Error>> {
        for _ in 0..pool::SATURATION_INFLIGHT {
            self.write_all(pool::SATURATION_RESPONSE)?;
        }
        Ok(())
    }

    /// Sends a chunked response followed by an empty pipelined response.
    pub fn pipeline(&mut self) -> Result<(), Error<S::Error>> {
        for _ in 0..2 {
            if self.try_request()?.is_none() {
                return Err(Error::UnexpectedEof);
            }
        }
        let wire = framing::chunks(
            framing::PERSISTENT,
            output::DATA_LIMIT,
            &[b'x'; calls::CHUNKS],
            b"\r\nHTTP/1.1 204 No Content\r\n\r\n",
        );
        self.write_all(&wire).map_err(Into::into)
    }

    fn discard(&mut self) {
        if let Some(frame) = self.frame.take() {
            self.input.consume(frame);
        }
    }

    pub fn read(&mut self, output: &mut [u8]) -> Result<usize, S::Error> {
        self.discard();
        let copied = self.input.copy_into(output);
        if copied != 0 || output.is_empty() {
            return Ok(copied);
        }
        self.stream.read(output)
    }

    pub fn closed(&mut self) -> Result<(), Error<S::Error>> {
        let mut byte = [0];
        if self.read(&mut byte)? != 0 {
            return Err(Error::Submitted(byte[0]));
        }
        Ok(())
    }

    pub fn write_all(&mut self, input: &[u8]) -> Result<(), S::Error> {
        self.discard();
        self.stream.write_all(input)
    }
}

impl Conn<&Stream<'_>> {
    pub fn serve<const KEEP: bool, E>(
        acceptor: &mut TcpAcceptor<'_>,
        mut exchange: impl FnMut(&Stream<'_>, Request<'_>) -> Result<(), E>,
    ) -> Result<(), Error>
    where
        Error: From<E>,
    {
        loop {
            let accepted = match acceptor.accept() {
                Ok(value) => value,
                Err(peer::Error::Cancelled) => return Ok(()),
                Err(cause) => return Err(Error::Io(cause)),
            };
            let mut input = input::Input::new();
            loop {
                let frame = match input.next(&mut &accepted) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(Error::Io(peer::Error::Cancelled)) if input.is_empty() => break,
                    Err(cause) => return Err(cause),
                };
                exchange(&accepted, input.request::<peer::Error>(frame)?)?;
                if !KEEP {
                    break;
                }
                input.consume(frame);
            }
        }
    }

    pub fn empty(acceptor: &mut TcpAcceptor<'_>) -> Result<(), Error> {
        while let Some(accepted) = acceptor.try_accept()? {
            accepted.read_wait(Some(GUARD))?;
            Conn::new(&accepted).closed()?;
        }
        Ok(())
    }

    pub fn shutdown(stream: &Stream<'_>) -> Result<(), peer::Error> {
        match stream.shutdown(Shutdown::Both) {
            Err(peer::Error::Syscall(error)) if error.is_not_conn() => Ok(()),
            result => result,
        }
    }
}
