use std::{io, net};

use dope_test::harness::{
    GUARD,
    peer::{self, Stream, TcpAcceptor},
};

mod conn;
mod error;
mod input;
mod request;
mod response;

pub use conn::Conn;
pub use error::Error;
pub use request::Request;
pub use response::Response;

pub fn with_body(headers: &str, body: &[u8], run: impl FnOnce(net::SocketAddr)) {
    let mut wire = format!(
        "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    )
    .into_bytes();
    wire.extend_from_slice(body);
    with_wire(&[], &wire, run);
}

pub fn with_wire(paths: &[&str], wire: &[u8], run: impl FnOnce(net::SocketAddr)) {
    peer::AcceptScript::with(
        |acceptor| {
            serve_each(acceptor, |stream, request| {
                if !paths.is_empty() {
                    let target = request.target();
                    assert!(paths.contains(&target), "{target}");
                }
                stream.write_all(wire)
            })
        },
        |server| {
            run(server.addr());
            server.stop().expect("peer thread").expect("response peer");
        },
    )
    .expect("spawn response peer");
}

pub(crate) type Route<'a> = (&'a str, &'a [u8]);

pub fn with_get(routes: &[Route<'_>], fallback: &[u8], run: impl FnOnce(net::SocketAddr)) {
    peer::AcceptScript::with(
        |acceptor| {
            serve(acceptor, |request| {
                assert_eq!(request.method(), "GET");
                assert!(request.body().is_empty());
                let target = request.target();
                routes
                    .iter()
                    .find_map(|&(path, wire)| (target == path).then_some(wire))
                    .unwrap_or(fallback)
            })
        },
        |server| {
            run(server.addr());
            server.stop().expect("peer thread").expect("response peer");
        },
    )
    .expect("spawn response peer");
}

pub fn serve<B: AsRef<[u8]>>(
    acceptor: &mut TcpAcceptor<'_>,
    mut reply: impl for<'a> FnMut(Request<'a>) -> B,
) -> Result<(), Error> {
    while let Some(accepted) = accept(acceptor)? {
        let stream = &accepted;
        let mut input = input::Input::new();
        while let Some(frame) = next(&mut input, stream)? {
            let output = reply(input.request(frame)?);
            input.consume(frame);
            stream.write_all(output.as_ref()).map_err(Error::Io)?;
        }
    }
    Ok(())
}

/// Serves one framed exchange on each accepted connection.
pub fn serve_each(
    acceptor: &mut TcpAcceptor<'_>,
    mut run: impl for<'a> FnMut(&mut &Stream<'_>, Request<'a>) -> Result<(), peer::Error>,
) -> Result<(), Error> {
    while let Some(accepted) = accept(acceptor)? {
        let mut stream = &accepted;
        let mut input = input::Input::new();
        if let Some(frame) = next(&mut input, stream)? {
            run(&mut stream, input.request(frame)?).map_err(Error::Io)?;
        }
    }
    Ok(())
}

pub fn counted(mut replies: &[&[u8]], run: impl FnOnce(net::SocketAddr)) -> usize {
    peer::AcceptScript::with(
        move |acceptor| {
            let mut count = 0;
            while !replies.is_empty() {
                let accepted = acceptor.accept().map_err(Error::Io)?;
                let mut conn = Conn::new(&accepted);
                count += 1;
                while let Some((reply, rest)) = replies.split_first() {
                    if conn.try_request()?.is_none() {
                        break;
                    }
                    conn.write_all(reply).map_err(Error::Io)?;
                    replies = rest;
                }
            }
            Ok::<_, Error>(count)
        },
        |server| {
            run(server.addr());
            server.finish().expect("peer thread").expect("pool peer")
        },
    )
    .expect("spawn pool peer")
}

/// After client teardown, checks every queued connection for submitted bytes.
pub fn empty(acceptor: &mut TcpAcceptor<'_>) -> Result<(), Error> {
    while let Some(accepted) = acceptor.try_accept().map_err(Error::Io)? {
        accepted.read_wait(Some(GUARD)).map_err(Error::Io)?;
        closed(&mut Conn::new(&accepted))?;
    }
    Ok(())
}

/// Checks an accepted connection, including any retained framing bytes, for EOF.
pub fn closed<S: Socket>(stream: &mut Conn<S>) -> Result<(), Error<S::Error>> {
    let mut byte = [0];
    if stream.read(&mut byte).map_err(Error::Io)? != 0 {
        return Err(Error::Submitted(byte[0]));
    }
    Ok(())
}

/// Closes a peer socket, accepting an already retired connection.
pub fn try_shutdown(stream: &Stream<'_>) -> Result<(), peer::Error> {
    match stream.shutdown(net::Shutdown::Both) {
        Ok(()) => Ok(()),
        Err(peer::Error::Syscall(error)) if error.is_not_conn() => Ok(()),
        Err(error) => Err(error),
    }
}

pub trait Socket {
    type Error;

    fn read(&mut self, output: &mut [u8]) -> Result<usize, Self::Error>;
    fn write_all(&mut self, input: &[u8]) -> Result<(), Self::Error>;
    fn try_read(&mut self, output: &mut [u8]) -> Result<Option<usize>, Self::Error>;
}

impl Socket for &Stream<'_> {
    type Error = peer::Error;

    fn read(&mut self, output: &mut [u8]) -> Result<usize, Self::Error> {
        Stream::read(self, output)
    }

    fn write_all(&mut self, input: &[u8]) -> Result<(), Self::Error> {
        Stream::write_all(self, input)
    }

    fn try_read(&mut self, output: &mut [u8]) -> Result<Option<usize>, Self::Error> {
        self.nonblock(true);
        let outcome = Stream::read(self, output);
        self.nonblock(false);
        match outcome {
            Err(peer::Error::Syscall(error)) if error.is_block() => Ok(None),
            result => result.map(Some),
        }
    }
}

impl Socket for &net::TcpStream {
    type Error = io::Error;

    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        io::Read::read(self, output)
    }

    fn write_all(&mut self, input: &[u8]) -> io::Result<()> {
        io::Write::write_all(self, input)
    }

    fn try_read(&mut self, output: &mut [u8]) -> io::Result<Option<usize>> {
        self.set_nonblocking(true)?;
        let result = io::Read::read(self, output);
        self.set_nonblocking(false)?;
        match result {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
            result => result.map(Some),
        }
    }
}

fn next(input: &mut input::Input, mut stream: &Stream<'_>) -> Result<Option<input::Frame>, Error> {
    match input.next(&mut stream) {
        Err(Error::Io(peer::Error::Cancelled)) if input.is_empty() => Ok(None),
        result => result,
    }
}

/// Accept cancellation is terminal only before a socket has been acquired.
fn accept<'a>(acceptor: &mut TcpAcceptor<'a>) -> Result<Option<Stream<'a>>, Error> {
    match acceptor.accept() {
        Ok(value) => Ok(Some(value)),
        Err(peer::Error::Cancelled) => Ok(None),
        Err(error) => Err(Error::Io(error)),
    }
}
