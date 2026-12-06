use std::{io, net};

use dope_test::harness::peer::{self, Stream};

mod conn;
mod error;
mod input;
mod request;
mod response;

pub use conn::Conn;
pub use error::Error;
pub use request::Request;
pub use response::Response;

#[derive(Debug)]
pub enum Run {
    Spawn(peer::Spawn),
    Finish(peer::Finish),
    Request(Error),
}

pub enum Reply<'a> {
    Wire(&'a [&'a str], &'a [u8]),
    Get(&'a [(&'a str, &'a [u8])], &'a [u8]),
}

impl Reply<'_> {
    pub fn body(headers: &str, body: &[u8], run: impl FnOnce(net::SocketAddr)) -> Result<(), Run> {
        let mut bytes = format!(
            "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        bytes.extend_from_slice(body);
        Reply::Wire(&[], &bytes).run(run)
    }

    pub fn run(self, run: impl FnOnce(net::SocketAddr)) -> Result<(), Run> {
        peer::AcceptScript::with(
            move |acceptor| match self {
                Self::Get(routes, fallback) => {
                    Conn::serve::<true, Error>(acceptor, |stream, request| {
                        if request.method() != "GET" || !request.body().is_empty() {
                            return Err(Error::Line {
                                actual: format!(
                                    "{} with {} body bytes",
                                    request.method(),
                                    request.body().len()
                                ),
                                expected: "GET with 0 body bytes".into(),
                            });
                        }
                        let bytes = routes
                            .iter()
                            .find_map(|&(path, bytes)| (request.target() == path).then_some(bytes))
                            .unwrap_or(fallback);
                        stream.write_all(bytes).map_err(Error::Io)
                    })
                }
                Self::Wire(paths, bytes) => {
                    Conn::serve::<false, Error>(acceptor, |stream, request| {
                        if !paths.is_empty() && !paths.contains(&request.target()) {
                            return Err(Error::Line {
                                actual: request.target().to_owned(),
                                expected: paths.join(" | "),
                            });
                        }
                        stream.write_all(bytes).map_err(Error::Io)
                    })
                }
            },
            |server| {
                run(server.addr());
                server.stop()
            },
        )
        .map_err(Run::Spawn)?
        .map_err(Run::Finish)?
        .map_err(Run::Request)
    }

    pub fn counted(mut replies: &[&[u8]], run: impl FnOnce(net::SocketAddr)) -> Result<usize, Run> {
        peer::AcceptScript::with(
            move |acceptor| {
                let mut count = 0;
                while !replies.is_empty() {
                    let accepted = acceptor.accept()?;
                    let mut conn = Conn::new(&accepted);
                    count += 1;
                    while let Some((reply, rest)) = replies.split_first() {
                        if conn.try_request()?.is_none() {
                            break;
                        }
                        conn.write_all(reply)?;
                        replies = rest;
                    }
                }
                Ok(count)
            },
            |server| {
                run(server.addr());
                server.finish()
            },
        )
        .map_err(Run::Spawn)?
        .map_err(Run::Finish)?
        .map_err(Run::Request)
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
