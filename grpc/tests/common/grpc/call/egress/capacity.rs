use std::{
    io::{self, Write},
    net::TcpStream,
};

use o3::alloc;
use sark_h2::frame::{Ack, controls};

#[derive(Debug)]
pub enum Error {
    Encode(alloc::Error),
    Io(io::Error),
    Settings,
}

pub fn try_window(socket: &mut TcpStream, value: u8) -> Result<(), Error> {
    let params = [0, 4, 0, 0, 0, value];
    let frame = controls::Settings::new(Ack::Required, &params).ok_or(Error::Settings)?;
    let mut wire = Vec::new();
    frame.encode(&mut wire).map_err(Error::Encode)?;
    socket.write_all(&wire).map_err(Error::Io)
}
