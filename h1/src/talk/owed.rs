use crate::talk;
use dope_manifold::io;
use o3::data::bytes;
use sark::reply;
use std::ops;

/// what is still to do when the page of a message is done
pub enum Owed {
    /// a text goes out, and behind it a file of so many bytes
    Sends(bytes::Rest<reply::Load>, crate::After, Option<u64>),
    File(crate::After, u64),
    /// its body goes back out of the window
    Echoes(crate::After),
    /// a body that nobody reads, at most so many bytes of it
    Skips(crate::Body, usize),
    Close,
}

impl Owed {
    /// as far as it goes: what it waits for, or else the file that is left to send
    pub(crate) fn turn<'d, I>(
        &mut self,
        wire: &mut I,
        is_dry: bool,
    ) -> ops::ControlFlow<io::Step, Option<talk::Flow>>
    where
        I: io::Io<'d, Peer = (), Load = reply::Load>,
    {
        loop {
            let next = match self {
                Self::Sends(rest, after, file) => match wire.carry((), rest) {
                    Ok(()) => after.next(*file),
                    Err(stall) => return ops::ControlFlow::Break(io::Step::Again(stall.why())),
                },
                Self::File(after, size) => {
                    return ops::ControlFlow::Continue(Some(talk::Flow::rest(*after, *size)));
                }
                Self::Echoes(after) => {
                    while let crate::Body::Length(left) = after.left {
                        match wire.echo((), left.get() as usize) {
                            Ok(count) => {
                                after.left = crate::Body::sized(left.get() - count as u64);
                            }
                            Err(stall) => {
                                return ops::ControlFlow::Break(io::Step::Again(stall.why()));
                            }
                        }
                    }
                    after.next(None)
                }
                Self::Skips(body, spare) => {
                    let mut input = wire.input();
                    match body.read(input.bytes()) {
                        Ok((_, 0)) if !is_dry => {
                            return ops::ControlFlow::Break(io::Step::Read);
                        }
                        Ok((_, used)) if used != 0 && used <= *spare => {
                            input.take(used);
                            *spare -= used;
                            if body.has_body() {
                                continue;
                            }
                            None
                        }
                        _ => return ops::ControlFlow::Break(io::Step::Close),
                    }
                }
                Self::Close => return ops::ControlFlow::Break(io::Step::Close),
            };
            let Some(next) = next else {
                return ops::ControlFlow::Continue(None);
            };
            *self = next;
        }
    }
}
