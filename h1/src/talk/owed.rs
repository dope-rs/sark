use crate::talk;
use dope_manifold::io;
use o3::data::bytes;
use sark::reply;
use std::ops;

/// what is still to do when the page of a message is done
pub enum Owed {
    /// a text goes out, and behind it a file of so many bytes
    Sends(bytes::Rest<reply::Owed>, crate::After, Option<u64>),
    File(crate::After, u64),
    /// its body goes back out of the window
    Echoes(crate::After),
    /// nothing of its answer is out, for there was no place for it: another goes out in its stead
    Busy(crate::After),
    /// a body that nobody reads, at most so many bytes of it
    Skips(crate::Body, usize),
    Close,
}

impl Owed {
    /// as far as it goes: what it waits for, or else the file that is left to send
    pub(crate) fn turn<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        ink: &mut reply::Ink,
        wire: &mut io::Io<'w, '_, O>,
        is_dry: bool,
    ) -> ops::ControlFlow<io::Step, Option<talk::Flow>> {
        loop {
            use dope_manifold::io::Text;
            let next = match self {
                Self::Sends(rest, after, file) => match wire.out.send(Text::Load(rest)) {
                    Ok(()) => after.next(*file),
                    Err(step) => return ops::ControlFlow::Break(step),
                },
                Self::File(after, size) => {
                    return ops::ControlFlow::Continue(Some(talk::Flow::rest(*after, *size)));
                }
                Self::Echoes(after) => {
                    if let crate::Body::Length(left) = after.left {
                        let mut left = left.get() as usize;
                        let sent = wire.out.send(Text::Came(&mut wire.input, &mut left));
                        after.left = crate::Body::sized(left as u64);
                        if let Err(step) = sent {
                            return ops::ControlFlow::Break(step);
                        }
                    }
                    after.next(None)
                }
                Self::Busy(after) => {
                    use sark::{
                        Refusal, Response as _,
                        reply::{Out, Sent},
                    };
                    let pen = after.pen(ink, &wire.seen);
                    let sent = Refusal::Busy.send(Out::new(pen, wire.out.space()));
                    if matches!(sent, Sent::Busy) {
                        return ops::ControlFlow::Break(io::Step::Close);
                    }
                    after.follow(sent)
                }
                Self::Skips(body, spare) => match body.read(wire.input.bytes()) {
                    Ok((_, 0)) if !is_dry => {
                        return ops::ControlFlow::Break(io::Step::Read);
                    }
                    Ok((_, used)) if used != 0 && used <= *spare => {
                        wire.input.take(used);
                        *spare -= used;
                        if body.has_body() {
                            continue;
                        }
                        None
                    }
                    _ => return ops::ControlFlow::Break(io::Step::Close),
                },
                Self::Close => return ops::ControlFlow::Break(io::Step::Close),
            };
            let Some(next) = next else {
                return ops::ControlFlow::Continue(None);
            };
            *self = next;
        }
    }
}
