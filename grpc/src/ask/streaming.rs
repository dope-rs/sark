use crate::wire;
use dope_manifold::{conn, io};
use std::{marker, task};

/// the messages of a request as they come, one by one, by one reader: no layer takes the body before it
///
/// ```compile_fail,E0080
/// # use grpc::*;
/// const COUNT: grpc::Method<grpc::Streaming<u32>, u32> =
///     grpc::Method::new("/shop.Shop/Count");
///
/// #[derive(sark::Server)]
/// #[server(inputs = std::net::SocketAddr, h2c = *inputs)]
/// struct Shop;
///
/// #[sark::routes]
/// impl Shop {
///     #[sark::layer]
///     fn signed(body: sark::request::Body<'_>) -> sark::Result<()> {
///         Ok(())
///     }
///
///     #[rpc(COUNT)]
///     #[layer(Self::signed)]
///     async fn count(parts: grpc::Streaming<u32>) -> u32 {
///         0
///     }
/// }
/// # fn main() {}
/// ```
pub struct Streaming<T> {
    upload: fiber::Upload,
    call: crate::Call,
    pending: Option<wire::frame::Frame>,
    /// a message that is longer than what came at once
    bytes: conn::Kept,
    /// the place of the last one, which its page may still have
    loan: Option<conn::Loan>,
    item: marker::PhantomData<fn() -> T>,
}

impl<T: prost::Message + Default> Streaming<T> {
    pub(super) fn new(upload: fiber::Upload, call: crate::Call) -> Self {
        Self {
            upload,
            call,
            pending: None,
            bytes: conn::Kept::new(),
            loan: None,
            item: marker::PhantomData,
        }
    }

    pub fn message(&mut self) -> impl dope_fiber::Op<Output = Result<Option<T>, crate::Status>> {
        Read(self)
    }

    fn read(
        &mut self,
        frame: wire::frame::Frame,
        body: &[u8],
        seen: &io::Seen<'_, '_>,
    ) -> Result<Option<T>, crate::Status> {
        use crate::{Any, Reader as _};
        let text = frame.text(body)?;
        self.loan = None;
        if text.len() > crate::Call::SHORT {
            use sark::Refusal;
            let size = (crate::Call::WIDE * text.len()).min(u32::MAX as usize);
            self.loan = Some(seen.lend(size as u32).ok_or(Refusal::Busy)?);
        }
        Ok(Some(Any::read(&text)?))
    }
}

struct Read<'a, T>(&'a mut Streaming<T>);

impl<T: prost::Message + Default> dope_fiber::Op for Read<'_, T> {
    type Output = Result<Option<T>, crate::Status>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use dope_fiber::ask::part::Try as _;
        use std::{pin, task::ready};
        let stream = &mut *self.get_mut().0;
        let count = ready!(pin::pin!(stream.upload.chunk()).step(turn))?;
        let (seen, io) = (turn.seen, &mut turn.io);
        let frame = match stream.pending.take() {
            Some(frame) => frame,
            None if count == 0 => return task::Poll::Ready(Ok(None)),
            None => {
                let Some(head) = io.input.bytes().first_chunk() else {
                    if io.ended {
                        return task::Poll::Ready(Err(crate::Status::short()));
                    }
                    io.read();
                    return task::Poll::Pending;
                };
                let frame = wire::frame::Frame::read(head, &stream.call)?;
                io.input.take(crate::Call::HEAD);
                frame
            }
        };
        let left = frame.size - stream.bytes.len();
        if let Some(part) = io.input.take(left) {
            use std::mem::take;
            if stream.bytes.is_empty() {
                return task::Poll::Ready(stream.read(frame, part, seen));
            }
            stream.bytes.push(seen, &io.input, part);
            let whole = take(&mut stream.bytes);
            return task::Poll::Ready(stream.read(frame, whole.as_ref(), seen));
        }
        if io.ended {
            return task::Poll::Ready(Err(crate::Status::short()));
        }
        let held = io.input.bytes().len();
        let part = io.input.take(held).ok_or_else(crate::Status::short)?;
        if stream.bytes.is_empty() {
            stream.bytes = conn::Kept::new().until(frame.size);
        }
        stream.bytes.push(seen, &io.input, part);
        stream.pending = Some(frame);
        io.read();
        task::Poll::Pending
    }
}
