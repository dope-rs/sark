use crate::wire;
use std::{marker, task};

/// the messages of a request as they come, one by one
pub struct Streaming<T> {
    upload: sark_fiber::Upload,
    call: crate::Call,
    pending: Option<wire::frame::Frame>,
    bytes: Vec<u8>,
    item: marker::PhantomData<fn() -> T>,
}

impl<T: prost::Message + Default> Streaming<T> {
    pub(super) fn new(upload: sark_fiber::Upload, call: crate::Call) -> Self {
        Self {
            upload,
            call,
            pending: None,
            bytes: Vec::new(),
            item: marker::PhantomData,
        }
    }

    pub fn message(&mut self) -> impl dope_fiber::Op<Output = Result<Option<T>, crate::Status>> {
        Read(self)
    }

    #[dope_fiber::body]
    pub async fn unary(mut self, fiber: &mut dope_fiber::Frame) -> Result<T, crate::Status> {
        let value = self.message().await?.ok_or_else(crate::Status::short)?;
        if self.upload.chunk().await?.is_some() {
            return Err(crate::Status::extra());
        }
        Ok(value)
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
        let io = &mut turn.io;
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
            use crate::Any;
            let result = if stream.bytes.is_empty() {
                frame.decode::<T, Any>(part)
            } else {
                stream.bytes.extend_from_slice(part);
                let result = frame.decode::<T, Any>(&stream.bytes);
                stream.bytes.clear();
                result
            };
            return task::Poll::Ready(result.map(Some));
        }
        if io.ended {
            return task::Poll::Ready(Err(crate::Status::short()));
        }
        let held = io.input.bytes().len();
        stream
            .bytes
            .extend_from_slice(io.input.take(held).ok_or_else(crate::Status::short)?);
        stream.pending = Some(frame);
        io.read();
        task::Poll::Pending
    }
}
