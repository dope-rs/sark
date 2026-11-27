//! Pull-based server and bidirectional response production.

use core::{mem, task};

use sark_h2::stream::Id;

use crate::{
    metadata,
    protocol::request,
    server::service::{
        self,
        handler,
        timers,
    },
};

pub struct Response<I> {
    pub metadata: metadata::Metadata,
    pub messages: I,
    pub trailers: metadata::Metadata,
    pub status: crate::Status,
}

impl<I> Response<I> {
    pub fn new(messages: I) -> Self {
        Self {
            metadata: metadata::Metadata::new(),
            messages,
            trailers: metadata::Metadata::new(),
            status: crate::Status::ok(),
        }
    }
}

/// Pull-based response source with a statically selected timer policy.
pub trait Stream {
    type Response;
    type Timer: timers::Policy;

    fn poll(
        &mut self,
        output: &mut timers::Output<'_, '_, '_, Self::Timer>,
    ) -> Poll<Self::Response>;
}

impl<I: Iterator> Stream for I {
    type Response = I::Item;
    type Timer = timers::Off;

    fn poll(&mut self, _: &mut timers::Output<'_, '_, '_, Self::Timer>) -> Poll<Self::Response> {
        match self.next() {
            Some(message) => Poll::Message(message),
            None => Poll::Complete,
        }
    }
}

#[derive(Clone)]
pub struct BidiRequest<'a> {
    pub stream_id: Id,
    pub head: &'a request::Head,
}

pub enum Poll<T> {
    Message(T),
    Pending,
    Complete,
}

pub trait Bidi<D: crate::Codec>: Stream {
    fn message<'a, 'd: 'a>(&mut self, message: D::Decode<'a, 'd>);

    /// Consumes the client's trailer block, the final input on this stream.
    fn trailers(&mut self, trailers: metadata::Decoded);
}

pub struct Producer<S: Stream> {
    pub source: S,
    pending: Option<S::Response>,
    trailers: metadata::Metadata,
    status: Option<crate::Status>,
}

impl<S: Stream> Producer<S> {
    pub fn new(source: S, trailers: metadata::Metadata, status: crate::Status) -> Self {
        Self {
            source,
            pending: None,
            trailers,
            status: Some(status),
        }
    }

    pub fn turn<C>(
        &mut self,
        codec: &mut C,
        output: &mut timers::Output<'_, '_, '_, S::Timer>,
        reply: &mut service::Response<'_>,
    ) -> handler::OutputState
    where
        C: crate::Codec<Encode = S::Response>,
    {
        let message = match self.pending.as_ref() {
            Some(message) => message,
            None => {
                match reply.poll_ready() {
                    Ok(task::Poll::Ready(())) => {}
                    Ok(task::Poll::Pending) => return handler::OutputState::Blocked,
                    Err(status) => {
                        reply.finish_with(status);
                        return handler::OutputState::Complete;
                    }
                }
                let message = match Stream::poll(&mut self.source, output) {
                    Poll::Message(message) => message,
                    Poll::Pending => return handler::OutputState::Pending,
                    Poll::Complete => {
                        *reply.trailers_mut() = mem::take(&mut self.trailers);
                        let status = match self.status.take() {
                            Some(status) => status,
                            None => crate::Status::ok(),
                        };
                        reply.finish_with(status);
                        return handler::OutputState::Complete;
                    }
                };
                self.pending.insert(message)
            }
        };
        match reply.try_encode(codec, message) {
            Ok(task::Poll::Ready(())) => {
                self.pending.take();
                handler::OutputState::Produced
            }
            Ok(task::Poll::Pending) => handler::OutputState::Blocked,
            Err(status) => {
                self.pending.take();
                reply.finish_with(status);
                handler::OutputState::Complete
            }
        }
    }
}
