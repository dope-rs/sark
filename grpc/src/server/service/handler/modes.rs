use std::{iter, mem};

use sark_h2::stream::Id;

use crate::{
    metadata,
    protocol::request,
    server::service::{self, messages},
};

pub struct Request<T> {
    pub stream_id: Id,
    pub head: request::Head,
    pub body: T,
    pub trailers: metadata::Decoded,
}

pub struct Response<T> {
    pub metadata: metadata::Metadata,
    pub message: Option<T>,
    pub trailers: metadata::Metadata,
    pub status: crate::Status,
}

impl<T> Response<T> {
    pub fn new(message: T) -> Self {
        Self {
            metadata: metadata::Metadata::new(),
            message: Some(message),
            trailers: metadata::Metadata::new(),
            status: crate::Status::ok(),
        }
    }

    pub fn empty(status: crate::Status) -> Self {
        Self {
            metadata: metadata::Metadata::new(),
            message: None,
            trailers: metadata::Metadata::new(),
            status,
        }
    }

    pub fn apply<C: crate::Codec<Encode = T>>(
        &mut self,
        codec: &mut C,
        response: &mut service::Response<'_>,
    ) {
        *response.metadata_mut() = mem::take(&mut self.metadata);
        *response.trailers_mut() = mem::take(&mut self.trailers);
        let status = mem::replace(&mut self.status, crate::Status::ok());
        match self.message.as_ref() {
            Some(message) => {
                response.finish_with(status);
                response.push_encoded(codec, message);
            }
            None => response.finish_empty(status),
        }
    }
}

/// Decoded-on-consumption view over a bounded retained request chain.
pub struct Messages<'frames, 'codec, 'd, D: crate::Codec> {
    frames: messages::Iter<'frames, 'd>,
    codec: &'codec mut D,
}

impl<'frames, 'codec, 'd, D: crate::Codec> Messages<'frames, 'codec, 'd, D> {
    pub fn new(messages: messages::Messages<'frames, 'd>, codec: &'codec mut D) -> Self {
        Self {
            frames: messages.into_iter(),
            codec,
        }
    }
}

impl<'frames, 'd: 'frames, D: crate::Codec> Iterator for Messages<'frames, '_, 'd, D> {
    type Item = Result<D::Decode<'frames, 'd>, crate::Status>;

    fn next(&mut self) -> Option<Self::Item> {
        self.frames
            .next()
            .map(|frame| crate::Codec::decode(self.codec, frame))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.frames.size_hint()
    }
}

impl<'a, 'd: 'a, D: crate::Codec> iter::FusedIterator for Messages<'a, '_, 'd, D> {}
