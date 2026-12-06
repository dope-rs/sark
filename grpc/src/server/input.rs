use crate::message;
use o3::{
    alloc,
    depot::{capacity::Count, queue::pool},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::conn::event;

pub(in crate::server) struct Store<'d> {
    pub(in crate::server) data: pool::Lanes<event::raw::DataPayload<'d>>,
    pub(in crate::server) messages: pool::Lanes<message::Frame<'d>>,
    pub(in crate::server) used: usize,
}

impl Store<'_> {
    pub(in crate::server) fn try_new(
        calls: Count,
        chunks: Count,
        messages: Count,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            data: pool::Lanes::try_new(pool::Plan::from_counts(chunks, calls))?,
            messages: pool::Lanes::try_new(pool::Plan::from_counts(messages, calls))?,
            used: 0,
        })
    }

    pub(in crate::server) fn is_empty(&self) -> bool {
        self.data.available() == self.data.capacity()
            && self.messages.available() == self.messages.capacity()
            && self.used == 0
    }
}

pub struct Input<'d, T = ()> {
    pub(in crate::server) deframer: message::Deframer<'d>,
    pub(in crate::server) charge: usize,
    pub(in crate::server) boundary: Boundary,
    pub trailers: T,
}

pub enum Turn {
    Idle,
    Pending,
    Complete,
}
