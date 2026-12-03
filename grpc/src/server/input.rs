use crate::message;
use o3::{
    alloc,
    depot::{capacity::Count, queue::pool},
    mem::slot,
};
use sark_core::manifold::stream::Boundary;
use sark_h2::conn::event;
use std::ptr;

pub(in crate::server) struct Store<'d> {
    pub(in crate::server) data: pool::Lanes<event::raw::DataPayload<'d>>,
    pub(in crate::server) messages: pool::Lanes<message::Frame<'d>>,
    pub(in crate::server) used: usize,
}

impl<'d> Store<'d> {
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

impl<'d, T: Default> Input<'d, T> {
    pub fn init<'a>(
        mut place: slot::raw::Vacant<'a, Self>,
        limit: usize,
        boundary: Boundary,
    ) -> slot::Occupied<'a, Self> {
        let target = place.get_mut().as_mut_ptr();
        unsafe {
            ptr::addr_of_mut!((*target).deframer).write(message::Deframer::new(limit));
            ptr::addr_of_mut!((*target).charge).write(0);
            ptr::addr_of_mut!((*target).boundary).write(boundary);
            ptr::addr_of_mut!((*target).trailers).write(T::default());
            place.assume_init()
        }
    }
}

pub enum Turn {
    Idle,
    Pending,
    Complete,
}
