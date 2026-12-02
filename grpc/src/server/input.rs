use o3::{
    alloc,
    depot::{capacity::Count, queue::pool, raw::Project as _},
};
use sark_core::manifold::stream::Boundary;
use sark_h2::conn::event;
use std::num::NonZero;

use crate::{message, server::runtime::state::Io};

pub(in crate::server) struct Store<'d> {
    pub(in crate::server) data: pool::Lanes<event::DataPayload<'d>>,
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

mod raw {
    use super::*;
    use o3::mem::slot;

    impl<'d, T: Default> Input<'d, T> {
        pub fn init<'a>(
            mut place: slot::raw::Vacant<'a, Self>,
            limit: usize,
            boundary: Boundary,
        ) -> slot::Occupied<'a, Self> {
            let target = place.get_mut().as_mut_ptr();
            // SAFETY: this exact vacancy owns all fields and no field initialization fails.
            unsafe {
                std::ptr::addr_of_mut!((*target).deframer).write(message::Deframer::new(limit));
                std::ptr::addr_of_mut!((*target).charge).write(0);
                std::ptr::addr_of_mut!((*target).boundary).write(boundary);
                std::ptr::addr_of_mut!((*target).trailers).write(T::default());
                place.assume_init()
            }
        }
    }

    impl<'d> Io<'d> {
        /// # Safety
        /// Index and input belong to this original root's selected live row.
        pub unsafe fn stage<T>(
            &mut self,
            index: usize,
            input: &mut Input<'d, T>,
            chunk: event::DataPayload<'d>,
            boundary: Boundary,
            local: usize,
            total: usize,
        ) -> Result<bool, crate::Code> {
            use crate::Code;
            if chunk.is_empty() {
                drop(chunk);
                if matches!(input.boundary, Boundary::End) {
                    return Err(Code::Internal);
                }
                input.boundary = boundary;
                let pending = matches!(boundary, Boundary::End)
                    || !unsafe { (&self.input.data).project(index) }.is_empty();
                return Ok(pending);
            }
            if matches!(input.boundary, Boundary::End) {
                return Err(Code::Internal);
            }
            let added = chunk.len();
            let charge = input.charge.checked_add(added).ok_or(Code::Internal)?;
            let used = self.input.used.checked_add(added).ok_or(Code::Internal)?;
            if charge > local || used > total {
                return Err(Code::ResourceExhausted);
            }
            // SAFETY: this issuer retains the original root and its admitted index.
            let mut lane = unsafe { (&mut self.input.data).project(index) };
            let vacant = lane.vacant().ok_or(Code::ResourceExhausted)?;
            vacant.append(chunk);
            input.boundary = boundary;
            input.charge = charge;
            self.input.used = used;
            Ok(true)
        }

        /// # Safety
        /// Index and input belong to this original selected row.
        pub unsafe fn step<T>(
            &mut self,
            index: usize,
            input: &mut Input<'d, T>,
            limit: usize,
        ) -> Result<Turn, crate::Code> {
            use crate::Code;
            // SAFETY: the selected row retains this unchanged input extent.
            let mut lane = unsafe { (&mut self.input.data).project(index) };
            let next = match lane.front_mut() {
                Some(mut front) => {
                    let chunk = front.get_mut();
                    let next = input.deframer.next(chunk, self.segments.get());
                    if chunk.is_empty() {
                        front.pop();
                    }
                    next
                }
                None => Ok(None),
            };
            let next = match next {
                Ok(next) => next,
                Err(error) => return Err(error.code()),
            };
            if let Some(frame) = next {
                let frame = match frame.into_plain() {
                    Ok(frame) => frame,
                    Err(_) => return Err(Code::Internal),
                };
                // SAFETY: the same original row admits this decoded-message lane.
                let mut messages = unsafe { (&mut self.input.messages).project(index) };
                let count = NonZero::<usize>::MIN.saturating_add(messages.count().get());
                if count.get() > limit {
                    return Err(Code::ResourceExhausted);
                }
                let vacant = messages.vacant().ok_or(Code::ResourceExhausted)?;
                vacant.append(frame);
                return Ok(
                    if !lane.is_empty() || matches!(input.boundary, Boundary::End) {
                        Turn::Pending
                    } else {
                        Turn::Idle
                    },
                );
            }
            if !lane.is_empty() {
                return Ok(Turn::Pending);
            }
            match input.boundary {
                Boundary::More => Ok(Turn::Idle),
                Boundary::End if input.deframer.is_idle() => Ok(Turn::Complete),
                Boundary::End => Err(Code::Internal),
            }
        }

        /// # Safety
        /// Index and charge belong to this original input ledger.
        pub unsafe fn release<T>(&mut self, index: usize, input: &mut Input<'d, T>) {
            // SAFETY: this selected row exclusively owns the admitted lane.
            unsafe { (&mut self.input.data).project(index) }.clear();
            self.input.used -= input.charge;
            input.charge = 0;
        }

        /// # Safety
        /// Index is this root's selected completed input row.
        pub(in crate::server) unsafe fn one(
            &mut self,
            index: usize,
        ) -> Result<pool::Front<'_, message::Frame<'d>, ()>, crate::Code> {
            let lane = unsafe { (&mut self.input.messages).project(index) };
            if lane.count().get() != 1 {
                return Err(crate::Code::InvalidArgument);
            }
            // SAFETY: this unchanged exclusive lane has exactly one initialized item.
            let (front, ()) =
                unsafe { o3::depot::raw::Project::<(), pool::Head>::project((lane, ()), ()) };
            Ok(front)
        }

        /// # Safety
        /// Index belongs to this root's selected live input row.
        pub unsafe fn clear_messages(&mut self, index: usize) {
            // SAFETY: this original row exclusively owns the decoded lane.
            unsafe { (&mut self.input.messages).project(index) }.clear();
        }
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
