use crate::server::{
    config::Limits,
    input,
    runtime::state::{self, Error, lanes},
};
use o3::{buffer::segments, depot::capacity::Count};
use sark_core::manifold::schedule;
use sark_h2::server::app::Capacity;
use std::ptr;

#[repr(u8)]
pub(in crate::server) enum Lazy<T> {
    Cold(Capacity),
    Ready(T),
}

#[repr(C)]
struct Ready<T> {
    tag: u8,
    value: T,
}

impl<'d, R, P: Iterator, T> Lazy<state::raw::Store<'d, R, P, T>> {
    /// # Safety
    /// This is the original Cold connection. Supply its saved capacity and bank limits.
    pub(in crate::server) unsafe fn insert(
        &mut self,
        limits: &Limits,
        cap: Capacity,
    ) -> Result<&mut state::raw::Store<'d, R, P, T>, Error> {
        let input = limits.input();
        *self = Self::Ready(state::raw::Store {
            rows: schedule::Runtime::try_bounded(cap.streams(), cap.streams())
                .map_err(Error::Storage)?,
            io: state::raw::Io {
                input: input::Store::try_new(cap.streams(), Count::new(cap.data()), input.count())
                    .map_err(Error::Storage)?,
                segments: segments::raw::Header::try_new(segments::Plan {
                    segments: input.segments(),
                    chains: input.segments() / 2,
                })
                .map_err(Error::Storage)?,
                output_messages: 0,
                output_bytes: 0,
                work: lanes::Schedule::default(),
                egress_released: false,
                capacity: cap.streams(),
                call_deadlines: None,
            },
        });
        let ptr = ptr::from_mut(self).cast::<Ready<state::raw::Store<'d, R, P, T>>>();
        Ok(unsafe { &mut (*ptr).value })
    }
}
