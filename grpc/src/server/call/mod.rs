//! State owned by one live gRPC call.

use o3::mem;
use sark_core::manifold::schedule;
use sark_h2::{conn, stream::Key};

use crate::server::{runtime::state::active, service::handler::Production};

pub(crate) mod chunks;
pub(crate) mod credits;
pub(in crate::server) mod input;
pub(crate) mod messages;

pub(in crate::server) struct State<'r, 'd, T> {
    pub(in crate::server) entry: active::Entry<'r>,
    pub(in crate::server) value: mem::slot::Storage<Active<'d, T>>,
}

pub(in crate::server) struct Active<'d, T> {
    pub(in crate::server) input: Option<input::Input<'d>>,
    pub(in crate::server) handler: T,
    pub(in crate::server) output: Production,
}

impl<'r, 'd, T> State<'r, 'd, T> {
    pub(in crate::server) fn prepare(
        place: &mut schedule::Vacant<'_, Key, Self, conn::DataBlock>,
        entry: active::Entry<'r>,
    ) {
        let target = place.as_mut_ptr().as_ptr();
        // SAFETY: this original vacancy owns every nominal field of the unpublished State.
        unsafe {
            std::ptr::addr_of_mut!((*target).entry).write(entry);
            std::ptr::addr_of_mut!((*target).value).write(mem::slot::Storage::new(()));
        }
    }

    pub(in crate::server) fn active(&mut self) -> Option<&mut Active<'d, T>> {
        self.value.get_mut()
    }

    pub(in crate::server) fn occupied(&mut self) -> Option<mem::raw::Occupied<'_, Active<'d, T>>> {
        self.value.occupied()
    }

    pub(in crate::server) fn production(&self) -> Option<Production> {
        self.value.get().map(|call| call.output)
    }

    pub(in crate::server) fn is_done(&self) -> bool {
        self.value.get().is_none()
    }
}
