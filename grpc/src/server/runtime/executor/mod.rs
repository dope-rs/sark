//! Fixed-capacity, driver-local execution for multiplexed tasks.

use core::pin;

use dope::{
    core::driver::{self, route::KeyTag, schedule::app::Work},
    manifold::network::listener::conn::Id,
};
use dope_fiber::{
    abi,
    task::storage::{scope::Scope, set},
};
use sark_core::manifold::server::drain::Progress;

pub(in crate::server) type Tasks<'brand, 's, 'd, D, F> =
    Scope<'brand, pin::Pin<&'s mut set::Tasks<'d, F, D>>>;

pub(in crate::server) fn drive<'brand, 's, 'd, D, F: abi::Fiber<'d>>(
    tasks: &mut Tasks<'brand, 's, 'd, D, F>,
    active: Id<'d, KeyTag<0>>,
    work: Work<'_, 'd>,
    driver: &mut driver::Local<'d>,
) -> Progress {
    let mut progress = Progress::default();
    if tasks.poll(active, work, driver) {
        progress.record();
    }
    progress
}
