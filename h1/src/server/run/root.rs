use dope::{core::driver::route::Identity, manifold::timing::interval::Interval};
use sark_core::http::field::date::Clock;

use crate::server::date;

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[doc(hidden)]
pub struct Root<'w, 'd, Date: Identity, L> {
    #[pin]
    #[app]
    pub(super) listener: L,
    #[pin]
    #[app]
    pub(super) date: date::Root<'w, 'd, Date>,
}

impl<'w, 'd, Date: Identity, L> Root<'w, 'd, Date, L> {
    pub fn new(listener: L, clock: &'w Clock, interval: Interval<'d, Date>) -> Self {
        Self {
            listener,
            date: date::Root::new(clock, interval),
        }
    }
}
