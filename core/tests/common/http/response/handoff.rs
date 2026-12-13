use std::num::NonZero;

use dope_core::driver::{self, schedule, schedule::ready::node::owner, settings};
use o3::buffer::{segments, storage};
use sark_core::{http::payload::response, request};

pub struct Tasks;

impl settings::Profile for Tasks {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 128>();
    const SCHEDULER: settings::Schedule =
        settings::Schedule::fixed::<{ schedule::LIMIT as u32 + 2 }, 0>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<2, 4096>();
}

impl Tasks {
    pub fn ids(driver: driver::Reference<'_>) -> request::Seq<'_> {
        let owners = owner::Capacity::new(NonZero::<u32>::MIN);
        let binding = driver::Binding::new(driver.timer(), owners);
        request::Seq::new(binding.sequence())
    }
}

pub struct Destination;

impl<'place, 'd> response::Destination<'place, 'd, ()> for Destination {
    type Place = ();
    type Stored = bool;

    fn empty(_: ()) -> bool {
        false
    }

    fn owned(_: (), _: storage::NonEmpty<Vec<u8>>) -> bool {
        false
    }

    fn allocated(_: (), _: storage::NonEmpty<storage::Owned>) -> bool {
        false
    }

    fn shared<const COPIED: bool>(_: (), _: storage::NonEmpty<storage::Shared>) -> bool {
        false
    }

    fn retained<const INPUT: bool>(_: (), _: segments::raw::Data<'d>) -> bool {
        INPUT
    }

    fn fixed<const DEFERRED: bool>(_: (), _: storage::NonEmpty<&'d [u8]>) -> bool {
        false
    }
}
