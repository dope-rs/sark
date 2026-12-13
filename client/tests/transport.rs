pub mod common;
use std::cell::Cell;

use common::cause::Detail;
use dope::{core::Errno, manifold::client::deadline};
use dope_test::alloc::Tracker;
use o3::depot::{
    arena::pool::{recycle::Store, shared::Resident},
    capacity::Count,
};
use sark_client::{Error, Failure, Safety, conn};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_detail() {
    let drops = Cell::new(0);
    let message = String::from("peer sent a fatal alert");
    let store = Store::<Resident<_>>::try_new(Count::new(1)).expect("cause store allocation");
    let slot = store
        .vacancies()
        .vacancy()
        .expect("reserved connection report")
        .reserve();

    let owners = Tracker::no_alloc(|| {
        let error = conn::Error::wire(conn::Cause::new(slot.commit(Detail {
            message: &message,
            drops: &drops,
        })));
        [error.try_clone().expect("retain detail"), error]
    });
    let failures =
        owners.map(|error| Failure::<_>::new(Error::Transport(error), Safety::PossiblyCommitted));
    for failure in failures {
        assert_eq!(failure.safety(), Safety::PossiblyCommitted);
        let Error::Transport(error) = failure.cause() else {
            unreachable!("transport")
        };
        assert_eq!(error.kind(), conn::Kind::Wire);
        assert_eq!(error.detail().expect("exact detail").message, message);
        assert_eq!(drops.get(), 0);
    }
    assert_eq!(drops.get(), 1);
}

#[test]
fn receive_is_exact() {
    let errno = Errno::NO_BUFFER_SPACE;
    let error = Tracker::no_alloc(|| conn::Error::<()>::receive(errno));
    assert!(error.kind() == conn::Kind::Transport);
    assert!(matches!(&error, conn::Error::Receive { errno: actual } if *actual == errno));
    assert!(error.detail().is_none());
    assert_eq!(size_of::<conn::Error<()>>(), 6 * size_of::<usize>());
}

#[test]
fn classified_has_no_detail() {
    let error = conn::Error::<Detail<'_>>::Classified(conn::Kind::Timeout(deadline::Kind::Inbound));
    assert!(error.kind() == conn::Kind::Timeout(deadline::Kind::Inbound));
    assert!(error.detail().is_none());
    assert_eq!(size_of::<conn::Cause<'_, Detail<'_>>>(), size_of::<usize>());
}
