use dope_test::alloc::Tracker;
use o3::{
    alloc,
    buffer::{resident, segments::{Shape, assembly}},
};
use sark_core::body::{Contiguous, Policy as _};
use sark_h1::wire::Failure;
use sark_http::h1::codec::canned;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_cause_and_owner() {
    let first = b"z".as_slice();
    let second = b"x".as_slice();
    let mut state = Contiguous::store((), Shape::from(resident::Shared::from(first)));
    let source = Shape::from(resident::Shared::from(second));
    let failure = Tracker::fail_after(0, || Contiguous::append(&mut state, source))
        .err()
        .expect("second owner needs metadata");
    let (source, error) = failure.into_parts();
    assert_eq!(error, assembly::Error::Metadata(alloc::Error::Exhausted));
    assert_eq!(state.contiguous().map(<[u8]>::as_ptr), Some(first.as_ptr()));
    assert_eq!(source.contiguous().map(<[u8]>::as_ptr), Some(second.as_ptr()));
    assert_eq!(
        Failure::Assembly(error).body().as_slice(),
        canned::SERVICE_UNAVAILABLE.as_slice(),
    );
}
