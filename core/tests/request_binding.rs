pub mod common;

use std::num::NonZero;

use common::requests::{HEAD_LEN, Schema, WIRE};
use dope_core::driver::{Binding, schedule::ready::node::owner::Capacity, settings};
use dope_test::{alloc::Tracker, harness::Executor};
use o3::buffer::storage;
use sark_core::request::{BindError, Parts, binding::Head, frame::proof};
use sark_http::request::{Bound, Error, Seq};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejects_foreign_span() {
    let layout = Schema::try_layout(0, WIRE.len() + 1).expect("oversized span");
    let result = Head::<_>::bind(WIRE, layout);
    assert!(matches!(
        result,
        Err(BindError::Layout(Error::InvalidRange))
    ));
}

#[test]
fn splits_without_alloc() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let binding = Binding::new(
                core.driver_ref().timer(),
                Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = Seq::new(binding.sequence());
            let id = ids
                .try_next()
                .expect("request id namespace must remain available");
            let request = storage::Shared::try_copy(&WIRE[..HEAD_LEN]).expect("head storage");
            let layout = Schema::try_layout(5, 6).expect("request layout");
            Tracker::no_alloc(|| {
                let head = Head::<_>::bind(request, layout).expect("retained head");
                Parts::from_head(id, head)
            });
        })
        .expect("native lifecycle");
}

#[test]
fn keeps_bound_owner() {
    let layout = Schema::try_layout(5, 6).expect("request layout");
    let bound = Bound::try_bind(WIRE, layout).expect("bound owner");
    let head = Head::<_>::try_bound(bound).expect("request head");
    assert_eq!(head.path(), b"/items");
    assert!(std::ptr::eq(head.as_ref().as_ptr(), WIRE.as_ptr()));

    let bound = Bound::try_bind(WIRE, layout).expect("bound owner");
    assert!(matches!(
        Head::<_, proof::Plan<1, 1, 0, (), proof::Peer>>::try_bound(bound),
        Err(BindError::Layout(Error::MissingAuthority))
    ));
}
