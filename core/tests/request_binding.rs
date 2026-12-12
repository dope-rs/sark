use dope_test::harness::Executor;
use dope_test::reclaim::Events;
pub mod common;

use std::num::NonZero;

use common::requests::{HEAD_LEN, Schema, WIRE};
use dope_core::driver::{Binding, schedule::ready::task::owner::Capacity, settings};
use dope_test::alloc::Tracker;
use o3::buffer::storage;
use sark_core::request::{BindError, Parts, frame, raw::Head};
use sark_http::request::{Bound, Error, Form, Layout, Seq, Target, span::Span};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rejects_foreign_span() {
    let span = (Span::checked(0, WIRE.len() + 1)).expect("test operation must succeed");
    let target = (Target::from_span(Form::Path, span)).expect("test operation must succeed");
    let result = Head::<_>::bind(WIRE, Layout::new(target, None, Some(span)));
    assert!(matches!(
        result,
        Err(BindError::Layout(Error::InvalidRange))
    ));
}

#[test]
fn splits_without_alloc() {
    let mut events = Events::default();
    Executor((), settings::Config::default())
        .try_run(&mut events, |core, _: &mut (), _| {
            let binding = Binding::new(
                core.driver_ref().timer(),
                Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = Seq::new(binding.sequence());
            let id = ids
                .try_next()
                .expect("request id namespace must remain available");
            let request = storage::Shared::try_copy(&WIRE[..HEAD_LEN]).expect("head storage");
            let layout = Schema::try_layout().expect("request layout");
            let allocs = Tracker::count(|| {
                let head = Head::<_>::bind(request, layout).expect("retained head");
                Parts::from_head(id, head)
            })
            .1;
            assert_eq!(allocs, 0);
        })
        .expect("native lifecycle");
    events.assert_empty();
}

#[test]
fn keeps_bound_owner() {
    let layout = Schema::try_layout().expect("request layout");
    let bound = Bound::try_bind(WIRE, layout).expect("bound owner");
    let head = Head::<_>::try_bound(bound).expect("request head");
    assert_eq!(head.borrow().path(), b"/items");
    assert!(std::ptr::eq(head.as_ref().as_ptr(), WIRE.as_ptr()));

    let bound = Bound::try_bind(WIRE, layout).expect("bound owner");
    assert!(matches!(
        Head::<_, frame::proof::Peer>::try_bound(bound),
        Err(BindError::Layout(Error::MissingAuthority))
    ));
}
