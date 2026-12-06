use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

use std::{num::NonZero, ops};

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
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut events,
        |(), _, core| {
            let binding = Binding::new(
                core.driver_ref().timer(),
                Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = Seq::new(binding.sequence());
            let id = ids
                .try_next()
                .expect("request id namespace must remain available");
            let request = storage::Shared::try_copy(&WIRE[..HEAD_LEN]).expect("head storage");
            let pointer = request.as_ref().as_ptr();
            let layout = Schema::try_layout().expect("request layout");
            let (parts, allocs) = Tracker::count(|| {
                let head = Head::<_>::bind(request, layout).expect("retained head");
                Parts::from_head(id, head)
            });
            assert_eq!(allocs, 0);
            let head = parts
                .try_frame_at(0..HEAD_LEN)
                .expect("head projection must fit the retained frame");
            assert_eq!(head.as_slice().as_ptr(), pointer);
            assert!(matches!(
                parts.try_frame_at(ops::Range { start: 2, end: 1 }),
                Err(frame::Error::Order {
                    start: 2,
                    end: 1,
                    capacity: HEAD_LEN
                })
            ));
            assert!(matches!(
                parts.try_frame_at(0..HEAD_LEN + 1),
                Err(frame::Error::Bounds { start: 0, end, capacity: HEAD_LEN })
                    if end == HEAD_LEN + 1
            ));
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        events.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        events.0
    );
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
