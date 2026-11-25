pub mod common;

use std::num::NonZero;
use dope::core::driver::{self, schedule::ready::task::owner, settings};
use dope_test::alloc::Tracker;
use o3::buffer::{resident, segments::{Shape, flatten}, storage};
use sark_core::{body::Step, manifold::stream::Boundary, route::{TaskBuild as _, Push as _}};
use sark_http::{payload::response::Body as _, request::Seq};
use common::{
    h1::chunked,
    route::{chunked::apps::{SegmentedReq, WholeReq}, with_scope},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn bounded_owner_transfer() {
    with_scope(settings::Config::for_profile::<sark_fiber::Throughput>(), |scope| {
        let driver = scope.context();
        let binding = driver::Binding::new(
            driver.driver_ref().timer(), owner::Capacity::new(NonZero::<u32>::MIN),
        );
        let ids = Seq::new(binding.sequence());
        for cancel in [false, true] {
            let (outcome, activity) = Tracker::activity(|| {
                let mut build = WholeReq::try_builder(ids.try_next().expect("request identity"))
                    .expect("request fields");
                let mut segments = Shape::Empty;
                for bytes in chunked::PARTS {
                    segments.try_append(Shape::from(resident::Shared::from(
                        storage::Shared::try_copy(bytes).expect("body owner"),
                    ))).expect("body assembly");
                }
                let (result, allocs) = Tracker::count(|| build.push(segments));
                assert_eq!(allocs, 0);
                result.expect("body transfer");
                build.finish_input(6);
                let released = match build.poll(NonZero::<usize>::MIN, Boundary::End) {
                    Step::Pending { released } => Ok(released),
                    Step::Failed { error, .. } => Err(Some(error)),
                    Step::NeedInput { .. } | Step::Ready { .. } => Err(None),
                }.expect("one byte budget must yield");
                assert!(released.is_empty());
                let late = storage::Shared::try_copy(chunked::LATE).expect("late owner");
                let pointer = late.as_slice().as_ptr();
                let (late, error) = build.push(Shape::from(resident::Shared::from(late)))
                    .expect_err("copying source cannot accept another segment").into_parts();
                assert_eq!(error, flatten::Error::Finished);
                assert_eq!(late.contiguous().map(<[u8]>::as_ptr), Some(pointer));
                assert_eq!(late.contiguous(), Some(chunked::LATE.as_slice()));
                drop(late);
                if cancel {
                    drop(build);
                    return Ok(());
                }
                let mut polls = 1;
                loop {
                    polls += 1;
                    assert!(polls <= 8, "bounded body must complete");
                    match build.poll(NonZero::<usize>::MIN, Boundary::End) {
                        Step::Pending { released } => assert!(released.is_empty()),
                        Step::Ready { output, released } => {
                            assert!(released.is_empty());
                            assert_eq!(build.finish(output).payload.as_slice(), chunked::JOINED);
                            break;
                        }
                        Step::Failed { error, .. } => return Err(Some(error)),
                        Step::NeedInput { .. } => return Err(None),
                    }
                }
                Ok(())
            });
            outcome.expect("closed body must progress");
            assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
        }

        for cancel in [false, true] {
            let (_, activity) = Tracker::activity(|| {
                let owner = storage::Shared::try_copy(chunked::SINGLE).expect("body owner");
                let pointer = owner.as_slice().as_ptr();
                let mut build = SegmentedReq::try_builder(ids.try_next().expect("request identity"))
                    .expect("request fields");
                build.push(Shape::from(resident::Shared::from(owner))).expect("body transfer");
                match build.poll(NonZero::<usize>::MIN, Boundary::More) {
                    Step::NeedInput { released } => assert!(released.is_empty()),
                    Step::Failed { error, .. } => match error {},
                    Step::Ready { .. } | Step::Pending { .. } => panic!("open input must wait"),
                }
                build.finish_input(chunked::SINGLE.len());
                if cancel {
                    drop(build);
                    return;
                }
                let (step, allocs) = Tracker::count(|| build.poll(NonZero::<usize>::MIN, Boundary::End));
                let (part, released) = match step {
                    Step::Ready { output, released } => Some((output, released)),
                    Step::Failed { error, .. } => match error {},
                    Step::NeedInput { .. } | Step::Pending { .. } => None,
                }.expect("finished segmented input must complete");
                assert!(released.is_empty());
                assert_eq!(allocs, 0);
                let request = build.finish(part);
                assert_eq!(request.len.len(), chunked::SINGLE.len());
                assert_eq!(request.payload.segment(0), Some(chunked::SINGLE.as_slice()));
                assert_eq!(request.payload.segment(1), None);
                assert_eq!(request.payload.segment(0).expect("retained segment").as_ptr(), pointer);
            });
            assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
        }

        let owner = storage::Shared::try_copy(chunked::SINGLE).expect("single owner");
        let pointer = owner.as_slice().as_ptr();
        let mut build = WholeReq::try_builder(ids.try_next().expect("request identity"))
            .expect("request fields");
        build.push(Shape::from(resident::Shared::from(owner))).expect("single owner transfer");
        build.finish_input(6);
        let (step, allocs) = Tracker::count(|| build.poll(NonZero::<usize>::MIN, Boundary::End));
        let (part, released) = match step {
            Step::Ready { output, released } => Ok((output, released)),
            Step::Failed { error, .. } => Err(Some(error)),
            Step::NeedInput { .. } | Step::Pending { .. } => Err(None),
        }.expect("single owner needs no copy");
        assert!(released.is_empty());
        assert_eq!(allocs, 0);
        assert_eq!(build.finish(part).payload.as_slice().as_ptr(), pointer);
    });
}
