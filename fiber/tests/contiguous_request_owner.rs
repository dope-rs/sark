use dope::core::executor::Build as _;
use dope_test::reclaim::Events;
use sark_core::body::flow::{
    self,
    raw::{Buffer, Codec},
};
pub mod common;

use common::{
    h1::chunked,
    route::chunked::apps::{SegmentedReq, WholeReq},
};
use dope::core::driver::{self, schedule::ready::task::owner, settings};
use dope_test::alloc::Tracker;
use o3::{
    buffer::{Residency as _, resident, segments, storage},
    mem::{Rejected, slot},
};
use sark_core::{
    body::{
        admit::{Finished, Length, Plan, Retention},
        ingress,
    },
    request::Read,
    route::{Own, Schema},
};
use sark_h1::{View, wire};
use sark_http::{h1::chunk::Limit, request::Seq};
use std::{mem::MaybeUninit, num::NonZero, task::Poll};

type Whole<'d> = <WholeReq<'static> as Own<'d>>::Codec;
type Segmented<'d> = <SegmentedReq<'static> as Own<'d>>::Codec;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn bounded_owner_transfer() {
    let mut retired = Events::default();
    ().run(
        settings::Config::for_profile::<sark_fiber::Throughput>(),
        (),
        (),
        &mut retired,
        |(), _, scope| {
            let driver = scope.driver();
            let binding = driver::Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = Seq::new(binding.sequence());
            let packed = [b'a'; ingress::PAGE_BYTES];
            for (len, cancel) in [(ingress::PAGE_BYTES, false), (3, false), (3, true)] {
                let mut tail = format!("{:x}\r\n", len - 1).into_bytes();
                tail.extend_from_slice(&packed[..len - 1]);
                tail.extend_from_slice(b"\r\n0\r\n\r\n");
                let (outcome, activity) = Tracker::activity(|| {
                    let mut storage = MaybeUninit::uninit();
                    let head =
                        <<WholeReq<'static> as Schema>::Head as Read<WholeReq<'static>>>::read::<
                            storage::Shared,
                        >(Default::default());
                    let id = ids.try_next().expect("request identity");
                    let fields =
                        <WholeReq<'static> as Own<'_>>::fields(head, id).expect("request fields");
                    let mut pages = MaybeUninit::uninit();
                    let mut root = (
                        wire::raw::Chunked::default(),
                        slot::raw::Vacant::new(&mut pages),
                        ingress::Ranges::default(),
                        <Whole<'_> as Buffer<'_>>::Scan::default(),
                    );
                    let limits = Limit::with_body(len);
                    // SAFETY: pages and ranges remain disjoint fields of this same root.
                    let first = unsafe {
                        root.0.decode::<Whole<'_>>(
                            View::Borrowed(b"1\r\na\r\n"),
                            0,
                            len,
                            &limits,
                            &mut root.3,
                            root.1.get_mut(),
                            &mut root.2,
                        )
                    }
                    .expect("partial chunk input");
                    // SAFETY: successful decode initialized this same ingress slot.
                    let mut ingress = unsafe { root.1.assume_init() };
                    assert!(first.is_none());
                    // SAFETY: resume preserves the original pages/ranges association.
                    let complete = unsafe {
                        root.0.resume::<Whole<'_>>(
                            &tail,
                            &limits,
                            &mut root.3,
                            ingress.get_mut(),
                            &mut root.2,
                        )
                    }
                    .expect("chunk suffix")
                    .expect("complete chunk input");
                    let track = Plan::new(Retention::Retained, len, Length::Unknown)
                        .try_admit(len, complete.body_len)
                        .expect("body admission");
                    // SAFETY: the completed parser retains this root's unchanged pages/ranges pair.
                    unsafe {
                        flow::raw::Ingress::<'_, Whole<'_>>::flush(ingress.get_mut(), &mut root.2)
                    }
                    .expect("packed page");
                    // SAFETY: this exact owner was completed and flushed above.
                    let input = unsafe {
                        flow::raw::Ingress::<'_, Whole<'_>>::into_body(ingress, track, root.3)
                    }
                    .map_err(|error| error.into_parts().1)
                    .expect("packed body");
                    let retained = input.retained();
                    assert_eq!((retained.bytes(), retained.chunks().into_raw()), (len, 2));
                    let (result, allocs) = Tracker::count(|| {
                        flow::raw::Receiver::<
                            Whole<'_>,
                            (),
                            (),
                            Finished,
                            <Whole<'_> as Buffer<'_>>::Parts,
                        >::buffered(
                            slot::raw::Vacant::new(&mut storage),
                            id,
                            input,
                        )
                    });
                    assert_eq!(allocs, 0);
                    let mut body = result.expect("body transfer");
                    assert_eq!(body.len(), retained.bytes());
                    let (mut step, allocs) =
                        Tracker::count(|| body.get_mut().poll(NonZero::<usize>::MIN));
                    assert_eq!(allocs, usize::from(len < ingress::PAGE_BYTES));
                    assert_eq!(step.is_pending(), len < ingress::PAGE_BYTES);
                    if cancel {
                        drop(body);
                        return Ok(());
                    }
                    let mut polls = 1;
                    loop {
                        match step {
                            Poll::Pending => {
                                polls += 1;
                                assert!(polls <= 8, "bounded body must complete");
                                step = body.get_mut().poll(NonZero::<usize>::MIN);
                            }
                            Poll::Ready(Ok(part)) => {
                                let len = body.len();
                                let output = <Whole<'_> as Codec<'_>>::finish(body, part);
                                assert_eq!(output.resident(), len);
                                let request =
                                    <WholeReq<'static> as Own<'_>>::finish(fields, output, len, id);
                                assert_eq!(request.payload.as_slice(), &packed[..len]);
                                break;
                            }
                            Poll::Ready(Err(error)) => return Err(error),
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
                    let pointer = owner.as_ref().as_ptr();
                    let mut storage = MaybeUninit::uninit();
                    let head = <<SegmentedReq<'static> as Schema>::Head as Read<
                        SegmentedReq<'static>,
                    >>::read::<storage::Shared>(Default::default());
                    let id = ids.try_next().expect("request identity");
                    let fields = <SegmentedReq<'static> as Own<'_>>::fields(head, id)
                        .expect("request fields");
                    let len = chunked::SINGLE.len();
                    let source = segments::raw::Data::new(
                        storage::Shared::<resident::State<'_>>::from(owner),
                    )
                    .expect("nonempty body");
                    let input = Plan::new(Retention::Retained, len, Length::Known(len))
                        .try_admit(len, len)
                        .expect("body admission")
                        .try_body::<Segmented<'_>, _, _>(source)
                        .map_err(Rejected::discard)
                        .expect("admitted body");
                    let mut body =
                        flow::raw::Receiver::<Segmented<'_>, (), (), Finished, ()>::buffered(
                            slot::raw::Vacant::new(&mut storage),
                            id,
                            input,
                        )
                        .expect("body transfer");
                    if cancel {
                        drop(body);
                        return;
                    }
                    let (step, allocs) =
                        Tracker::count(|| body.get_mut().poll(NonZero::<usize>::MIN));
                    assert!(matches!(step, Poll::Ready(Ok(()))));
                    assert_eq!(allocs, 0);
                    let output = <Segmented<'_> as Codec<'_>>::finish(body, ());
                    let request =
                        <SegmentedReq<'static> as Own<'_>>::finish(fields, output, len, id);
                    assert_eq!(request.len.len(), len);
                    let mut segments = request.payload.iter().flat_map(IntoIterator::into_iter);
                    let first = segments.next().expect("retained segment");
                    assert_eq!(first, chunked::SINGLE.as_slice());
                    assert_eq!(segments.next(), None);
                    assert_eq!(first.as_ptr(), pointer);
                });
                assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
            }

            let owner = storage::Shared::try_copy(chunked::SINGLE).expect("single owner");
            let pointer = owner.as_ref().as_ptr();
            let mut storage = MaybeUninit::uninit();
            let head = <<WholeReq<'static> as Schema>::Head as Read<WholeReq<'static>>>::read::<
                storage::Shared,
            >(Default::default());
            let id = ids.try_next().expect("request identity");
            let fields = <WholeReq<'static> as Own<'_>>::fields(head, id).expect("request fields");
            let len = chunked::SINGLE.len();
            let source =
                segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(owner))
                    .expect("nonempty body");
            let input = Plan::new(Retention::Retained, len, Length::Known(len))
                .try_admit(len, len)
                .expect("body admission")
                .try_body::<Whole<'_>, _, _>(source)
                .map_err(Rejected::discard)
                .expect("admitted body");
            let mut body = flow::raw::Receiver::<
                Whole<'_>,
                (),
                (),
                Finished,
                <Whole<'_> as Buffer<'_>>::Parts,
            >::buffered(
                slot::raw::Vacant::new(&mut storage),
                id,
                input,
            )
            .expect("single owner transfer");
            let (step, allocs) = Tracker::count(|| body.get_mut().poll(NonZero::<usize>::MIN));
            let part = match step {
                Poll::Ready(output) => Some(output),
                Poll::Pending => None,
            }
            .expect("single owner needs no copy")
            .expect("single owner conversion");
            assert_eq!(allocs, 0);
            let output = <Whole<'_> as Codec<'_>>::finish(body, part);
            let request = <WholeReq<'static> as Own<'_>>::finish(fields, output, len, id);
            assert_eq!(request.payload.as_slice().as_ptr(), pointer);
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        retired.0.is_empty(),
        "unexpected retired operations: {:?}",
        retired.0
    );
}
