use dope::core::executor::Build as _;
use sark_fiber::server::Serve as _;
use std::convert::Infallible;
pub mod common;

use std::{cell::Cell, mem::MaybeUninit, num::NonZero, pin::pin, ptr, task::Poll};

use dope::core::{
    dope_sys::io::reactor::event::Report as _,
    driver::route::indices::SlotIndex,
    executor::task::{
        Task,
        context::{self, Context},
        storage::{
            Scope,
            fixed::schedule::{Pool, result},
        },
    },
};
use dope_test::alloc::Tracker;
use o3::base::{cell::region, num::Epoch};
use o3::buffer::{resident, segments, storage};
use o3::mem::{Rejected, slot};
use sark_core::{
    body::{self, admit, flow},
    decode::incoming::raw::Buffered,
    life::{exchange, mode},
    route::Own,
};
use sark_fiber::{
    driver::{Binding, route::KeyTag, schedule::ready::task::owner, settings},
    manifold::runtime::TaskRoute,
};
use sark_h1::{session::raw::Input, wire::response};
use sark_http::{
    h1::head::line::Version,
    payload::response::{Method, status::Code},
    request::{Id, Seq},
};

use crate::common::route::glue::{
    empty::{self, DROPS},
    storage::Domain,
};
use common::{
    client::Shutdown,
    h1::retained,
    route::{
        body::discard::PING,
        chunked::{
            apps::{ChunkedDispatch, JsonReq},
            peer::{Error, Peer},
        },
    },
    server::{MAX_CONNECTIONS, Plan},
};

type Plain = empty::plain;
type Tracked = empty::tracked;
type Built = empty::built;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty_input_has_no_owner() {
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut Shutdown,
        |(), _, scope| {
            let driver = scope.driver();
            let timer = driver.driver_ref().timer();
            let calls = Cell::new(0);
            let (request, allocs) = Tracker::count(|| {
                <empty::Request as Own<'_>>::empty_task().expect("empty request")
            });
            assert_eq!(allocs, 0);
            let task =
                <Plain as TaskRoute<'_, Cell<usize>>>::invoke_ready((request, &calls, timer));
            assert_eq!(calls.get(), 0);
            drop(task);
            assert_eq!(calls.get(), 0);
        },
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn discard_keeps_pipeline() -> Result<(), Error> {
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    pair.run(
        |context, listener| {
            let failures = Cell::new(Vec::new());
            let mut reports = Plan::try_reports(&plan).expect("native claims");
            ChunkedDispatch::<'_>::serve(
                plan.with_bound(listener),
                context,
                retained::State(&failures),
                sark_fiber::Config::new(MAX_CONNECTIONS),
                &mut reports,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("server execution");
            for event in reports.into_events().expect("native reclamation") {
                Shutdown.report(event);
            }
            let failures = failures.into_inner();
            assert!(failures.is_empty(), "retention: {failures:?}");
            Ok::<(), Infallible>(())
        },
        |addr| {
            let mut peer = Peer::try_connect(addr)?;
            for (wire, first) in [
                (empty::BODY, b"body".as_slice()),
                (empty::CHUNKED, b"body"),
                (empty::ENCODING_BODY, b"encoded"),
            ] {
                for split in [false, true] {
                    let tail = if split {
                        let end = wire
                            .windows(4)
                            .position(|w| w == b"\r\n\r\n")
                            .expect("head")
                            + 2;
                        let head = [&wire[..end], b"Expect: 100-continue\r\n\r\n"].concat();
                        assert_eq!(peer.try_exchange(&head)?, (100, Vec::new()));
                        &wire[end + 2..]
                    } else {
                        wire
                    };
                    let next = b"POST /inspect HTTP/1.1\r\nHost: empty\r\nX-Proof: kept\r\n\r\n";
                    peer.socket.write_all(&[tail, next, PING].concat())?;
                    for expected in [first, b"empty", b"pong"] {
                        assert_eq!(peer.try_response()?, (200, expected.to_vec()));
                    }
                }
            }
            Ok(())
        },
    )
    .expect("retained server")
}

#[test]
fn first_poll_drops_request() {
    type Tasks<'d, F> = Pool<'d, F, Domain, (), Domain>;
    type Request<'d> = Buffered<
        (),
        <JsonReq<'static> as Own<'d>>::Fields,
        flow::raw::Receiver<
            'd,
            <JsonReq<'static> as Own<'d>>::Codec,
            (),
            (),
            admit::Finished,
            <<<JsonReq<'static> as Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Parts,
        >,
        Id<'d>,
    >;
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut Shutdown,
        |(), _, scope| {
            let (_, driver, control) = scope.split();
            let core = driver.driver_ref();
            let timer = core.timer();
            let binding = Binding::new(timer, owner::Capacity::new(NonZero::<u32>::MIN));
            let ids = Seq::new(binding.sequence());
            let calls = (Cell::new(0),);
            DROPS.set(0);
            assert!(<empty::Tracked as Own<'_>>::empty_task().is_none());
            assert_eq!(DROPS.get(), 0);
            let target = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let mut tasks = pin!(
                Tasks::try_owned(o3::depot::capacity::Count::new(1), binding.owners(),)
                    .expect("fixed storage")
            );
            let holder = owner::Owner::<Domain>::from(Domain);
            assert!(tasks.as_ref().owners().register(holder).is_ok());
            let done = region::Token::scope_pinned(tasks.as_mut(), |token, tasks| {
                let mut tasks = Scope::new(tasks, token);
                [0, 1].map(|len| {
                    [false, true].map(|polled| {
                        calls.0.set(0);
                        DROPS.set(0);
                        let id = ids.try_next().expect("tracked identity");
                        let body = admit::Plan::new(
                            admit::Retention::Discarded,
                            Tracked::MAX_BODY,
                            admit::Length::Known(len),
                        )
                        .try_admit(Tracked::MAX_BODY, len)
                        .expect("body admission")
                        .try_empty::<(), (), ()>(Default::default())
                        .map_err(Rejected::discard)
                        .expect("admitted body");
                        let mut place = MaybeUninit::uninit();
                        let mut input = Buffered::buffered(
                            slot::raw::Vacant::new(&mut place),
                            ((), ()),
                            id,
                            body,
                            (),
                        )
                        .expect("tracked input");
                        let Poll::Ready(Ok(part)) =
                            input.get_mut().body.poll(body::DEFAULT_BUILD_STEP_BUDGET)
                        else {
                            panic!("tracked ready");
                        };
                        let request = Buffered::finish::<empty::Tracked>(input, part);
                        let future = <Tracked as TaskRoute<'_, (Cell<usize>,)>>::invoke_ready((
                            request, &calls, timer,
                        ));
                        if !polled {
                            drop(future);
                            assert_eq!(calls.0.get(), 0);
                            assert_eq!(DROPS.get(), 1);
                            return None;
                        }
                        let _ = tasks
                            .try_admit(holder, target.target().into())
                            .ok()
                            .expect("fixed quota released before output")
                            .insert((future, ()));
                        assert_eq!(calls.0.get(), 0);
                        assert_eq!(DROPS.get(), 0);
                        let turn = control.begin();
                        let result::Selection::Ready(selected) =
                            tasks.as_mut().select(owner::Scope::Any, turn.turn().app())
                        else {
                            panic!("fixed task ready");
                        };
                        let (mut state, context, permit) = selected.into_parts(driver.context());
                        let (output, requeue) = {
                            let mut context = context;
                            let admit = context.admitted(permit);
                            // SAFETY: Ready discards this same selected slot before output use.
                            let (output, context) =
                                unsafe { admit.invoke(state.parts_mut().0.value()) };
                            let requeue = context.take_requeue();
                            (output, requeue)
                        };
                        let state = state.into_parts().0;
                        match &output {
                            Poll::Ready(_) => state.discard(),
                            Poll::Pending if requeue == context::Requeue::Requested => {
                                drop(state.enqueue())
                            }
                            Poll::Pending => drop(state.idle()),
                        }
                        let Poll::Ready(output) = output else {
                            panic!("fixed task complete");
                        };
                        assert_eq!(calls.0.get(), 1);
                        assert_eq!(DROPS.get(), 1);
                        Some(output)
                    })
                })
            });
            for output in done.into_iter().flatten().flatten() {
                assert_eq!(output.status, Code::OK);
            }
            let pad = body::DEFAULT_BUILD_STEP_BUDGET.get();
            for (json, success, cancel) in [
                (br#"{"value":"ok"}"#.as_slice(), true, false),
                (b"{}".as_slice(), false, false),
                (br#"{"value":"ok"}"#.as_slice(), true, true),
            ] {
                let mut bytes = vec![b' '; pad];
                bytes.extend_from_slice(json);
                let id = ids.try_next().expect("yielding request identity");
                let measured = Tracker::begin();
                let owner = storage::Shared::<resident::State<'_>>::from(
                    storage::Shared::try_copy(&bytes).expect("body storage"),
                );
                let source = segments::raw::Data::new(owner).expect("nonempty body");
                let body = admit::Plan::new(
                    admit::Retention::Retained,
                    Built::MAX_BODY,
                    admit::Length::Known(bytes.len()),
                )
                .try_admit(Built::MAX_BODY, bytes.len())
                .expect("body admission")
                .try_body::<body::Segmented, _, _>(source)
                .map_err(Rejected::discard)
                .expect("admitted body");
                let mut place = MaybeUninit::<
                    Input<u8, response::Context, exchange::Id<u8, u64>, (), Request<'_>, (), ()>,
                >::uninit();
                let root = place.as_mut_ptr();
                // SAFETY: the request field is vacant in this complete native product.
                let output: slot::raw::Vacant<'_, Request<'_>> = unsafe {
                    slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*root).request).cast())
                };
                let mut input =
                    Buffered::buffered(output, ((), ()), id, body, ()).expect("buffered input");
                // SAFETY: these fields are disjoint from the initialized request.
                unsafe {
                    ptr::addr_of_mut!((*root).response)
                        .write(response::Context::new(Method::Other, Version::Eleven));
                    ptr::addr_of_mut!((*root).exchange).write(exchange::Id::new(0, 0));
                    ptr::addr_of_mut!((*root).account).write(());
                    ptr::addr_of_mut!((*root).ingress).write(());
                    ptr::addr_of_mut!((*root).frame).write(());
                    ptr::addr_of_mut!((*root).tag).write(1);
                }
                calls.0.set(0);
                assert!(
                    input
                        .get_mut()
                        .body
                        .poll(body::DEFAULT_BUILD_STEP_BUDGET)
                        .is_pending()
                );
                if cancel {
                    let address = ptr::from_ref(&*input);
                    drop(input.into_uninit());
                    // SAFETY: every field is initialized; cancellation consumes this same product.
                    let input = unsafe { slot::raw::Vacant::new(&mut place).assume_init() };
                    assert_eq!(address, ptr::from_ref(&input.request));
                    unsafe { Input::cancel_buf(input, 0, &mut mode::Disabled) };
                    // SAFETY: cancellation leaves this Copy tag initialized as Empty.
                    assert_eq!(unsafe { place.as_ptr().cast::<u8>().read() }, 0);
                    assert_eq!(calls.0.get(), 0);
                    let activity = measured.finish();
                    assert!(activity.allocations > 0);
                    assert_eq!(activity.allocations, activity.deallocations);
                    assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
                    continue;
                }
                let result = loop {
                    assert_eq!(calls.0.get(), 0);
                    if let Poll::Ready(result) =
                        input.get_mut().body.poll(body::DEFAULT_BUILD_STEP_BUDGET)
                    {
                        break result;
                    }
                };
                let part = match result {
                    Ok(part) => {
                        assert!(success);
                        part
                    }
                    Err(error) => {
                        assert!(!success);
                        let reject =
                            <<JsonReq as Own<'_>>::Codec as flow::raw::Codec<'_>>::reject(&error);
                        assert_eq!(reject.status(), Code::BAD_REQUEST);
                        continue;
                    }
                };
                let request = Buffered::finish::<JsonReq>(input, part);
                let mut task = pin!(Task::new(
                    <Built as TaskRoute<'_, (Cell<usize>,)>>::invoke_ready((
                        request, &calls, timer
                    ))
                ));
                assert_eq!(calls.0.get(), 0);
                let turn = control.begin();
                let work = turn.turn().app();
                let _share = work.share::<1>();
                let mut context = Context::new(target.target(), work, driver.context());
                let Poll::Ready(reply) = context.poll(task.as_mut()) else {
                    panic!("ready request");
                };
                assert_eq!(reply.status, Code::OK);
                assert_eq!(calls.0.get(), 1);
            }
        },
        |native| native.expect("native lifecycle"),
    );
}
