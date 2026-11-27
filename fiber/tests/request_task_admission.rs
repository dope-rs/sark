pub mod common;

use std::{cell::Cell, num::NonZero, pin::pin, task::Poll};

use dope::core::driver::{
    route::{Epoch, indices::SlotIndex},
    schedule::app::step,
};
use dope_fiber::{
    abi::Task,
    context::{Context, raw::Live},
    task::storage::{
        fixed::schedule::{self, Storage},
        scope,
    },
};
use dope_test::alloc::Tracker;
use o3::buffer::{resident, segments::Source, storage};
use sark_core::{body, manifold::task::request::Input, route::{Own, Schema}};
use sark_fiber::{
    driver::{Binding, route::KeyTag, schedule::ready::task::owner, settings},
    manifold::runtime::TaskRoute as _,
};
use sark_http::{payload::response::status::Code, request::Seq};

use crate::common::route::glue::{
    empty::{
        self, __SarkHandlerBuiltX6275696C74, __SarkHandlerPlainX706C61696E,
        __SarkHandlerTrackedX747261636B6564, DROPS,
    },
    storage::Domain,
};
use common::{
    retained,
    route::{
        body::discard::PING,
        chunked::{
            apps::ChunkedDispatch,
            peer::{Error, Peer},
        },
        with_scope,
    },
    server::{MAX_CONNECTIONS, Plan},
};

type Plain = __SarkHandlerPlainX706C61696E;
type Tracked = __SarkHandlerTrackedX747261636B6564;
type Built = __SarkHandlerBuiltX6275696C74;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn empty_input_has_no_owner() {
    with_scope(settings::Config::default(), |scope| {
        let driver = scope.context();
        let timer = driver.driver_ref().timer();
        let calls = Cell::new(0);
        let (request, allocs) = Tracker::count(|| {
            empty::Request::empty_task().expect("empty request")
        });
        assert_eq!(allocs, 0);
        let input = Input::Ready { request };
        let task = Plain::invoke_task((input, &calls, timer));
        assert_eq!(calls.get(), 0);
        drop(task);
        assert_eq!(calls.get(), 0);
    });
}

#[test]
fn discard_keeps_pipeline() -> Result<(), Error> {
    retained::run::<ChunkedDispatch, _>(Plan::isolated(), MAX_CONNECTIONS, |addr| {
        let mut peer = Peer::try_connect(addr)?;
        for (wire, first) in [
            (empty::BODY, b"body".as_slice()),
            (empty::CHUNKED, b"body"),
            (empty::ENCODING_BODY, b"encoded"),
        ] {
            for split in [false, true] {
                let remaining = if split {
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
                peer.socket.write_all(&[remaining, next, PING].concat())?;
                for expected in [first, b"empty", b"pong"] {
                    assert_eq!(peer.try_response()?, (200, expected.to_vec()));
                }
            }
        }
        Ok(())
    })
}

#[test]
fn first_poll_drops_request() {
    type Tasks<'d, F> = Storage<'d, F, Domain, (), Domain>;
    with_scope(settings::Config::default(), |scope| {
        let (_, driver, mut control) = scope.split();
        let core = driver.driver_ref();
        let timer = core.timer();
        let binding = Binding::new(timer, owner::Capacity::new(NonZero::<u32>::MIN));
        let ids = Seq::new(binding.sequence());
        let calls = (Cell::new(0),);
        DROPS.set(0);
        assert!(empty::Tracked::empty_task().is_none());
        assert_eq!(DROPS.get(), 0);
        let target = core
            .ready()
            .make_slot(
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch(),
            )
            .expect("ready slot");
        let mut tasks = pin!(Tasks::try_owned(
            o3::depot::capacity::Count::new(1), binding.owners(),
        ).expect("fixed storage"));
        let task_owner = owner::Owner::<Domain>::from(Domain);
        assert!(tasks.as_ref().owners().register(task_owner).is_ok());
        // Retain earlier outputs while the next request reuses the only task slot.
        let completed = scope::Scope::with(tasks.as_mut(), |mut tasks| {
            [0, 1].map(|len| {
                calls.0.set(0);
                DROPS.set(0);
                let body = empty::body::<<empty::Tracked as Own>::Codec<'_>>(
                    <empty::Tracked as Schema>::BODY_RETENTION,
                    Tracked::MAX_BODY, len, Source::EMPTY,
                );
                let input = empty::Tracked::buffered(
                    (), ids.try_next().expect("unpolled identity"), body,
                );
                assert!(matches!(input, Input::Buffered { .. }));
                drop(Tracked::invoke_task((input, &calls, timer)));
                assert_eq!(calls.0.get(), 0);
                assert_eq!(DROPS.get(), 0);
                let body = empty::body::<<empty::Tracked as Own>::Codec<'_>>(
                    <empty::Tracked as Schema>::BODY_RETENTION,
                    Tracked::MAX_BODY, len, Source::EMPTY,
                );
                let input = empty::Tracked::buffered(
                    (), ids.try_next().expect("polled identity"), body,
                );
                let _ = tasks
                    .try_admit(task_owner, target.target().into())
                    .ok()
                    .expect("fixed quota released before output")
                    .insert((Tracked::invoke_task((input, &calls, timer)), ()));
                assert_eq!(calls.0.get(), 0);
                assert_eq!(DROPS.get(), 0);
                let turn = control.begin();
                let schedule::result::Selection::Ready(selected) =
                    tasks.as_mut().select(owner::Scope::Any, turn.turn().app())
                else {
                    panic!("fixed task ready");
                };
                let (mut state, context, permit) = selected.into_parts(driver.context());
                let (output, requeue, receipt) = {
                    let mut context = pin!(context);
                    let (admit, receipt) = context.as_mut().admitted(permit);
                    // SAFETY: Ready discards this same selected slot before another poll.
                    let output = unsafe { Live::new(state.parts_mut().0.value()) }.admitted(admit);
                    let requeue = context.as_ref().get_ref().take_requeue();
                    (output, requeue, receipt)
                };
                let state = state.into_parts().0;
                match &output {
                    Poll::Ready(_) => state.discard(),
                    Poll::Pending if requeue => drop(state.enqueue()),
                    Poll::Pending => drop(state.idle()),
                }
                receipt.settle(step::Flow::Batch);
                let Poll::Ready(output) = output
                else {
                    panic!("fixed task complete");
                };
                assert_eq!(calls.0.get(), 1);
                assert_eq!(DROPS.get(), 1);
                output
            })
        });
        for output in completed {
            assert!(matches!(
                output,
                Ok(reply) if reply.status == Code::OK
            ));
        }
        let pad = body::DEFAULT_BUILD_STEP_BUDGET.get();
        for (json, expected, polls) in [
            (br#"{"value":"ok"}"#.as_slice(), Ok(Code::OK), 2),
            (b"{}".as_slice(), Err(Code::BAD_REQUEST), 3),
        ] {
            let mut bytes = vec![b' '; pad];
            bytes.extend_from_slice(json);
            let id = ids.try_next().expect("yielding request identity");
            let owner = resident::Shared::from(
                storage::Shared::try_copy(&bytes).expect("body storage"),
            );
            let source = Source::from(owner);
            let body = empty::body::<<common::route::chunked::apps::JsonReq as Own>::Codec<'_>>(
                <common::route::chunked::apps::JsonReq as Schema>::BODY_RETENTION,
                Built::MAX_BODY, bytes.len(), source,
            );
            let input = common::route::chunked::apps::JsonReq::buffered((), id, body);
            assert!(matches!(input, Input::Buffered { .. }));
            calls.0.set(0);
            let mut task = pin!(Task::new(Built::invoke_task((input, &calls, timer))));
            for poll in 1..=polls {
                let ready = poll == polls;
                let turn = control.begin();
                let output = {
                    let work = turn.turn().app();
                    let _share = work.share::<1>();
                    let mut context = pin!(Context::new(target.target(), work, driver.context()));
                    context.as_mut().poll(task.as_mut())
                };
                let status = output.map(|output| {
                    output
                        .map(|reply| reply.status)
                        .map_err(|reject| reject.status())
                });
                assert_eq!(
                    status,
                    if ready {
                        Poll::Ready(expected)
                    } else {
                        Poll::Pending
                    }
                );
                assert_eq!(calls.0.get(), usize::from(ready && expected.is_ok()));
            }
        }
    });
}
