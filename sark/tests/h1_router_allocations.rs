use std::{num::NonZero, task::Poll};

use dope::core::driver::{self, schedule::ready::node::owner};
use dope_test::harness::Executor;
use o3::buffer::{resident, segments, storage::Shared};
use sark::{
    core::{
        body::{Contiguous, flow::Codec as _},
        route,
    },
    http::{
        h1::target::Target,
        request,
        request::{Form, Layout},
    },
};

pub mod common;

use common::router::ParamReq;
use sark::core::body::admit::{Length, Plan, Retention};

#[test]
fn retained_metadata() {
    use sark::core::request::{Read, binding::Parsed};

    let wire = b"POST http://origin.example/echo/item-42?q=1 HTTP/1.1\r\nHost: ignored.example\r\nContent-Length: 13\r\n\r\nborrowed-body";
    let payload = b"borrowed-body";
    let hlen = wire.len() - payload.len();
    assert!(wire[..hlen].ends_with(b"\r\n\r\n"));
    let start = b"POST ".len();
    let end = wire[start..]
        .iter()
        .position(|byte| *byte == b' ')
        .map(|offset| start + offset)
        .expect("complete request target");
    let target = Target::parse(b"POST", &wire[start..end])
        .and_then(|plan| plan.shifted(start))
        .expect("valid absolute-form target");
    let auth = target.authority().expect("target authority");
    let path = target.path_span();
    let owner = Shared::try_copy(wire).expect("wire owner allocation");
    let ptr = owner.as_ref().as_ptr();
    let target =
        request::Target::from_span(Form::Path, path).expect("representable request target");
    let layout = Layout::new(target, Some(auth), Some(path));
    Executor((), Default::default())
        .try_clean(|driver, _: &mut (), _| {
            let binding = driver::Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = request::Seq::new(binding.sequence());
            let blen = payload.len();
            let track = Plan::new(Retention::Retained, blen, Length::Known(blen))
                .try_admit(blen, blen)
                .expect("test body admission");
            let tail = owner
                .try_clone()
                .expect("body owner reference")
                .project(hlen..wire.len())
                .expect("body range");
            let head = owner.project(0..hlen).expect("head range");
            let matched = path.get(head.as_ref()).expect("request path");
            let capture = route::PathCapture::new(matched, 6..13).expect("item capture");
            let parsed =
                Parsed::<_, ParamReq<'static>>::try_bind(head, layout, [capture].into(), ())
                    .expect("request layout");
            let body = track
                .try_body(
                    segments::raw::Data::new(Shared::<resident::State<'_>>::from(tail))
                        .expect("nonempty body"),
                )
                .expect("body admission");
            let head =
                <<ParamReq<'static> as route::Schema>::Head as Read<ParamReq<'static>>>::project(
                    parsed,
                );
            let id = ids.try_next().expect("request id");
            let fields = <ParamReq<'static> as route::Own<'_>>::fields(head, id)
                .expect("retained request fields");
            let mut body = Contiguous::try_load(id, body).expect("retained request body");
            let Poll::Ready(part) = body.poll(NonZero::<usize>::MAX) else {
                unreachable!("pending")
            };
            let part = part.expect("retained body conversion");
            let req = <ParamReq<'static> as route::Own<'_>>::finish(fields, body, part, id);

            assert_eq!(req.id.as_slice(), b"item-42");
            assert_eq!(req.payload.as_slice(), payload);
            assert_eq!(
                req.id.as_slice().as_ptr(),
                ptr.wrapping_add(path.start() + 6)
            );
            assert_eq!(req.payload.as_slice().as_ptr(), ptr.wrapping_add(hlen));
        })
        .expect("identity driver scope");
}
