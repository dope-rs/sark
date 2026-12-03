use sark::core::body::flow;
use std::{mem::MaybeUninit, num::NonZero, task::Poll};

use dope::core::driver::{self, schedule::ready::task::owner};
use dope_test::scope;
use o3::{buffer::{resident, segments, storage::Shared}, mem::slot};
use sark::{
    core::{
        body::admit::Finished,
        route,
    },
    http::{
        h1::target::Target,
        request,
        request::{Form, Layout},
    },
    request::Head,
};

pub mod common;

use common::router::{ParamReq, ParamReqParamsRaw};
use sark::core::body::admit::{Length, Plan, Retention};

#[test]
fn retained_metadata() {
    use sark::core::{request::raw::{Parsed, Read}, route::raw::PathCapture};

    let wire = b"POST http://origin.example/echo/item-42?q=1 HTTP/1.1\r\nHost: ignored.example\r\nContent-Length: 13\r\n\r\nborrowed-body";
    let hlen = wire
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|offset| offset + 4)
        .expect("complete request head");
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
    let mut reports = Vec::new();
    scope::Driver::new(Default::default()).run(
        (),
        scope::Run::new(|_, mut session| {
            let driver = session.driver();
            let binding = driver::Binding::new(
                driver.driver_ref().timer(),
                owner::Capacity::new(NonZero::<u32>::MIN),
            );
            let ids = request::Seq::new(binding.sequence());
            let blen = wire.len() - hlen;
            let track = Plan::new(Retention::Retained, blen, Length::Known(blen))
                .try_admit(blen, blen)
                .expect("test body admission");
            let request = owner;
            let tail = request
                .try_clone()
                .expect("body owner reference")
                .project(hlen..wire.len())
                .expect("body range");
            let head = Head::bind(request.project(0..hlen).expect("head range"), layout)
                .expect("request layout");
            let body = track.try_body(segments::raw::Data::new(Shared::<resident::State<'_>>::from(tail)).expect("nonempty body"))
                .expect("body admission");
            // SAFETY: this head retains the validated wire; ParamReq has no headers,
            // and its only capture is `item-42` at 6..13 within `/echo/item-42`.
            let parsed = unsafe {
                Parsed::<_, ParamReq<'static>>::new(
                    head,
                    <ParamReqParamsRaw as route::Params>::from_match((PathCapture::new(6, 13),)),
                    (),
                )
            };
            let head = <<ParamReq<'static> as route::Schema>::Head as
                Read<ParamReq<'static>>>::project(parsed);
            let mut storage = MaybeUninit::uninit();
            let id = ids.try_next().expect("request id");
            let fields = <ParamReq<'static> as route::Own<'_>>::fields(head, id)
                .expect("retained request fields");
            let mut body = flow::raw::Body::<
                <ParamReq<'static> as route::Own<'_>>::Codec, (), (), Finished, _,
            >::buffered(
                slot::raw::Vacant::new(&mut storage),
                <<ParamReq<'static> as route::Own<'_>>::Codec as flow::raw::Codec<'_>>::context(id),
                body,
            ).expect("retained request body");
            let part = match body.get_mut().poll(NonZero::<usize>::MAX) {
                Poll::Ready(output) => Some(output),
                Poll::Pending => None,
            }.expect("non-JSON request must be immediately ready")
                .expect("retained body conversion");
            let output =
                <<ParamReq<'static> as route::Own<'_>>::Codec as flow::raw::Codec<'_>>::finish(body, part);
            let req = <ParamReq<'static> as route::Own<'_>>::finish(fields, output, blen, id);

            assert_eq!(req.id.as_slice(), b"item-42");
            assert_eq!(req.payload.as_slice(), b"borrowed-body");
            assert_eq!(
                req.id.as_slice().as_ptr(),
                ptr.wrapping_add(path.start() + 6)
            );
            assert_eq!(req.payload.as_slice().as_ptr(), ptr.wrapping_add(hlen));
        }),
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(scope::Error::cause)
                .expect("identity driver scope");
        },
    );
    assert!(
        reports.is_empty(),
        "unexpected identity-scope I/O: {reports:?}"
    );
}
