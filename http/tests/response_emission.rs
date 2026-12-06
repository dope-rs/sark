pub mod common;

use std::{cell::Cell, num::NonZero};

use common::response::{
    self, Capture, Success,
    body::{Checked, Counted, Short},
    headers::STATIC,
    status,
};
use dope_test::alloc::Tracker;
use o3::base::Either;
use o3::buffer::{
    resident::{
        self,
        bound::{Bound as _, Limit},
    },
    segments,
    storage::{self, Shared},
    write::{consume::Error, raw::Slice},
};
use sark_http::{
    field::{self, Lower, Value},
    payload::{
        fixed::Body,
        response::{
            Body as _, Encoded, Output, Static,
            dispatch::{self, Emit},
            encoded, exact,
            headers::{Entry, Name},
            status::Code,
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn headers_stay_structured() {
    let raw = field::Name::try_bytes(b"X-Dynamic").expect("field name");
    let name = Name::new(Lower::try_from(raw).expect("normalized owner")).expect("response name");
    let (field, allocs) =
        Tracker::usage(|| Entry::new(name.borrow(), field::literal!(Value::try_bytes(b"value"))));
    assert_eq!(allocs, (0, 0));
    assert_eq!(field.name().as_ptr(), name.as_bytes().as_ptr());
    let response = Output::<_, _>::new(Code::CREATED, (STATIC, [field]), Body::new(b"body"));

    let capture = dispatch::Emit::<'_, '_, ()>::consume(response, Capture::default())
        .expect("response encoding");
    assert_eq!(capture.status(), Some(Code::CREATED));
    assert_eq!(
        capture.fields(),
        [
            (b"content-type".to_vec(), b"text/plain".to_vec()),
            (b"x-static".to_vec(), b" yes".to_vec()),
            (b"x-dynamic".to_vec(), b"value".to_vec()),
        ]
    );
    assert_eq!(capture.body(), b"body");
}

#[test]
fn retained_keeps_pointer() {
    let result = Shared::try_copy(b"retained");
    let shared = result.expect("the retained body must allocate");
    let pointer = shared.as_ref().as_ptr() as usize;
    let response = Output::<_, _>::new(Code::OK, (), shared);

    let capture = dispatch::Emit::<'_, '_, ()>::consume(response, Capture::default())
        .expect("response encoding");
    assert_eq!(capture.pointer(), Some(pointer));
}

#[test]
fn segments_remain_distinct() {
    let result = (Shared::try_copy(b"first"), Shared::try_copy(b"second"));
    assert!(
        matches!(result, (Ok(_), Ok(_))),
        "both retained segments must allocate"
    );
    let (Ok(first), Ok(second)) = result else {
        return;
    };
    let ranges = [
        first.as_ref().as_ptr_range(),
        second.as_ref().as_ptr_range(),
    ];
    let mut body: Option<segments::raw::Data<'_>> =
        segments::raw::Data::new(Shared::<resident::State<'_>>::from(first));
    segments::raw::Data::try_extend(
        &mut body,
        segments::raw::Data::new(Shared::<resident::State<'_>>::from(second))
            .expect("second segment is nonempty"),
    )
    .expect("the second segment must append");
    let response = Output::<_, _>::new(Code::OK, (), body.expect("nonempty body"));

    assert_eq!(response.body().len().get(), 11);
    assert_eq!(response.body().count().get(), 2);
    assert_eq!(response.body().as_slice(), None);
    assert!(
        response
            .body()
            .segments()
            .map(|part| part.as_ref().as_ptr_range())
            .eq(ranges)
    );

    let capture = dispatch::Emit::<'_, '_, ()>::consume(response, Capture::default())
        .expect("response encoding");
    assert_eq!(capture.body(), b"firstsecond");
    assert_eq!(capture.pointer(), None);
}

#[test]
fn result_keeps_bound() {
    type Reply<'a> = Result<Output<(), Body<'a>, Static>, Output<(), Body<'a>>>;
    assert!(matches!(
        <Reply<'_> as Emit<'_, '_, ()>>::Bound::LIMIT,
        Limit::Unbounded
    ));
    let bytes = *b"on";
    let replies: [Reply<'_>; 2] = [
        Ok(Output::new(Code::OK, (), Body::new(&bytes[..1]))),
        Err(Output::new(Code::BAD_REQUEST, (), Body::new(&bytes[1..]))),
    ];
    for (response, (status, body)) in replies
        .into_iter()
        .zip([(Code::OK, &bytes[..1]), (Code::BAD_REQUEST, &bytes[1..])])
    {
        let capture = dispatch::Emit::<'_, '_, ()>::consume(response, Capture::default())
            .expect("response encoding");
        assert_eq!(capture.status(), Some(status));
        assert_eq!(capture.body(), body);
        assert_eq!(capture.calls(), 1);
    }

    let selected: Result<Vec<u8>, Output<(), Body<'_>>> = Ok(Vec::from(&bytes[..1]));
    let capture =
        Emit::<'_, '_, Success>::consume(selected, Capture::default()).expect("declared success");
    assert_eq!(capture.status(), Some(Code::CREATED));
    assert_eq!(
        capture.fields(),
        [
            (b"content-type".to_vec(), b"text/plain".to_vec()),
            (b"x-static".to_vec(), b" yes".to_vec()),
        ]
    );
    assert_eq!((capture.body(), capture.calls()), (&bytes[..1], 1));

    let selected = Err::<Vec<u8>, _>(Output::<_, _>::new(
        Code::BAD_REQUEST,
        (),
        Body::new(&bytes[1..]),
    ));
    let capture = Emit::<'_, '_, Success>::consume(selected, Capture::default())
        .expect("error preserves its own head");
    assert_eq!(capture.status(), Some(Code::BAD_REQUEST));
    assert!(capture.fields().is_empty());
    assert_eq!((capture.body(), capture.calls()), (&bytes[1..], 1));

    type Raw = Either<Shared, Body<'static>>;
    assert!(matches!(
        <Raw as Emit<'_, '_, Success>>::Bound::LIMIT,
        Limit::Unbounded
    ));
    assert!(matches!(
        <Body<'static> as Emit<'_, '_, Success>>::Bound::LIMIT,
        Limit::AtMost(0, ())
    ));
    let shared = Shared::try_copy(b"on").expect("raw shared body");
    let pointer = shared.as_ref().as_ptr() as usize;
    let fixed = Body::new(b"on");
    let rejected = Body::new(b"no");
    let replies: [Result<Raw, Output<(), Body<'static>>>; 3] = [
        Ok(Either::Left(shared)),
        Ok(Either::Right(fixed)),
        Err(Output::new(Code::BAD_REQUEST, (), rejected)),
    ];
    for (reply, (status, bytes, fields, pointer)) in replies.into_iter().zip([
        (Code::CREATED, b"on", 2, Some(pointer)),
        (
            Code::CREATED,
            b"on",
            2,
            Some(fixed.as_slice().as_ptr() as usize),
        ),
        (
            Code::BAD_REQUEST,
            b"no",
            0,
            Some(rejected.as_slice().as_ptr() as usize),
        ),
    ]) {
        let capture = Emit::<'_, '_, Success>::consume(reply, Capture::default())
            .expect("raw selected response");
        assert_eq!(capture.status(), Some(status));
        assert_eq!((capture.body(), capture.calls()), (bytes.as_slice(), 1));
        assert_eq!(
            (capture.fields().len(), capture.pointer()),
            (fields, pointer)
        );
    }

    assert!(matches!(
        <() as Emit<'_, '_, Success>>::Bound::LIMIT,
        Limit::AtMost(0, ())
    ));
    let reply: Result<(), Output<(), Body<'_>>> = Ok(());
    let capture = Emit::<'_, '_, Success>::consume(reply, Capture::default())
        .expect("empty declared success");
    assert_eq!(capture.status(), Some(Code::CREATED));
    assert_eq!((capture.body(), capture.calls()), (b"".as_slice(), 1));
}

#[test]
fn stream_keeps_headers() {
    let value = *b"on";
    let stream = &value[..];
    let field = Entry::new(
        field::literal!(Name::try_bytes(b"x-stream")),
        Value::try_bytes(&value).expect("stream field"),
    );
    for header in [None, Some(field)] {
        let output = dispatch::Stream::new(Some(stream))
            .with_status(Code::CREATED)
            .headers(header);
        let capture = dispatch::Emit::<'_, '_, ()>::consume(output, Capture::default())
            .expect("stream response");
        assert_eq!(capture.status(), Some(Code::CREATED));
        assert!(
            capture
                .fields()
                .iter()
                .map(|(n, v)| (n.as_slice(), v.as_slice()))
                .eq(header.map(|_| (b"x-stream".as_slice(), stream)))
        );
        assert_eq!(capture.calls(), 1);
        assert!(matches!(capture.stream, Some(body) if std::ptr::eq(body, stream)));
    }
}

#[test]
fn encodes_once() {
    let encodes = Cell::new(0usize);
    let body = Counted {
        bytes: b"body",
        bound: 32,
        encodes: &encodes,
    };
    let output = Output::<_, _, Encoded<false>>::new(Code::OK, (), body);
    let capture = dispatch::Emit::<'_, '_, ()>::consume(output, Capture::default())
        .expect("response encoding");
    assert_eq!(encodes.get(), 1);
    assert_eq!(capture.status(), Some(Code::OK));
    assert_eq!(capture.body(), b"body");
}

#[test]
fn rejects_bad_bound() {
    let encodes = Cell::new(0usize);
    let body = Counted {
        bytes: b"too large",
        bound: 1,
        encodes: &encodes,
    };
    let output = Output::<_, _, Encoded<false>>::new(Code::OK, (), body);
    let result = dispatch::Emit::<'_, '_, ()>::consume(output, Capture::default());
    assert!(matches!(
        result,
        Err((response::Error::Bounded(storage::BuildError::Build(_)), _))
    ));
    let Err((response::Error::Bounded(storage::BuildError::Build(error)), capture)) = result else {
        return;
    };
    assert_eq!(
        error.into_parts(),
        (NonZero::<usize>::MIN.saturating_add(8), 1)
    );
    assert_eq!(capture.calls(), 1);
    assert_eq!(encodes.get(), 1);
}

#[test]
fn output_measures_once() {
    let bounds = Cell::new(0);
    let encodes = Cell::new(0);
    let body = Checked {
        bytes: b"body",
        bound: Ok(32),
        bounds: &bounds,
        encodes: &encodes,
    };
    let output = Output::<_, _, Encoded<false>>::new(Code::OK, (), body);
    let capture = dispatch::Emit::<'_, '_, ()>::consume(output, Capture::default())
        .expect("response encoding");
    assert_eq!((bounds.get(), encodes.get()), (1, 1));
    assert_eq!(capture.body(), b"body");
}

#[test]
fn rejection_keeps_owner() {
    let bounds = Cell::new(0);
    let encodes = Cell::new(0);
    let error = exact::Overflow {
        current: usize::MAX,
        added: NonZero::<usize>::MIN,
    };
    let body = Checked {
        bytes: b"body",
        bound: Err(error),
        bounds: &bounds,
        encodes: &encodes,
    };
    let pointer = body.bytes.as_ptr();
    assert_eq!(encoded::Source::<false>::try_limit(&body), Err(error));
    assert_eq!(body.bytes.as_ptr(), pointer);
    assert_eq!((bounds.get(), encodes.get()), (1, 0));
}

#[test]
fn admits_status_extensions() {
    let first = Code::from_u16(status::FIRST).expect("first status");
    let extend = Code::from_u16(status::EXTENSION.0).expect("extension status");
    let last = Code::from_u16(status::LAST.0).expect("last status");
    assert_eq!(first, Code::CONTINUE);
    assert_eq!(extend.as_bytes(), status::EXTENSION.1);
    assert_eq!(last.as_bytes(), status::LAST.1);
    assert_eq!(last.reason(), None);
    assert_eq!(Code::OK.reason(), Some(status::OK_REASON));
    for invalid in [status::SHORT, status::LONG] {
        let error = Code::from_u16(invalid).expect_err("outside status range");
        assert_eq!(error.actual(), invalid);
    }
}

#[test]
fn direct_underflow() {
    let mut bytes = [0xa5; 3];
    let mut out = Slice::new(&mut bytes);
    let limit = encoded::Source::<true>::try_limit(&Short).expect("exact length");
    let direct = encoded::write::<true, _, _>(
        Short,
        out.stage().body().try_limit(limit, 0).expect("exact span"),
    );
    let expected = Some(storage::BuildError::Length(Error::new(
        NonZero::<usize>::MIN.saturating_add(1),
        1,
    )));
    assert_eq!(direct.err(), expected);
    assert!(out.is_empty());
    let owned = encoded::build::<_, storage::Exact>(Short, limit);
    assert_eq!(owned.err(), expected);
    assert_eq!(bytes, [b'x', 0xa5, 0xa5]);
}
