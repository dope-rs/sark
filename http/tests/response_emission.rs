pub mod common;

use std::{cell::Cell, num::NonZero};

use common::response::{
    self, Capture, Success,
    body::{self, Mismatch},
    headers::STATIC,
    status,
};
use dope_test::alloc::Tracker;
use o3::base::Either;
use o3::buffer::{
    resident::bound::{Bound as _, Limit},
    segments::raw::Data,
    storage::{self, Shared},
    write::{consume::Error, raw::Slice},
};
use sark_http::{
    field::{self, Lower, Value},
    literal,
    payload::{
        fixed::Body,
        response::{
            Body as _, Encoded, Output, Static,
            dispatch::{self, Emit},
            encoded, exact,
            status::Code,
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn headers_stay_structured() {
    let name = Lower::try_header(b"x-dynamic").expect("response name");
    let field = Tracker::no_alloc(|| {
        field::Entry::new(name.borrow(), literal!(Value::try_bytes(b"value")))
    });
    assert_eq!(field.name().as_ptr(), name.as_bytes().as_ptr());
    let response = Output::<_, _>::new(Code::CREATED, (STATIC, [field]), Body::new(b"body"));

    let capture = Emit::<'_, '_, ()>::consume(response, Capture::default()).expect("response");
    capture.check(Code::CREATED, b"body");
    assert_eq!(
        capture.fields,
        [
            (b"content-type".to_vec(), b"text/plain".to_vec()),
            (b"x-static".to_vec(), b" yes".to_vec()),
            (b"x-dynamic".to_vec(), b"value".to_vec()),
        ]
    );
}

#[test]
fn retained_keeps_pointer() {
    let shared = Shared::try_copy(b"retained").expect("retained body");
    let pointer = shared.as_ref().as_ptr() as usize;
    let response = Output::<_, _>::new(Code::OK, (), shared);

    let capture = Emit::<'_, '_, ()>::consume(response, Capture::default()).expect("response");
    assert_eq!(capture.pointer, Some(pointer));
}

#[test]
fn segments_remain_distinct() {
    let owners = [b"fi".as_slice(), b"rst", b"se", b"cond"]
        .map(|bytes| Shared::try_copy(bytes).expect("retained segment"));
    let ranges = owners.each_ref().map(|part| part.as_ref().as_ptr_range());
    let [a, b, c, d]: [Data<'_>; 4] =
        owners.map(|part| Data::new(part.into()).expect("nonempty segment"));
    let [mut body, tail] = [[a, b], [c, d]].map(|[first, second]| {
        let mut pair = Some(first);
        Data::try_extend(&mut pair, second).expect("segment pair");
        pair
    });
    Data::try_extend(&mut body, tail.expect("nonempty tail")).expect("join pairs");
    let response = Output::<_, _>::new(Code::OK, (), body.expect("nonempty body"));

    assert_eq!(response.body().len().get(), 11);
    assert_eq!(response.body().count().get(), 4);
    assert_eq!(response.body().as_slice(), None);
    assert!(
        response
            .body()
            .segments()
            .map(|part| part.as_ref().as_ptr_range())
            .eq(ranges)
    );

    let capture = Emit::<'_, '_, ()>::consume(response, Capture::default()).expect("response");
    capture.check(Code::OK, b"firstsecond");
    assert_eq!(capture.pointer, None);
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
        let capture = Emit::<'_, '_, ()>::consume(response, Capture::default()).expect("response");
        capture.check(status, body);
    }

    let selected: Result<Vec<u8>, Output<(), Body<'_>>> = Ok(Vec::from(&bytes[..1]));
    let capture =
        Emit::<'_, '_, Success>::consume(selected, Capture::default()).expect("declared success");
    capture.check(Code::CREATED, &bytes[..1]);
    assert_eq!(
        capture.fields,
        [
            (b"content-type".to_vec(), b"text/plain".to_vec()),
            (b"x-static".to_vec(), b" yes".to_vec()),
        ]
    );

    let selected = Err::<Vec<u8>, _>(Output::<_, _>::new(
        Code::BAD_REQUEST,
        (),
        Body::new(&bytes[1..]),
    ));
    let capture = Emit::<'_, '_, Success>::consume(selected, Capture::default())
        .expect("error preserves its own head");
    capture.check(Code::BAD_REQUEST, &bytes[1..]);
    assert!(capture.fields.is_empty());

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
    let pointer = shared.as_ref().as_ptr();
    let fixed = b"on";
    let rejected = b"no";
    let error = Output::<_, _>::new(Code::BAD_REQUEST, (), Body::new(rejected));
    for (reply, status, bytes, fields, pointer) in [
        (Ok(Either::Left(shared)), Code::CREATED, fixed, 2, pointer),
        (
            Ok(Either::Right(Body::new(fixed))),
            Code::CREATED,
            fixed,
            2,
            fixed.as_ptr(),
        ),
        (
            Err(error),
            Code::BAD_REQUEST,
            rejected,
            0,
            rejected.as_ptr(),
        ),
    ] {
        let capture = Emit::<'_, '_, Success>::consume(reply, Capture::default())
            .expect("raw selected response");
        capture.check(status, bytes);
        assert_eq!(capture.fields.len(), fields);
        assert_eq!(capture.pointer, Some(pointer as usize));
    }

    assert!(matches!(
        <() as Emit<'_, '_, Success>>::Bound::LIMIT,
        Limit::AtMost(0, ())
    ));
    let reply: Result<(), Output<(), Body<'_>>> = Ok(());
    let capture = Emit::<'_, '_, Success>::consume(reply, Capture::default())
        .expect("empty declared success");
    capture.check(Code::CREATED, b"");
}

#[test]
fn stream_keeps_headers() {
    let value = *b"on";
    let stream = &value[..];
    let field = field::Entry::new(
        literal!(Lower::try_header(b"x-stream")),
        Value::try_bytes(&value).expect("stream field"),
    );
    for header in [None, Some(field)] {
        let output = dispatch::Stream::new(Some(stream))
            .with_status(Code::CREATED)
            .headers(header);
        let capture =
            Emit::<'_, '_, ()>::consume(output, Capture::default()).expect("stream response");
        assert_eq!(capture.status, Some(Code::CREATED));
        assert!(
            capture
                .fields
                .iter()
                .map(|(n, v)| (n.as_slice(), v.as_slice()))
                .eq(header.map(|_| (b"x-stream".as_slice(), stream)))
        );
        assert_eq!(capture.calls, 1);
        assert!(matches!(capture.stream, Some(body) if std::ptr::eq(body, stream)));
    }
}

#[test]
fn rejects_bad_bound() {
    let encodes = Cell::new(0usize);
    let body = body::Body {
        bytes: b"too large",
        bound: 1usize,
        encodes: &encodes,
    };
    let output = Output::<_, _, Encoded<false>>::new(Code::OK, (), body);
    let result = Emit::<'_, '_, ()>::consume(output, Capture::default());
    assert!(matches!(
        result,
        Err((response::Error::Bounded(storage::BuildError::Build(error)), capture))
            if error.into_parts() == (NonZero::<usize>::MIN.saturating_add(8), 1)
                && capture.calls == 1
    ));
    assert_eq!(encodes.get(), 1);
}

#[test]
fn output_measures_once() {
    let error = exact::Overflow {
        current: usize::MAX,
        added: NonZero::<usize>::MIN,
    };
    for bound in [Ok(32), Err(error)] {
        let bounds = Cell::new(0);
        let encodes = Cell::new(0);
        let body = body::Body {
            bytes: b"body",
            bound: (bound, &bounds),
            encodes: &encodes,
        };
        let output = Output::<_, _, Encoded<false>>::new(Code::OK, (), body);
        let result = Emit::<'_, '_, ()>::consume(output, Capture::default());
        assert_eq!(bounds.get(), 1);
        assert_eq!(encodes.get(), usize::from(bound.is_ok()));
        match bound {
            Ok(_) => result.expect("response").check(Code::OK, b"body"),
            Err(expected) => {
                let (cause, sink) = result.err().expect("size");
                assert!(matches!(cause, response::Error::Size(actual) if actual == expected));
                sink.check(Code::OK, b"");
            }
        }
    }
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
        assert!(Code::from_u16(invalid).is_err());
    }
}

#[test]
fn borrowed_fallback() {
    use encoded::Prepared as _;

    let error = storage::BuildError::Build(Error::new(NonZero::<usize>::MIN.saturating_add(1), 1));
    for (limit, expected) in [(3, Ok(b"ok".as_slice())), (1, Err(&error))] {
        for accept in [false, true] {
            let attempts = Cell::new(0);
            let encodes = Cell::new(0);
            let borrowed = Cell::new(0);
            let result = body::Body {
                bytes: b"ok",
                bound: (limit, &attempts, accept.then_some(&borrowed)),
                encodes: &encodes,
            }
            .build();
            assert_eq!(attempts.get(), 1);
            assert_eq!(
                (encodes.get(), borrowed.get()),
                if accept { (0, 1) } else { (1, 0) }
            );
            assert_eq!(result.as_deref(), expected);
        }
    }
}

#[test]
fn direct_underflow() {
    use encoded::Prepared as _;

    let mut bytes = [0xa5; 3];
    let mut out = Slice::new(&mut bytes);
    let (limit, short) = encoded::Source::<true>::try_prepare(Mismatch(b""))
        .unwrap_or_else(|_| panic!("exact length"))
        .into_parts();
    let direct = Encoded::<true>.write(
        short,
        out.stage().body().try_limit(limit, 0).expect("exact span"),
    );
    let expected = Some(storage::BuildError::Length(Error::new(
        NonZero::<usize>::MIN.saturating_add(1),
        1,
    )));
    assert_eq!(direct.err(), expected);
    assert!(out.is_empty());
    let owned = Encoded::<true>.build(Mismatch(b""), limit);
    assert_eq!(owned.err(), expected);
    let bounded = Encoded::<false>
        .build(Mismatch(b""), limit)
        .expect("bounded body");
    assert_eq!(bounded.as_ref(), b"x");
    assert_eq!(bytes, [b'x', 0xa5, 0xa5]);
}

#[test]
fn direct_overflow() {
    let mut bytes = *b"!__!";
    let direct = Encoded::<true>.write(Mismatch(b"yzw"), Slice::new(&mut bytes[1..3]));
    let error = Error::new(NonZero::new(3).expect("fragment"), 1);
    assert_eq!(direct, Err(storage::BuildError::Build(error)));
    assert_eq!(&bytes, b"!x_!");
}
