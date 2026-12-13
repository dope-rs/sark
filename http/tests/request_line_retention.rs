pub mod common;

use std::num::NonZero;

use common::head::{self, budget};
use dope_test::alloc::Tracker;
use o3::{
    buffer::{bytes::window::Snapshot, raw::Source, write::Sink as _},
    mem::Rejected,
};
use sark_http::{
    h1::head::{
        Boundary, Limit, ParseError,
        line::{self, Request},
        request::{Parts, scan},
    },
    method::Known,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn fields<S: Source>(mut state: scan::State<S>) -> scan::Progress<S> {
    for _ in 0..2 {
        state.read::<()>().expect("head").expect("field");
    }
    assert!(state.read::<()>().expect("head").is_none());
    state.finish()
}

fn retry<S: Source>(line: Request<S>, limit: Limit) -> Parts<S> {
    let end = line.end();
    let (line, error) = scan::State::try_line(line, Limit::DEFAULT.with_bytes(end - 1))
        .err()
        .expect("line limit")
        .into_parts();
    assert_eq!(
        error,
        ParseError::Boundary(Boundary::TooLarge {
            actual: end,
            limit: end - 1,
        }),
    );
    let state = scan::State::try_line(line, limit)
        .map_err(Rejected::discard)
        .expect("fields");
    let scan::Progress::Complete(head) = fields(state) else {
        panic!("incomplete head");
    };
    head
}

#[test]
fn continues_line() {
    let input = budget::REQUEST;
    let line = Request::parse_with(input, Known::Post.bit())
        .expect("line")
        .expect("complete");
    assert_eq!(retry(line, Limit::DEFAULT).bytes().as_ptr(), input.as_ptr());

    for (methods, matched) in [
        (Known::Get.bit(), Some(Known::Get)),
        (Known::Post.bit(), None),
    ] {
        let mut source = Snapshot::<256>::new();
        source.write_slices([input, input]).expect("input");
        let pointer = source.as_ref().as_ptr();
        let line = Request::parse_with(source, methods)
            .expect("line")
            .expect("complete");
        assert_eq!(line.request().matched(), matched);
        assert_eq!(line.request().method().as_ptr(), pointer);
        let route = retry(line, Limit::DEFAULT.with_bytes(input.len())).into_route();
        assert_eq!(route.as_ref().bytes().as_ptr(), pointer);
        assert_eq!(route.as_ref().body(), input);
    }
}

fn partial<S: Source>(source: S) -> scan::State<S> {
    let line = Request::parse(source).expect("line").expect("complete");
    let state = scan::State::try_line(line, Limit::DEFAULT)
        .map_err(Rejected::discard)
        .expect("fields");
    let scan::Progress::More(state) = fields(state) else {
        panic!("expected partial head");
    };
    state
}

#[test]
fn retains_scanned_fields() {
    let (prefix, suffix) = budget::REQUEST.split_at(budget::REQUEST.len() - 2);
    let state = partial(prefix);
    let capacity = NonZero::new(budget::REQUEST.len()).expect("capacity");
    let (copied, allocs) = Tracker::count(|| {
        let target = Snapshot::<256>::try_copy(&[], capacity).expect("owner");
        state.try_copy(target).ok().expect("copy")
    });
    assert_eq!(allocs, 1);
    let mut source =
        Snapshot::<256>::try_copy(&[], NonZero::new(128).expect("capacity")).expect("owner");
    source.write_slice(prefix).expect("prefix");
    let pointer = source.as_ref().as_ptr();
    let copy = copied.as_ref().as_ptr();
    for (mut state, start) in [(copied, copy), (partial(source), pointer)] {
        state.try_extend(suffix).expect("suffix");
        assert!(state.read::<()>().expect("head").is_none());
        let scan::Progress::Complete(head) = state.finish() else {
            panic!("incomplete head");
        };
        assert_eq!(head.as_ref().bytes(), budget::REQUEST);
        assert_eq!(head.as_ref().bytes().as_ptr(), start);
    }
}

#[test]
fn rejects_split_version() {
    let input = head::ESCAPED_REQUEST_LINE;
    let mut source = Snapshot::<256>::new();
    source
        .write_slices([&input[..input.len() - 4], &input[input.len() - 2..]])
        .expect("input");
    assert_eq!(
        Request::parse(source.as_ref()).err(),
        Some(line::error::Request::Syntax)
    );
}
