pub mod common;

use o3::buffer::bytes::window::Snapshot;
use std::num::NonZero;

use dope_test::alloc::Tracker;
use o3::buffer::write::consume::Consume as _;
use sark_core::request::Wire;
use sark_h1::{
    Cursor, session,
    wire::{self, recv::BODY_CAPACITY},
};
use sark_http::{
    h1::head::line,
    request::{Form, Layout},
};

use common::head::Request;
const HEAD: &[u8] = b"POST /retain?key=value HTTP/1.1\r\nHost: local\r\nContent-Length: 1\r\n\r\n";

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retention_follows_window() {
    for (offset, capacity, buffered, expected) in [
        (0, HEAD.len(), false, 1),
        (128, 128 + HEAD.len(), true, 0),
        (128, 128 * 1024, true, 1),
    ] {
        let mut input = vec![0; capacity];
        let end = offset + HEAD.len();
        input[offset..end].copy_from_slice(HEAD);
        let mut owner = if buffered {
            let mut owner = Snapshot::<BODY_CAPACITY>::try_copy(
                &input,
                NonZero::new(capacity).expect("head capacity"),
            )
            .expect("head owner");
            owner.try_consume(offset).expect("head window");
            owner
        } else {
            Snapshot::<BODY_CAPACITY>::default()
        };
        let pointer = if buffered {
            owner.as_ref().as_ptr()
        } else {
            input[offset..end].as_ptr()
        };
        let (retained, count) = {
            let mut cursor = if buffered {
                Cursor::Buffered(&mut owner)
            } else {
                Cursor::Borrowed((&mut owner, &input[offset..end]))
            };
            let origin = line::Request::parse_with(&mut cursor, u8::MAX)
                .expect("valid request line")
                .expect("complete request line");
            let layout = Layout::try_new(
                Form::Path,
                origin.target_span(),
                None,
                Some(origin.plan().path_span()),
            )
            .expect("request target and route");
            Tracker::count(|| unsafe {
                session::raw::ReadHead::<Request, Wire, line::Parts>::retained(
                    &origin,
                    NonZero::new(HEAD.len() as u32).expect("nonempty head"),
                    layout,
                    (),
                    (),
                )
                .expect("retained head")
            })
        };
        assert_eq!(count, expected);
        assert_eq!(retained.owner().as_ref().as_ptr() == pointer, expected == 0);
        drop(owner);
        input.fill(0);
        assert_eq!(retained.owner().as_ref(), HEAD);
    }
}

#[test]
fn retains_fragmented_head() {
    let split = HEAD.len() - 2;
    let mut input = HEAD[..split].to_vec();
    let request = line::Request::parse_with(input.as_slice(), u8::MAX)
        .expect("valid request line")
        .expect("complete request line");
    let (source, usage) = Tracker::activity(|| {
        request
            .try_snapshot(NonZero::new(input.len()).expect("nonempty prefix"))
            .expect("partial head source")
    });
    assert!(usage.allocated_bytes <= split + 64);
    input.fill(0);
    let mut source = source;
    let appended =
        <Wire as wire::raw::Storage<Request, line::Parts>>::append(&mut source, &HEAD[split..])
            .expect("head suffix");
    assert_eq!(appended, &HEAD[split..]);
    let pointer = source.as_ref().as_ptr();
    let mut input = source.into_source();
    let retained = {
        let mut cursor = Cursor::Buffered(&mut input);
        let origin = line::Request::parse_with(&mut cursor, u8::MAX)
            .expect("valid request line")
            .expect("complete request line");
        let layout = Layout::try_new(
            Form::Path,
            origin.target_span(),
            None,
            Some(origin.plan().path_span()),
        )
        .expect("request target and route");
        let (retained, count) = Tracker::count(|| unsafe {
            session::raw::ReadHead::<Request, Wire, line::Parts>::retained(
                &origin,
                NonZero::new(HEAD.len() as u32).expect("nonempty head"),
                layout,
                (),
                (),
            )
            .expect("completed retained head")
        });
        assert_eq!(count, 0);
        assert_eq!(retained.owner().as_ref().as_ptr(), pointer);
        retained
    };
    assert_eq!(retained.owner().as_ref(), HEAD);
}
