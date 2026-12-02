pub mod common;

use std::num::NonZero;

use dope_test::alloc::Tracker;
use o3::buffer::View;
use sark_core::request::raw::Wire;
use sark_h1::{
    Input,
    wire::{head::Storage, recv::Buffer},
};
use sark_http::h1::head::line;

type Request = common::head::Request;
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
        let owner = buffered.then(|| {
            Buffer::try_copy(&input, NonZero::new(capacity).expect("head capacity"))
                .expect("head owner")
        });
        let head: sark_h1::View<'_> = match &owner {
            Some(owner) => {
                Input::Buffered(View::new(owner).try_get(offset..end).expect("head window"))
            }
            None => Input::Borrowed(&input[offset..end]),
        };
        let pointer = head.as_slice().as_ptr();
        let (retained, allocations) = Tracker::count(|| {
            <Wire as Storage<Request, line::Parts>>::retain(
                head,
                NonZero::new(HEAD.len() as u32).expect("nonempty head"),
            )
            .expect("retained head")
        });
        assert_eq!(allocations, expected);
        assert_eq!(retained.as_ref().as_ptr() == pointer, expected == 0);
        drop(owner);
        input.fill(0);
        assert_eq!(retained.as_ref(), HEAD);
    }
}

#[test]
fn retains_fragmented_head() {
    let split = HEAD.len() - 2;
    let mut input = HEAD[..split].to_vec();
    let request = common::head::parsed(&input, u8::MAX);
    let (source, usage) = Tracker::activity(|| {
        <Wire as Storage<Request, line::Parts>>::capture(
            &request.request(),
            NonZero::new(input.len()).expect("nonempty prefix"),
        )
        .expect("partial head source")
    });
    assert!(usage.allocated_bytes <= split + 64);
    input.fill(0);
    let mut source = source;
    let appended = <Wire as Storage<Request, line::Parts>>::append(&mut source, &HEAD[split..])
        .expect("head suffix");
    assert_eq!(appended, &HEAD[split..]);
    let pointer = source.as_ref().as_ptr();
    let (retained, allocations) = Tracker::count(|| {
        <Wire as Storage<Request, line::Parts>>::retain(
            <Wire as Storage<Request, line::Parts>>::loan(&source),
            NonZero::new(HEAD.len() as u32).expect("nonempty head"),
        )
        .expect("completed retained head")
    });
    assert_eq!(allocations, 0);
    assert_eq!(retained.as_ref().as_ptr(), pointer);
    drop(source);
    assert_eq!(retained.as_ref(), HEAD);
}
