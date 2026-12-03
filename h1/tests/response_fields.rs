pub mod common;

use std::cell::Cell;

use common::fields::{
    Counted, DATE, ENCODED_BODY, ENTRIES, GENERATED_IDENTITY, GROUP, GROUP_ENCODING, IDENTITY,
    RESPONSE,
};
use o3::buffer::write;
use sark_h1::wire::{output::Headers, response::Writer};
use sark_http::{
    field,
    h1::head::response::Server,
    payload::response::{headers, status::Code},
};

const HEADERS: Headers<'static> = Headers {
    value: Some(DATE),
    server: Server::Include,
    response: RESPONSE,
};

#[test]
fn head_emits_once() {
    let count = Cell::new(0);
    let fields = Counted { emissions: &count };
    let mut bytes = [0; 512];
    let mut out = write::raw::Slice::new(&mut bytes);
    HEADERS
        .head::<Code, _, ()>(&mut Writer::exact(out.reborrow()), Code::OK, &fields, 4)
        .expect("response head");
    assert_eq!(count.get(), 1);
    assert!(
        out.into_mut()
            .windows(b"x-actual: present\r\n".len())
            .any(|field| field == b"x-actual: present\r\n")
    );
}

#[test]
fn grouped_capacity() {
    let mut expected = [0xa5; 256];
    let mut out = write::raw::Slice::new(&mut expected);
    HEADERS
        .head::<Code, _, ()>(&mut Writer::exact(out.reborrow()), Code::OK, &ENTRIES, 4)
        .expect("complete scalar head");
    let length = out.len();

    for capacity in 0..=length {
        let mut scalar = [0xa5; 256];
        let mut grouped = scalar;
        let mut left = write::raw::Slice::new(&mut scalar[..capacity]);
        let mut right = write::raw::Slice::new(&mut grouped[..capacity]);
        let first =
            HEADERS.head::<Code, _, ()>(&mut Writer::exact(left.reborrow()), Code::OK, &ENTRIES, 4);
        let second =
            HEADERS.head::<Code, _, ()>(&mut Writer::exact(right.reborrow()), Code::OK, &GROUP, 4);
        assert_eq!(second, first, "capacity {capacity}");
        assert_eq!(second.is_ok(), capacity == length);
        assert_eq!(grouped, scalar, "capacity {capacity}");
    }
}

#[test]
fn encoding() {
    recognize([IDENTITY]);
    recognize(GROUP_ENCODING);
    recognize(GENERATED_IDENTITY);
}

fn recognize(fields: impl field::Source<headers::Application>) {
    let mut bytes = [0; 512];
    let mut out = write::raw::Slice::new(&mut bytes);
    let encoded = HEADERS
        .head::<Code, _, bool>(
            &mut Writer::exact(out.reborrow()),
            Code::OK,
            &fields,
            ENCODED_BODY.len(),
        )
        .expect("encoded head");
    assert!(encoded);
    assert!(
        out.into_mut()
            .windows(b"content-encoding: identity\r\n".len())
            .any(|field| field == b"content-encoding: identity\r\n")
    );
}
