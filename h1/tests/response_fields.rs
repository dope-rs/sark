pub mod common;

use std::cell::Cell;

use common::{
    GROUP,
    fields::{Counted, ENCODED_BODY, ENTRIES, GENERATED_IDENTITY, GROUP_ENCODING, HEADERS, IDENTITY},
};
use o3::buffer::write::{self, Sink as _};
use sark_h1::wire::response::{
    Error, Writer,
    framing::{Framing as _, Length},
};
use sark_http::{
    field,
    payload::response::{headers, status::Code},
};

#[test]
fn head_emits_once() {
    let count = Cell::new(0);
    let fields = Counted { emissions: &count };
    let mut bytes = [0; 512];
    let mut out = write::raw::Slice::new(&mut bytes);
    HEADERS
        .head::<_, ()>(&mut Writer::exact(out.reborrow()), Code::OK, &fields, 4)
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
    let fields = ENTRIES.iter();
    HEADERS
        .head::<_, ()>(&mut Writer::exact(out.reborrow()), Code::OK, &fields, 4)
        .expect("complete scalar head");
    let length = out.len();
    let copied = fields.copied();

    for capacity in 0..=length {
        let mut scalar = [0xa5; 256];
        let mut grouped = scalar;
        let mut left = write::raw::Slice::new(&mut scalar[..capacity]);
        let mut right = write::raw::Slice::new(&mut grouped[..capacity]);
        let first =
            HEADERS.head::<_, ()>(&mut Writer::exact(left.reborrow()), Code::OK, &copied, 4);
        let second =
            HEADERS.head::<_, ()>(&mut Writer::exact(right.reborrow()), Code::OK, &GROUP, 4);
        assert_eq!(second, first, "capacity {capacity}");
        assert_eq!(second.is_ok(), capacity == length);
        assert_eq!(grouped, scalar, "capacity {capacity}");
    }
}

#[test]
fn length_prefix() {
    for (room, used, required) in [(15, 0, 16), (18, 16, 19), (20, 19, 21)] {
        let mut bytes = [0xa5; 22];
        let mut out = write::raw::Slice::new(&mut bytes[..1 + room]);
        out.write_slice(b"x").expect("existing prefix");
        assert_eq!(
            Length::new(123).write(&mut Writer::exact(out.reborrow())),
            Err(Error::WriteCapacity {
                required,
                actual: room
            })
        );
        assert_eq!(out.into_mut(), &b"xContent-Length: 123\r\n"[..=used]);
        assert!(bytes[1 + used..].iter().all(|&byte| byte == 0xa5));
    }
}

#[test]
fn encoding() {
    recognize([IDENTITY], 1);
    recognize(GROUP_ENCODING, 2);
    recognize(GENERATED_IDENTITY, 1);
}

fn recognize(fields: impl field::Source<headers::Application>, count: usize) {
    let mut bytes = [0; 512];
    let mut out = write::raw::Slice::new(&mut bytes);
    let encoded = HEADERS
        .head::<_, usize>(
            &mut Writer::exact(out.reborrow()),
            Code::OK,
            &fields,
            ENCODED_BODY.len(),
        )
        .expect("encoded head");
    assert_eq!(encoded, count);
    assert!(
        out.into_mut()
            .windows(b"content-encoding: identity\r\n".len())
            .any(|field| field == b"content-encoding: identity\r\n")
    );
}
