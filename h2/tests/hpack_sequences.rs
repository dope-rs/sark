pub mod common;

use common::protocol::{Session, session::Frame};
use sark_core::manifold::stream::Boundary;
use sark_h2::{conn::event::Event, frame::Block};
use sark_http::field::metadata::block::{Plan, Response};

#[test]
fn request_plain() {
    let cases: [[&[u8]; 3]; 2] = [
        [
            b"\x82\x86\x84\x41\x0fwww.example.com",
            b"\x82\x86\x84\xbe\x58\x08no-cache",
            b"\x82\x87\x85\xbf\x40\x0acustom-key\x0ccustom-value",
        ],
        [
            b"\x82\x86\x84\x41\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff",
            b"\x82\x86\x84\xbe\x58\x86\xa8\xeb\x10\x64\x9c\xbf",
            b"\x82\x87\x85\xbf\x40\x88\x25\xa8\x49\xe9\x5b\xa9\x7d\x7f\x89\x25\xa8\
              \x49\xe9\x5b\xb8\xe8\xb4\xbf",
        ],
    ];
    let base: [(&[u8], &[u8]); 4] = [
        (b":method", b"GET"),
        (b":scheme", b"http"),
        (b":path", b"/"),
        (b":authority", b"www.example.com"),
    ];
    let [method, scheme, path, host] = base;
    let expected: [&[(&[u8], &[u8])]; 3] = [
        &base,
        &[method, scheme, path, host, (b"cache-control", b"no-cache")],
        &[
            method,
            (b":scheme", b"https"),
            (b":path", b"/index.html"),
            host,
            (b"custom-key", b"custom-value"),
        ],
    ];
    for examples in cases {
        let mut conn = Session::<Plan>::try_connect().expect("connection");
        for (id, (wire, expected)) in [1, 3, 5]
            .into_iter()
            .zip(examples.into_iter().zip(expected))
        {
            Session::new(&mut conn)
                .assert_feed(Frame::new(id, wire).try_headers(Boundary::End, Block::End));
            let Some(Event::Head {
                head,
                boundary: Boundary::End,
                ..
            }) = Session::new(&mut conn).try_event().expect("head")
            else {
                panic!("request");
            };
            assert!(
                head.into_parts()
                    .0
                    .iter()
                    .map(|field| (field.name, field.value))
                    .eq(expected.iter().copied())
            );
        }
    }
}

#[test]
fn response_plain() {
    let cases: [[&[u8]; 3]; 2] = [
        [
            b"\x48\x03302\x58\x07private\x61\x1dMon, 21 Oct 2013 20:13:21 GMT\x6e\
              \x17https://www.example.com",
            b"\x48\x03307\xc1\xc0\xbf",
            b"\x88\xc1\x61\x1dMon, 21 Oct 2013 20:13:22 GMT\xc0\x5a\x04gzip\x77\
              \x38foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1",
        ],
        [
            b"\x48\x82\x64\x02\x58\x85\xae\xc3\x77\x1a\x4b\x61\x96\xd0\x7a\xbe\x94\
              \x10\x54\xd4\x44\xa8\x20\x05\x95\x04\x0b\x81\x66\xe0\x82\xa6\x2d\x1b\
              \xff\x6e\x91\x9d\x29\xad\x17\x18\x63\xc7\x8f\x0b\x97\xc8\xe9\xae\x82\
              \xae\x43\xd3",
            b"\x48\x83\x64\x0e\xff\xc1\xc0\xbf",
            b"\x88\xc1\x61\x96\xd0\x7a\xbe\x94\x10\x54\xd4\x44\xa8\x20\x05\x95\x04\
              \x0b\x81\x66\xe0\x84\xa6\x2d\x1b\xff\xc0\x5a\x83\x9b\xd9\xab\x77\xad\
              \x94\xe7\x82\x1d\xd7\xf2\xe6\xc7\xb3\x35\xdf\xdf\xcd\x5b\x39\x60\xd5\
              \xaf\x27\x08\x7f\x36\x72\xc1\xab\x27\x0f\xb5\x29\x1f\x95\x87\x31\x60\
              \x65\xc0\x03\xed\x4e\xe5\xb1\x06\x3d\x50\x07",
        ],
    ];
    let base: [(&[u8], &[u8]); 4] = [
        (b":status", b"302"),
        (b"cache-control", b"private"),
        (b"date", b"Mon, 21 Oct 2013 20:13:21 GMT"),
        (b"location", b"https://www.example.com"),
    ];
    let [_, cache, date, location] = base;
    let expected: [&[(&[u8], &[u8])]; 3] = [
        &base,
        &[(b":status", b"307"), cache, date, location],
        &[
            (b":status", b"200"),
            cache,
            (b"date", b"Mon, 21 Oct 2013 20:13:22 GMT"),
            location,
            (b"content-encoding", b"gzip"),
            (
                b"set-cookie",
                b"foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1",
            ),
        ],
    ];
    for examples in cases {
        let mut conn = Session::<Response>::try_connect().expect("connection");
        for (wire, expected) in examples.into_iter().zip(expected) {
            let id = Session::new(&mut conn)
                .try_open()
                .expect("stream")
                .into_u32();
            Session::new(&mut conn)
                .assert_feed(Frame::new(id, wire).try_headers(Boundary::End, Block::End));
            let Some(Event::Head {
                head,
                boundary: Boundary::End,
                ..
            }) = Session::new(&mut conn).try_event().expect("head")
            else {
                panic!("response");
            };
            assert!(
                head.into_parts()
                    .0
                    .iter()
                    .map(|field| (field.name, field.value))
                    .eq(expected.iter().copied())
            );
        }
    }
}
