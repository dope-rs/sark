pub mod common;

use common::{
    GROUP,
    fields::{
        self, COMPRESSED, Counted, ENTRIES, GROUP_ENCODING, GZIP, Generated, HEADERS, IDENTITY,
    },
};
use o3::buffer::write::{self, Sink as _};
use sark_h1::wire::output::{self, Headers};
use sark_h1::wire::response::{
    Count, Error, Writer,
    framing::{Framing as _, Length},
};
use sark_http::{
    field,
    payload::{
        compress::{Compression as _, Gzip},
        response::{
            Method,
            dispatch::route::{Mounted, PolicyOf},
            headers,
            status::Code,
        },
    },
};
use std::fmt::Debug;

#[test]
fn phase_error() {
    assert_eq!(
        HEADERS.content(Code::EARLY_HINTS),
        Err(output::Error::Informational(Code::EARLY_HINTS))
    );
    let headers =
        Headers::<Mounted<(), { Method::Connect as u8 }>>::new(fields::DATE, fields::RESPONSE);
    for status in [Code::OK, Code::NO_CONTENT] {
        assert_eq!(headers.content(status), Err(output::Error::Tunnel(status)));
    }
}

fn head<P: PolicyOf>(
    headers: &Headers<'_, P>,
    fields: &impl field::Source<headers::Application>,
    len: usize,
    bytes: &mut [u8],
) -> Result<usize, output::Error> {
    let mut out = write::raw::Slice::new(bytes);
    headers.head::<_, ()>(&mut Writer::exact(out.reborrow()), Code::OK, fields, len)?;
    Ok(out.len())
}

fn compressed(bytes: &mut [u8], length: &Length) -> Result<usize, output::Error> {
    let mut out = write::raw::Slice::new(bytes);
    let mut writer = Writer::exact(out.reborrow());
    COMPRESSED.fields::<usize, _>(&mut writer, Code::OK, &ENTRIES)?;
    COMPRESSED.compressed(&mut writer, length)?;
    Ok(writer.written())
}

#[test]
fn scalar_capacity() {
    let mut codec = Gzip::try_new().expect("gzip fixture");
    let len = codec
        .try_encode(&[b'x'; 512])
        .expect("compressed fixture")
        .len();
    let fields = [ENTRIES[0], ENTRIES[1], GZIP];
    let scalar = ENTRIES.iter();
    let mut scratch = [0xa5; 256];
    let plain = head(&HEADERS, &scalar, 4, &mut scratch).expect("scalar head");
    let gzip = head(&COMPRESSED, &fields, len, &mut scratch).expect("gzip head");
    let copied = scalar.copied();
    for (size, length) in [(plain, None), (gzip, Some(Length::new(len as u64)))] {
        for capacity in 0..=size {
            let mut expected = [0xa5; 256];
            let mut actual = expected;
            let scalar = &mut expected[..capacity];
            let bytes = &mut actual[..capacity];
            let (wanted, got) = match &length {
                None => (
                    head(&HEADERS, &copied, 4, scalar),
                    head(&HEADERS, &GROUP, 4, bytes),
                ),
                Some(length) => (
                    head(&COMPRESSED, &fields, len, scalar),
                    compressed(bytes, length),
                ),
            };
            assert_eq!(got, wanted, "capacity {capacity}");
            assert_eq!(got.is_ok(), capacity == size);
            assert_eq!(actual, expected, "capacity {capacity}");
        }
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
    let fields = Counted::default();
    emitted(&fields, 4, (), b"x-actual: present\r\n");
    assert_eq!(fields.0.get(), 1);
    let line = b"content-encoding: identity\r\n";
    emitted(&[IDENTITY], 256, 1usize, line);
    emitted(&GROUP_ENCODING, 256, 2usize, line);
    emitted(&Generated, 256, 1usize, line);
}

fn emitted<C: Count + Debug + PartialEq>(
    fields: &impl field::Source<headers::Application>,
    len: usize,
    count: C,
    line: &[u8],
) {
    let mut bytes = [0; 512];
    let mut out = write::raw::Slice::new(&mut bytes);
    let encoded = HEADERS
        .head::<_, C>(&mut Writer::exact(out.reborrow()), Code::OK, fields, len)
        .expect("encoded head");
    assert_eq!(encoded, count);
    assert!(
        out.into_mut()
            .windows(line.len())
            .any(|field| field == line)
    );
}
