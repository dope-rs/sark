pub mod common;

use common::fields::{self, ENTRIES};
use o3::buffer::write;
use sark_h1::wire::{
    output::{self, Headers},
    response::{Writer, framing::Length},
};
use sark_http::payload::response::dispatch::route;
use sark_http::{
    field::{self, storage::Lower},
    literal,
    payload::{
        compress::{Compression as _, Gzip},
        response::status::Code,
    },
};

struct Required;

impl route::PolicyOf for Required {
    type Stamp = <() as route::PolicyOf>::Stamp;
    const POLICY: route::Policy = route::Policy::new(route::Mode::RequiredGzip);
}

const HEADERS: Headers<'static, Required> = Headers::new(fields::DATE, fields::RESPONSE);

#[test]
fn fixed_scalar_capacity() {
    let source = &[b'x'; 512];
    let mut codec = Gzip::try_new().expect("gzip fixture");
    let zipped = codec.try_encode(source).expect("compressed fixture");
    let length = Length::new(zipped.len() as u64);
    let fields = [
        ENTRIES[0],
        ENTRIES[1],
        field::Entry::new(
            literal!(Lower::try_header(b"content-encoding")),
            literal!(field::Value::try_bytes(b"gzip")),
        ),
    ];
    let mut complete = [0xa5; 256];
    let mut out = write::raw::Slice::new(&mut complete);
    HEADERS
        .head::<_, ()>(
            &mut Writer::exact(out.reborrow()),
            Code::OK,
            &fields,
            zipped.len(),
        )
        .expect("complete gzip head");
    let head_len = out.len();

    for capacity in 0..=head_len {
        let mut expected = [0xa5; 256];
        let mut out = write::raw::Slice::new(&mut expected[..capacity]);
        let wanted = HEADERS
            .head::<_, ()>(
                &mut Writer::exact(out.reborrow()),
                Code::OK,
                &fields,
                zipped.len(),
            )
            .map(|()| out.len())
            .map_err(output::Error::Wire);

        let mut actual = [0xa5; 256];
        let mut out = write::raw::Slice::new(&mut actual[..capacity]);
        let mut writer = Writer::exact(out.reborrow());
        let got = HEADERS
            .fields::<usize, _>(&mut writer, Code::OK, &ENTRIES)
            .map_err(output::Error::Wire)
            .and_then(|_| HEADERS.compressed(&mut writer, &length))
            .map(|()| writer.written());
        assert_eq!(got, wanted, "capacity {capacity}");
        assert_eq!(actual, expected, "capacity {capacity}");
    }
}
