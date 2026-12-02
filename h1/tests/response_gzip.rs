pub mod common;

use common::fields::{DATE, ENTRIES, RESPONSE};
use o3::buffer::write;
use sark_h1::wire::{
    output::{self, Headers, gzip, head},
    response::Writer,
};
use sark_http::{
    field,
    h1::head::response::Server,
    payload::{
        compress::{Compression as _, Gzip},
        response::{headers, status::Code},
    },
};

const HEADERS: Headers<'static> = Headers {
    value: Some(DATE),
    server: Server::Include,
    response: RESPONSE,
};

#[test]
fn fixed_scalar_capacity() {
    let source = &[b'x'; 512];
    let mut compression = Gzip::try_new().expect("gzip fixture");
    let zipped = compression.try_encode(source).expect("compressed fixture");
    let fields = [
        ENTRIES[0],
        ENTRIES[1],
        headers::Entry::new(
            field::literal!(headers::Name::try_bytes(b"content-encoding")),
            field::literal!(field::Value::try_bytes(b"gzip")),
        ),
        headers::Entry::new(
            field::literal!(headers::Name::try_bytes(b"vary")),
            field::literal!(field::Value::try_bytes(b"Accept-Encoding")),
        ),
    ];
    let mut complete = [0xa5; 256];
    let mut out = write::raw::Slice::new(&mut complete);
    head::emit_head::<_, ()>(
        &mut Writer::exact(out.reborrow()),
        HEADERS,
        Code::OK,
        &fields,
        zipped.len(),
    )
    .expect("complete gzip head");
    let head_len = out.len();

    for capacity in 0..=head_len {
        let mut expected = [0xa5; 256];
        let mut out = write::raw::Slice::new(&mut expected[..capacity]);
        let wanted = match head::emit_head::<_, ()>(
            &mut Writer::exact(out.reborrow()),
            HEADERS,
            Code::OK,
            &ENTRIES,
            source.len(),
        ) {
            Err(error) => Err(output::Error::Wire(error)),
            Ok(_) => {
                let mut out = write::raw::Slice::new(&mut expected[..capacity]);
                head::emit_head::<_, ()>(
                    &mut Writer::exact(out.reborrow()),
                    HEADERS,
                    Code::OK,
                    &fields,
                    zipped.len(),
                )
                .map(|()| out.len())
                .map_err(output::Error::Wire)
            }
        };

        let mut actual = [0xa5; 256];
        let mut out = write::raw::Slice::new(&mut actual[..capacity]);
        let mut writer = Writer::exact(out.reborrow());
        let got = match head::emit_fields(&mut writer, HEADERS, Code::OK, &ENTRIES) {
            Err(error) => Err(output::Error::Wire(error)),
            Ok(_) => {
                let prepared = gzip::staged_tail(&mut writer, HEADERS, source.len());
                match prepared {
                    Err(error) => Err(error),
                    Ok(tail) => {
                        drop(tail);
                        gzip::tail(&mut writer, HEADERS, zipped.len()).map(|()| writer.len())
                    }
                }
            }
        };
        assert_eq!(got, wanted, "capacity {capacity}");
        assert_eq!(actual, expected, "capacity {capacity}");
    }
}
