use sark_core::{http::field::metadata::block, literal};

use crate::common::{
    conn::{Connection as _, build::Fields as _, next_event},
    field::{CONNECT, EXTENDED, INVALID_PATH, REQUEST, UPPERCASE, entry},
    stream::Stream as _,
};

use crate::common;

use dope_quic::wire::stream::Id;
use sark_core::http::field::metadata::block::Connect;
use sark_core::manifold::stream::Boundary;
use sark_h3::conn::{Connection, Error, event::Event, io::Receive};

#[test]
fn isolates_bad_requests() {
    let [method, scheme, host, path] = REQUEST;
    let bad_path = entry(b":path", INVALID_PATH).expect("field bytes");
    let regular = literal!(entry(b"x-regular", b"1"));
    let ip = entry(b":authority", b"[2001:db8::1]").expect("IPv6 authority");
    let other = entry(b"host", b"[2001:0DB8::2]").expect("unequal IPv6 host");
    let mut conn =
        Connection::<_, _, block::Plan>::try_validate(Connect::Disabled).expect("connection");
    for (stream, fields) in [
        (0, &[method, scheme, host, bad_path][..]),
        (4, &[method, path][..]),
        (8, &[method, scheme, path, regular, host][..]),
        (12, &[method, scheme, ip, path, other][..]),
    ] {
        let id = Id::new(stream).expect("request stream");
        let wire = fields.try_headers().expect("request fields");
        Receive::new(&mut conn)
            .append(id, wire, Boundary::More)
            .expect("request framing");
        assert!(conn.malformed(id).expect("poll request"));
    }
    let upper = Id::new(16).expect("request stream");
    Receive::new(&mut conn)
        .append(upper, UPPERCASE, Boundary::More)
        .expect("request framing");
    assert!(conn.malformed(upper).expect("poll request"));

    let next = Id::new(20).expect("request stream");
    let valid = [
        method,
        scheme,
        entry(b":authority", b"[v1.a:B]:0443").expect("IPvFuture authority"),
        path,
        entry(b"host", b"[V1.A:b]").expect("equivalent IPvFuture host"),
        literal!(entry(b"te", b"trailers")),
    ];
    Receive::new(&mut conn)
        .append(
            next,
            valid.try_headers().expect("request fields"),
            Boundary::More,
        )
        .expect("next request");
    assert!(matches!(
        next_event(&mut conn).expect("poll next request"),
        Some(Event::Headers { message, .. }) if message.stream_id() == next.into()
    ));
}

#[test]
fn gates_connect_by_setting() {
    use sark_core::http::field::metadata::block::Form;

    let standard = CONNECT.try_headers().expect("CONNECT fields");
    let mut conn = Connection::<_, _, block::Plan>::try_validate(Connect::Disabled)
        .expect("validation connection");
    Receive::new(&mut conn)
        .append(Id::ZERO, standard, Boundary::More)
        .expect("standard CONNECT request must be admitted");
    let control = next_event(&mut conn)
        .expect("standard CONNECT event polling must succeed")
        .and_then(|event| match event {
            Event::Headers { head, .. } => Some(head.into_parts().2),
            _ => None,
        })
        .expect("standard CONNECT must produce headers with control metadata");
    assert!(control.form() == Form::Connect);

    let extended = EXTENDED.try_headers().expect("extended CONNECT fields");
    let mut disabled = Connection::<_, _, block::Plan>::try_validate(Connect::Disabled)
        .expect("validation connection");
    Receive::new(&mut disabled)
        .append(Id::ZERO, &extended, Boundary::More)
        .expect("Extended CONNECT framing");
    assert!(disabled.malformed(Id::ZERO).expect("poll request"));

    let mut enabled = Connection::<_, _, block::Plan>::try_validate(Connect::Enabled)
        .expect("validation connection");
    Receive::new(&mut enabled)
        .append(Id::ZERO, extended, Boundary::More)
        .expect("enabled Extended CONNECT request must be admitted");
    let control = next_event(&mut enabled)
        .expect("Extended CONNECT event polling must succeed")
        .and_then(|event| match event {
            Event::Headers { head, .. } => Some(head.into_parts().2),
            _ => None,
        })
        .expect("Extended CONNECT must produce headers with control metadata");
    assert!(control.form() == Form::ExtendedConnect);
}

#[test]
fn gates_outbound_connect() {
    use common::conn::build::Settings as _;
    use dope_quic::wire::varint::VarInt;
    use sark_h3::{
        conn::{
            io::Send,
            options::{Config, Protocol},
        },
        frame::Settings,
        qpack::encoder,
    };

    for enabled in [None, Some(Connect::Disabled), Some(Connect::Enabled)] {
        let mut conn = Connection::<_, _, block::Response>::with_config(Config {
            protocol: Protocol {
                extended_connect: Connect::Enabled,
                ..Protocol::default()
            },
            ..Config::default()
        })
        .expect("client");
        if let Some(enabled) = enabled {
            let peer = Settings::new(VarInt::ZERO, None, VarInt::ZERO, enabled);
            Receive::new(&mut conn)
                .append(
                    Id::new(3).expect("control stream"),
                    peer.try_wire().expect("SETTINGS"),
                    Boundary::More,
                )
                .expect("peer SETTINGS");
        }
        let result = Send::new(&mut conn).headers(Id::ZERO, EXTENDED, Boundary::More);
        if enabled == Some(Connect::Enabled) {
            assert!(result.is_ok());
        } else {
            assert_eq!(result, Err(Error::Encode(encoder::Error::ConnectDisabled)));
            assert_eq!((conn.wire_len(), conn.resident_len()), (0, 0));
            Send::new(&mut conn)
                .headers(Id::ZERO, CONNECT, Boundary::More)
                .expect("ordinary CONNECT remains valid after rejected extended CONNECT");
        }
    }
}
