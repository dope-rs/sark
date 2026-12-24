use sark::{head, reply, request};
use std::time;

/// the head of a call with these lines in it
fn asked(lines: &[u8]) -> head::Head<'_> {
    use sark::{Verb, head::Lines, request::Target};
    let target = Target {
        path: b"/",
        query: b"",
    };
    let mut asked = head::Head::new(lines, Verb::Post, target);
    asked.lines = Lines::new(lines);
    asked
}

/// a call whose messages have at most `limit` bytes, and the time that it has left
fn open(
    head: &head::Head<'_>,
    limit: usize,
) -> Result<(sark_grpc::Call, Option<time::Duration>), sark_grpc::Status> {
    use sark_grpc::Refused;
    let slots = head.read::<sark_grpc::Call>();
    let open = sark_grpc::Call::open(reply::Wire::Two, request::Body::new(b""), slots, limit);
    open.map_err(|refused| match refused {
        Refused::Call(status) => status,
        Refused::Page(refusal) => refusal.into(),
    })
}

/// what a method is asked by this body, or the number of the refusal
fn take<T: prost::Message + Default>(lines: &[u8], limit: usize, body: &[u8]) -> Result<T, u8> {
    let head = asked(lines);
    let taken = open(&head, limit).and_then(|(call, _)| {
        let ask = request::Request::new(&head, request::Body::new(body), &None);
        sark_grpc::Method::<T, T>::new("/").take(call, &ask)
    });
    taken.map_err(|status| status.code() as u8)
}

#[test]
fn unary() {
    assert_eq!(take(b"", 2, b"\0\0\0\0\x02\x08\x37"), Ok(55));
    assert_eq!(take(b"", 2, &[0; 5]), Ok(0));
    for (bytes, code) in [
        (&[][..], 13),
        (&[0; 4], 13),
        (&[2, 0, 0, 0, 0], 13),
        (&[0, 0, 0, 0, 3], 8),
        (&[0, 0, 0, 0, 2, 8], 13),
        (&[0, 0, 0, 0, 1, 8], 13),
        (&[0; 6], 12),
        (&[0; 10], 12),
        (&[1, 0, 0, 0, 0], 13),
    ] {
        assert_eq!(take::<u32>(b"", 2, bytes), Err(code), "{bytes:?}");
    }
}

#[test]
fn gzip() {
    const GZIP: &[u8] = b"grpc-encoding:gzip\n";
    let bytes = b"\x01\0\0\0\x16\x1f\x8b\x08\0\0\0\0\0\x02\xff\xe30\x07\0\xf8=\xbd1\x02\0\0\0";
    assert_eq!(take(GZIP, 26, bytes), Ok(55));
    assert_eq!(take(GZIP, 26, &[0; 5]), Ok(0));
    let large = b"\x01\0\0\0\x19\x1f\x8b\x08\0\0\0\0\0\x02\xff\xe3rH\xa4\x10\0\0v\xf2[\x04B\0\0\0";
    assert_eq!(take::<String>(GZIP, 26, large), Err(8));
    for bad in [&[1, 0, 0, 0, 1, 0][..], &[1, 0, 0, 0, 0]] {
        assert_eq!(take::<u32>(GZIP, 26, bad), Err(13), "{bad:?}");
    }
}

/// a message that a page keeps while it waits has its room by its size once it is unpacked, a short one asks for none
#[test]
fn room() {
    const PACKED: &[u8] =
        b"\x01\0\0\0\x19\x1f\x8b\x08\0\0\0\0\0\x02\xff\xe3rH\xa4\x10\0\0v\xf2[\x04B\0\0\0";
    let plain = |size: u8| {
        [
            &[0, 0, 0, 0, size + 2, 10, size][..],
            &vec![b'y'; size.into()],
        ]
        .concat()
    };
    for (body, room, want) in [
        (&plain(30)[..], 0, Ok(0)),
        (&plain(31), 1055, Err(14)),
        (&plain(31), 1056, Ok(0)),
        (&plain(100), 10_000, Ok(10_000 - 32 * 102)),
        (PACKED, 2111, Err(14)),
        (PACKED, 3000, Ok(3000 - 32 * 66)),
    ] {
        let head = asked(b"grpc-encoding:gzip\n");
        let mut ask = request::Request::new(&head, request::Body::new(body), &None);
        ask.room = room.into();
        let taken = open(&head, 1000)
            .and_then(|(call, _)| sark_grpc::Method::<String, String>::new("/").take(call, &ask));
        let left = taken.map(|_text| ask.room.get());
        let left = left.map_err(|status| status.code() as u8);
        assert_eq!(left, want, "{} in {room}", body.len());
    }
}

#[test]
fn coding() {
    use sark::reply::{Headers as _, Lines, Sheet};
    let error = open(&asked(b"grpc-encoding:br\n"), 10).err();
    let error = error.expect("no br");
    assert_eq!(error.code() as u8, 12);
    let mut out = Sheet::default();
    error.write(&mut Lines::new(reply::Wire::One, &mut out));
    let last = b"grpc-accept-encoding: gzip,identity\r\n";
    assert!(out.text().ends_with(last));
}

#[test]
fn timeout() {
    let read = |lines: &str| {
        let open = open(&asked(lines.as_bytes()), 0);
        open.map(|open| open.1)
            .map_err(|status| status.code() as u8)
    };
    assert_eq!(read(""), Ok(None));
    for (value, left) in [
        ("1H", time::Duration::from_secs(3600)),
        ("2M", time::Duration::from_secs(120)),
        ("3S", time::Duration::from_secs(3)),
        ("4m", time::Duration::from_millis(4)),
        ("5u", time::Duration::from_micros(5)),
        ("6n", time::Duration::from_nanos(6)),
        ("99999999H", time::Duration::from_secs(359999996400)),
    ] {
        assert_eq!(read(&format!("grpc-timeout:{value}\n")), Ok(Some(left)));
    }
    for value in [
        "",
        "H",
        "123456789u",
        "+1S",
        "1s",
        "1",
        "1S\ngrpc-timeout:2S",
    ] {
        assert_eq!(read(&format!("grpc-timeout:{value}\n")), Err(3), "{value}");
    }
    // a time that is up when it is said
    for value in ["0n", "0S", "00000000H"] {
        assert_eq!(read(&format!("grpc-timeout:{value}\n")), Err(4), "{value}");
    }
}
