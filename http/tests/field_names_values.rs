pub mod common;

use std::mem;

use common::{
    field::storage::Auth,
    response::headers::{OPAQUE, PRIVATE, STANDARD},
};
use dope_test::alloc::Tracker;
use sark_http::{
    field::{
        self, Name, Value,
        head::{self, headers::Known},
        metadata::block::{self, Scan},
        storage::Static,
    },
    payload::response::headers,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn admits_token_names() {
    for name in ["content-type", "x-request_id", "x!#$%&'*+-.^_`|~"] {
        assert!(Name::try_bytes(name.as_bytes()).is_ok());
    }
    assert_eq!(Name::try_bytes(b""), Err(field::Error::Empty));
    for name in [b"x bad", b"x:bad"] {
        assert_eq!(
            Name::try_bytes(name),
            Err(field::Error::InvalidByte {
                index: 1,
                byte: name[1],
            })
        );
    }
}

#[test]
fn rejects_managed_names() {
    for name in [
        "date",
        "server",
        "content-length",
        "connection",
        "transfer-encoding",
        "keep-alive",
        "proxy-connection",
        "upgrade",
        "te",
    ] {
        assert!(matches!(
            field::Lower::try_header(name.as_bytes()),
            Err(headers::Error::Managed)
        ));
    }
}

#[test]
fn validates_value_octets() {
    for byte in 0u8..=u8::MAX {
        let expected = byte == b'\t' || matches!(byte, 0x20..=0x7e | 0x80..=0xff);
        assert_eq!(
            Value::try_bytes(&[byte]).is_ok(),
            expected,
            "byte {byte:#04x}"
        );
    }
}

#[test]
fn preserves_header_owners() {
    let name = String::from("X-Trace");
    let name_ptr = name.as_ptr();
    let name = (Name::new(name)).expect("test operation must succeed");
    assert_eq!(name.as_str(), "X-Trace");
    assert_eq!(name.as_str().as_bytes().as_ptr(), name_ptr);

    let value = String::from("café\tready");
    let pointer = value.as_ptr();
    let value = (Value::new(value)).expect("test operation must succeed");
    assert_eq!(value.as_str(), "café\tready");
    assert_eq!(value.as_str().as_bytes().as_ptr(), pointer);

    let bytes = OPAQUE.to_vec();
    let pointer = bytes.as_ptr();
    let value = Value::new(bytes).expect("opaque header owner");
    assert_eq!(value.as_bytes(), OPAQUE);
    assert_eq!(value.as_bytes().as_ptr(), pointer);

    assert_eq!(mem::size_of::<Name<String>>(), mem::size_of::<String>());
    assert_eq!(mem::size_of::<Value<String>>(), mem::size_of::<String>());
    assert!(
        Name::new("bad name")
            == Err(field::Error::InvalidByte {
                index: 3,
                byte: b' '
            })
    );
    assert!(Value::new("nul\0value") == Err(field::Error::InvalidByte { index: 3, byte: 0 }));
}

#[test]
fn shares_request_names() {
    for known in [
        head::Name::Host,
        head::Name::Connection,
        head::Name::ContentLength,
        head::Name::TransferEncoding,
        head::Name::Expect,
        head::Name::AcceptEncoding,
        head::Name::Upgrade,
    ] {
        let wire = known.wire();
        assert!((head::Name::from_h1(wire)) == (Some(known)));

        let mut upper = wire.to_ascii_uppercase();
        assert!((head::Name::from_h1(&upper)) == (Some(known)));

        let semantic = Known::from_name(wire).expect("semantic H1 name");
        upper.push(b':');
        assert!(Known::from_prefix(&upper) == (Some(semantic), [].as_slice()));
        for (index, byte) in wire.iter().chain([&b':']).enumerate() {
            if !byte.is_ascii_alphabetic() {
                upper[index] ^= 0x20;
                let (matched, rest) = Known::from_prefix(&upper);
                assert!(matched.is_none() && upper.len() - rest.len() <= index);
                upper[index] ^= 0x20;
            }
        }
        for end in 0..upper.len() {
            let (matched, rest) = Known::from_prefix(&upper[..end]);
            assert!(matched.is_none() && upper[..end].ends_with(rest));
        }
    }

    assert_eq!(
        head::Name::from_h1(b"kEeP-aLiVe"),
        Some(head::Name::KeepAlive)
    );
    assert!(Known::from_name(b"kEeP-aLiVe").is_none());
    for (raw, suffix) in [
        (b"keep-alive:".as_slice(), b"-alive:".as_slice()),
        (b"conNeCtIoX:", b"X:"),
        (b"contEntXlength:", b"Xlength:"),
        (b"host-extra:", b"-extra:"),
    ] {
        assert!(Known::from_prefix(raw) == (None, suffix));
    }
    for index in 0..4 {
        let mut raw = *b"xaaa:";
        for byte in 0..=u8::MAX {
            raw[index] = byte;
            let (field, tail) = Known::from_prefix(&raw);
            assert!(field.is_none());
            assert!(
                raw[..raw.len() - tail.len()]
                    .iter()
                    .all(u8::is_ascii_alphabetic)
            );
        }
    }
    for name in [b"".as_slice(), b"hoss", b"te", b"proxy-connection"] {
        assert_eq!(head::Name::from_h1(name), None);
    }

    for (wire, expected) in [
        (b":path".as_slice(), head::Name::Path),
        (b"te", head::Name::Te),
        (b"x-route", head::Name::Regular),
        (b"keep-alive", head::Name::Invalid),
        (b"proxy-connection", head::Name::Invalid),
        (b"transfer-encoding", head::Name::Invalid),
        (b"upgrade", head::Name::Invalid),
        (b"X-UPPER", head::Name::Invalid),
    ] {
        assert_eq!(block::Name::classify(wire).head(), expected);
    }
}

#[test]
fn resumes_name_proof() {
    for (name, head) in [
        (b"".as_slice(), head::Name::Invalid),
        (b":method", head::Name::Method),
        (b":protocol", head::Name::Protocol),
        (b":unknown", head::Name::Invalid),
        (b"host", head::Name::Host),
        (b"content-length", head::Name::ContentLength),
        (b"content-lengt", head::Name::Regular),
        (b"connection", head::Name::Invalid),
        (b"x-ordinary-header", head::Name::Regular),
        (b"x-late-Upper", head::Name::Invalid),
    ] {
        let expected = block::Name::classify(name);
        assert_eq!(expected.head(), head);
        let mut scan = Scan::new();
        for split in 0..=name.len() {
            let mut resumed = scan;
            resumed.extend(&name[split..]);
            assert_eq!(resumed.finish(), expected, "name={name:?}, split={split}");
            if let Some(&byte) = name.get(split) {
                scan.push(byte);
            }
        }
    }
}

#[test]
fn standard_names_borrow() {
    for standard in STANDARD {
        let upper = standard.to_ascii_uppercase();
        for bytes in [standard.as_bytes(), upper.as_bytes()] {
            let name = Tracker::no_alloc(|| Name::try_copy(bytes)).expect("standard header name");
            assert_eq!(name.as_str(), standard);
        }
    }
    let (result, count) = Tracker::count(|| field::Name::try_copy(PRIVATE.as_bytes()));
    assert_eq!(count, 1);
    assert_eq!(result.expect("private header name").as_str(), "x-private");
}

#[test]
fn field_copy_failures() {
    use field::storage::Error;

    assert!(matches!(
        Tracker::fail_after(0, || Name::try_copy(PRIVATE.as_bytes())),
        Err(Error::Allocation(o3::alloc::Exhausted))
    ));
    assert!(matches!(
        Tracker::fail_after(0, || Value::try_copy(OPAQUE)),
        Err(Error::Allocation(o3::alloc::Exhausted))
    ));
    assert!(matches!(
        Tracker::fail_after(0, || Name::try_copy(b"")),
        Err(Error::Syntax(field::Error::Empty))
    ));
}

#[test]
fn constant_zst() {
    let name = Name::new(Static::<Auth>::new()).expect("constant field name");
    assert_eq!(name.as_str(), "Authorization");
    assert_eq!(std::mem::size_of_val(&name), 0);
}
