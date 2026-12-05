use std::{array, iter};

use dope_test::alloc::Tracker;
use o3::buffer::{storage, write::SpareExt as _};
use sark_http::payload::compress::{Compression, Error, Gzip, inflate};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plain_uses_no_storage() {
    let (_, allocs) = Tracker::usage(|| {
        <() as Compression>::try_new().expect("plain construction is infallible");
        assert!(().encode(b"response").is_none());
    });
    assert_eq!(allocs, (0, 0));
}

#[test]
fn fixed_capacity_boundary() {
    let mut gzip = Gzip::try_new().expect("gzip storage");
    let bytes = vec![b'x'; 262_036];
    assert!(gzip.encode(&bytes[..262_035]).is_some());
    assert!(gzip.encode(&bytes).is_none());
}

#[test]
fn required_members() {
    let mut gzip = Gzip::try_new().expect("gzip storage");
    let bytes = array::from_fn::<_, 256, _>(|index| index as u8);
    let mut state = 1_u32;
    let maximum: Vec<_> = (0..262_035)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    for original in [b"".as_slice(), b"response", &bytes, &maximum] {
        let encoded = gzip.try_encode(original).expect("required member");
        assert!(encoded.len() > original.len());
        let mut decoded = storage::Owned::try_with(original.len()).expect("decoded storage");
        let mut spare = decoded.spare();
        spare.fill(0);
        inflate::Gzip::default()
            .decode(iter::once(encoded.as_ref()), spare)
            .as_ref()
            .expect("complete gzip member");
        assert_eq!(decoded.as_ref(), original);
    }
}

#[test]
fn admission_failures() {
    assert!(matches!(().try_encode(b""), Err(Error::Unavailable)));
    let mut gzip = Gzip::try_new().expect("gzip storage");
    let held: [_; Gzip::SLOTS.get()] =
        array::from_fn(|_| gzip.try_encode(b"").expect("required member"));
    assert!(matches!(
        gzip.try_encode(&vec![b'x'; 262_036]),
        Err(Error::Input {
            actual: 262_036,
            limit: 262_035,
        })
    ));
    assert!(matches!(gzip.try_encode(b""), Err(Error::Exhausted)));
    drop(held);
    assert!(gzip.try_encode(b"").is_ok());
}

#[test]
fn reuses_released_output() {
    let mut gzip = Gzip::try_new().expect("gzip storage");
    let (_, allocs) = Tracker::usage(|| {
        let mut held: [_; Gzip::SLOTS.get()] = array::from_fn(|_| {
            let output = gzip.encode(&[b'x'; 256]);
            assert!(output.is_some());
            output
        });
        assert!(gzip.encode(&[b'x'; 256]).is_none());
        drop(held[0].take());
        assert!(gzip.encode(&[b'x'; 256]).is_some());
    });
    assert_eq!(allocs, (0, 0));
}

#[test]
fn keeps_unprofitable_plain() {
    let mut gzip = Gzip::try_new().expect("gzip storage");
    let bytes = array::from_fn::<_, 256, _>(|index| index as u8);
    let (_, allocs) = Tracker::usage(|| {
        assert!(gzip.encode(b"response").is_none());
        assert!(gzip.encode(&[b'x'; 51]).is_none());
        assert!(gzip.encode(&[b'x'; 52]).is_some());
        assert!(gzip.encode(&bytes).is_none());
        let output = gzip.encode(&[b'x'; 256]).expect("compressible body");
        assert!(output.len() < 256);
    });
    assert_eq!(allocs, (0, 0));
}
