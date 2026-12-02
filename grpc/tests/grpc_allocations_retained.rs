use sark_grpc::Codec as _;

pub mod common;

use dope_test::alloc::Tracker;
use prost::Message;
use sark_grpc::{Code, encode::Prost};

use crate::common::messages::Packet;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn source_matches_protobuf() {
    use o3::buffer::{pool, storage};

    for len in [0, 128] {
        let packet = Packet {
            data: vec![0xa5; len],
        };
        let expected = packet.encode_to_vec();
        let mut codec = Prost::<Packet>::new();
        let mut owner = storage::Shared::new();
        let (result, (count, _)) = Tracker::usage(|| codec.encode(&packet, &mut owner));
        result.expect("protobuf must encode into shared storage");
        assert_eq!(owner.as_ref(), expected);
        assert_eq!(count, usize::from(len != 0));

        let lease = pool::Span::try_new(expected.len().max(1));
        let mut lease = lease.expect("test operation must succeed");
        lease
            .try_append(&[0xff])
            .expect("prefix fits the lease")
            .commit();
        let (result, (count, _)) = Tracker::usage(|| codec.encode(&packet, lease));
        let bytes = result.expect("test operation must succeed");
        assert_eq!(bytes.as_ref(), expected);
        assert_eq!(count, 0);
    }
}

#[test]
fn rejects_short_lease() {
    use o3::buffer::pool;

    let packet = Packet { data: vec![1; 128] };
    let created = pool::Pool::try_new(1, 130);
    let pool = created.expect("test operation must succeed");
    let acquired = pool.acquire();
    let lease = acquired.expect("fresh pool must own its lease");
    let (result, (count, _)) = Tracker::usage(|| Prost::<Packet>::new().encode(&packet, lease));
    let status = result.expect_err("short lease must reject the message");
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(count, 0);
    assert_eq!(pool.available(), 1);
}
