pub mod common;

use common::messages::Packet;
use dope_test::alloc::Tracker;
use o3::buffer::pool;
use prost::Message;
use sark_grpc::{Code, Codec as _, encode::Prost};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn source_matches_protobuf() {
    let mut codec = Prost::<Packet>::new();
    for len in [0, 128] {
        let packet = Packet {
            data: vec![0xa5; len],
        };
        let expected = packet.encode_to_vec();
        let sample = Tracker::begin();
        let owner = Prost::try_shared(&packet).expect("shared protobuf");
        assert_eq!(sample.finish().allocations, usize::from(len != 0));
        assert_eq!(owner.as_ref(), expected);

        let mut lease = pool::Span::try_new(expected.len().max(1)).expect("exact span");
        lease.try_append(&[0xff]).expect("prefix").commit();
        let sample = Tracker::begin();
        let bytes = codec.encode(&packet, lease).expect("replace prefix");
        assert_eq!(sample.finish().allocations, 0);
        assert_eq!(bytes.as_ref(), expected);

        if len != 0 {
            let pool = pool::Pool::try_new(1, 130).expect("short pool");
            let lease = pool.acquire().expect("single lease");
            let sample = Tracker::begin();
            let result = codec.encode(&packet, lease);
            assert_eq!(sample.finish().allocations, 0);
            std::assert_matches!(result, Err(status) if status.code() == Code::ResourceExhausted);
            assert_eq!(pool.available(), 1);
        }
    }
}
