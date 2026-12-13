pub mod common;

use common::hpack::GET;
use sark_h2::hpack::encode::Encoder;
use sark_http::field::metadata::integer::PrefixedInt;

#[test]
fn encoder_updates() {
    for (capacity, changes, expected, fields) in [
        (4096, &[1024][..], &[1024][..], &GET[..0]),
        (4096, &[1024, 2048], &[1024, 2048], &GET[..0]),
        (4096, &[1024, 2048], &[1024, 2048], &GET[3..]),
        (128, &[16, usize::MAX], &[16, 128], &GET[..0]),
    ] {
        let mut encoder = Encoder::try_new(capacity).expect("encoder");
        assert_eq!(
            (encoder.capacity(), encoder.max_size()),
            (capacity, capacity)
        );
        let mut block = Vec::new();
        if !fields.is_empty() {
            encoder
                .try_encode(fields.iter().copied(), &mut block)
                .expect("prime");
            block.clear();
        }
        for &size in changes {
            encoder.set_max_size(size);
        }
        assert_eq!(encoder.capacity(), capacity);
        assert_eq!(Some(&encoder.max_size()), expected.last());
        encoder
            .try_encode(fields.iter().copied(), &mut block)
            .expect("encode");
        let mut tail = block.as_slice();
        for &size in expected {
            assert_eq!(tail[0] & 0xe0, 0x20);
            assert_eq!(
                PrefixedInt::<5>::take(&mut tail).expect("update").get(),
                size as u64
            );
        }
        assert_eq!(
            tail,
            if fields.is_empty() {
                &[][..]
            } else {
                &[0xbe][..]
            }
        );
    }
}
