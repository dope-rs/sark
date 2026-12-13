use std::num::NonZero;

use crate::common::{
    capacity::Fragments,
    hpack::{FIRST_DYNAMIC, GET, LATE_RESIZE, OVERSIZED_INDEXED, bound::Literal},
    protocol::{Session, session::Wire},
};
use dope_test::alloc::Tracker;
use o3::buffer::storage::Shared;
use sark_core::manifold::stream::Boundary;
use sark_h2::{
    conn::{
        Error,
        config::{Config, Settings, Validated},
        machine::Connection,
    },
    frame::numbers::ErrorCode,
    stream::Id,
};
use sark_http::field::metadata::block::Plan;
use sark_http::field::metadata::{hpack::decode, integer::PrefixedInt, strings::Encoding};

#[test]
fn refusal_avoids_scratch() {
    for (encoding, limit) in [(Encoding::Plain, 512), (Encoding::Huffman, 256)] {
        let plan = Validated::new(Config {
            local_settings: Settings {
                max_concurrent_streams: Some(0),
                max_header_list_size: Some(limit),
                ..Settings::DEFAULT
            },
            ..Config::default()
        })
        .expect("refusing server");
        for field in OVERSIZED_INDEXED {
            let literal = Literal(field).try_encode(true, encoding).expect("literal");
            for capacity in [0, 64] {
                let prefix = PrefixedInt::<5>::new(capacity).pack::<11>(0x20);
                let block = [prefix.as_ref(), &literal].concat();
                for (split, widths) in [(block.len(), &[usize::MAX, 16][..]), (16, &[usize::MAX])] {
                    let frames = Fragments::new(Id::FIRST_CLIENT, Boundary::End, &block)
                        .try_split(NonZero::new(split).expect("fragment"))
                        .expect("frames");
                    for &width in widths {
                        let mut server: Connection<Plan> = plan.open().expect("server");
                        Session::new(&mut server).try_prime().expect("preface");
                        let owners = frames
                            .iter()
                            .flat_map(|frame| frame.chunks(width))
                            .map(Shared::try_copy)
                            .collect::<Result<Vec<_>, _>>()
                            .expect("owned frames");
                        let sample = Tracker::begin();
                        for owner in owners {
                            let _ = server
                                .ingress()
                                .ingest(owner)
                                .expect("discard oversized literal");
                        }
                        assert_eq!(sample.finish().allocations, 0);
                        Wire::new(server.protocol().output().0)
                            .assert_reset(Id::FIRST_CLIENT, ErrorCode::RefusedStream);
                    }
                }
            }
        }
    }
}

fn assert_invalid(plan: Validated<Plan>, block: &[u8], width: usize, expected: decode::Error) {
    let mut server: Connection<Plan> = plan.open().expect("refusing server");
    Session::new(&mut server).try_prime().expect("preface");
    let frames = Fragments::new(Id::FIRST_CLIENT, Boundary::End, block)
        .try_split(NonZero::new(width).expect("fragment"))
        .expect("frames");
    let result = frames
        .iter()
        .try_for_each(|frame| server.ingress().ingest(frame).map(|_| ()));
    assert_eq!(result, Err(Error::Hpack(expected)));
}

#[test]
fn refused_block_errors() {
    let mut config = Config::default();
    config.local_settings.max_concurrent_streams = Some(0);
    let plan = Validated::new(config).expect("refusing server");
    let prefix = PrefixedInt::<5>::new(64).pack::<11>(0x20);
    let mut block = prefix.as_ref().to_vec();
    block.extend(
        Literal(GET[3])
            .try_encode(true, Encoding::Plain)
            .expect("authority"),
    );
    block.extend_from_slice(FIRST_DYNAMIC);
    let field = OVERSIZED_INDEXED[1];
    block.extend(
        Literal(field)
            .try_encode(true, Encoding::Huffman)
            .expect("oversized"),
    );
    let stem = block.len();
    for (suffix, expected) in [
        (FIRST_DYNAMIC, decode::Error::BadIndex),
        (LATE_RESIZE, decode::Error::LateResize),
    ] {
        block.truncate(stem);
        block.extend_from_slice(suffix);
        for width in [block.len(), 16] {
            assert_invalid(plan, &block, width, expected);
        }
    }
    block.truncate(prefix.as_ref().len());
    block.extend(Literal(field).try_bad_tail().expect("bad tail"));
    for (width, consumed, decoded) in [(block.len(), 243, 384), (16, 10, 12)] {
        assert_invalid(
            plan,
            &block,
            width,
            decode::Error::Encoding { consumed, decoded },
        );
    }
    config.local_settings.max_header_list_size = Some(256);
    let limited = Validated::new(config).expect("header list limit");
    assert_invalid(limited, &block, 16, decode::Error::BadString);
}
