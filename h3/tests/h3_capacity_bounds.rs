use crate::common::message::capacity::Capacity as _;
pub mod common;

use sark_core::manifold::lane::limits::Bound;
use sark_h3::conn::options::{Cause, Config, Error, Resource, plan};
use sark_http::payload::compress::dynamic::plan::{Error::Capacity, Pair};

#[test]
fn rejects_invalid_bounds() {
    assert_zero(
        Resource::Frame,
        Config::edited(|config| config.protocol.max_frame_bytes = 0),
    );
    assert_zero(
        Resource::Stream,
        Config::edited(|config| config.streams.capacity = 0),
    );
    assert_zero(
        Resource::Event,
        Config::edited(|c| c.ingress.event_capacity = 0),
    );
    assert_zero(
        Resource::Write,
        Config::edited(|c| c.egress.write_capacity = 0),
    );
    assert_zero(
        Resource::QpackSection,
        Config::edited(|c| c.qpack.encoder.section_capacity = 0),
    );
    assert_zero(
        Resource::OutboundByte,
        Config::edited(|c| c.egress.wire_bytes = 0),
    );
    assert_zero(
        Resource::OutboundResidentByte,
        Config::edited(|c| c.egress.resident_bytes = 0),
    );
    assert_zero(
        Resource::InboundByte,
        Config::edited(|c| c.ingress.retained_bytes = 0),
    );
    assert_zero(
        Resource::InboundSegment,
        Config::edited(|c| c.ingress.retained_segments = 0),
    );

    for resource in [
        Resource::Write,
        Resource::OutboundByte,
        Resource::OutboundResidentByte,
    ] {
        let config = Config::edited(|config| match resource {
            Resource::Write => config.egress.write_capacity = 1,
            Resource::OutboundByte => config.egress.wire_bytes = 1,
            Resource::OutboundResidentByte => config.egress.resident_bytes = 1,
            _ => panic!("fixture egress resource"),
        });
        assert!(matches!(
            plan::Config::new(config),
            Err(Error::Limit(Bound::Below {
                resource: actual,
                actual: 1,
                minimum: 2
            })) if actual == resource
        ));
    }

    assert!(matches!(
        plan::Config::new(Config::edited(
            |c| c.ingress.field_section_bytes = usize::MAX
        )),
        Err(Error::Capacity {
            resource: Resource::FieldSection,
            requested: usize::MAX,
            error: Cause::Wire
        })
    ));
    assert!(matches!(
        plan::Config::new(Config::edited(|c| c.streams.capacity = usize::MAX)),
        Err(Error::Limit(Bound::Map { resource: Resource::Stream, error }))
            if error.requested() == usize::MAX
    ));
    let encoder = usize::MAX;
    let decoder = (1_usize << 62) - 1;
    assert!(matches!(
        plan::Config::new(Config::edited(|c| c.qpack.encoder.table_bytes = encoder)),
        Err(Error::Tables(Pair::Encoder {
            requested,
            error: Capacity { actual, maximum }
        })) if requested == encoder && actual == encoder && maximum < actual
    ));
    assert!(matches!(
        plan::Config::new(Config::edited(|c| c.qpack.decoder.table_bytes = decoder)),
        Err(Error::Tables(Pair::Decoder {
            requested,
            error: Capacity { actual, maximum }
        })) if requested == decoder && actual == decoder && maximum < actual
    ));
    assert!(matches!(
        plan::Config::new(Config::edited(|c| c.ingress.retained_segments = usize::MAX)),
        Err(Error::Limit(Bound::Mul {
            resource: Resource::InboundSegment,
            left: usize::MAX,
            right: 2
        }))
    ));

    let bad = Config::edited(|config| {
        config.streams.capacity = 1;
        config.qpack.decoder.blocked_streams = 2;
    });
    assert!(matches!(
        plan::Config::new(bad),
        Err(Error::Exceeds {
            resource: Resource::BlockedStream,
            limit: Resource::Stream,
            actual: 2,
            maximum: 1,
        })
    ));
}

fn assert_zero(resource: Resource, config: Config) {
    assert!(matches!(
        plan::Config::new(config),
        Err(Error::Limit(Bound::Zero(actual))) if actual == resource
    ));
}
