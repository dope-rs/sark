use o3::buffer::{Residency as _, storage};
use sark_ws::frame;

#[test]
fn rejects_invalid_plans() {
    for opcode in [0x3, 0x7, 0xb, 0xf, 0x10, 0x82, 0xff] {
        assert_eq!(
            frame::Plan::new(opcode, true, 0, false).err(),
            Some(frame::PlanError::Opcode { actual: opcode })
        );
    }
    for opcode in [0x8, 0x9, 0xa] {
        for (fin, length) in [(false, 0), (true, 126)] {
            assert_eq!(
                frame::Plan::new(opcode, fin, length, true).err(),
                Some(frame::PlanError::Control { fin, length })
            );
        }
    }
    for masked in [false, true] {
        assert_eq!(
            frame::Plan::new(0x2, true, usize::MAX, masked).err(),
            Some(frame::PlanError::Length {
                payload: usize::MAX,
                masked,
            })
        );
    }
}

#[test]
fn encodes_admitted_flags() {
    for (opcode, fin, first) in [
        (0x0, false, 0x00),
        (0x0, true, 0x80),
        (0x1, false, 0x01),
        (0x1, true, 0x81),
        (0x2, false, 0x02),
        (0x2, true, 0x82),
        (0x8, true, 0x88),
        (0x9, true, 0x89),
        (0xa, true, 0x8a),
    ] {
        let plan = frame::Plan::new(opcode, fin, 125, false).expect("admitted frame shape");
        let mut wire = [0; 127];
        plan.bind(&[0x5a; 125], None)
            .expect("matching payload")
            .encode(&mut wire)
            .expect("matching capacity");
        assert_eq!(wire[..2], [first, 125]);
    }
}

#[test]
fn parses_boundaries() {
    let cases: &[(usize, &[u8])] = &[
        (0, &[0x82, 0]),
        (125, &[0x82, 125]),
        (126, &[0x82, 0xfe, 0, 126, 1, 2, 3, 4]),
        (65_535, &[0x82, 126, 0xff, 0xff]),
        (65_536, &[0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0]),
        (16 * 1024 * 1024, &[0x82, 127, 0, 0, 0, 0, 1, 0, 0, 0]),
    ];
    for &(len, wire) in cases {
        let mut input = vec![0xff];
        input.extend_from_slice(wire);
        for end in 1..input.len() {
            assert!(matches!(
                frame::Head::parse(&input[..end], 1, len),
                Ok(None)
            ));
        }
        let head = frame::Head::parse(&input, 1, len)
            .expect("valid frame fixture")
            .expect("complete frame fixture");
        assert_eq!(head.payload_len(), len);
        assert_eq!(head.start().get(), input.len());
    }
    assert!(matches!(
        frame::Head::parse(&[], usize::MAX, 0),
        Err(frame::Error::Offset {
            start: usize::MAX,
            amount: 2
        })
    ));
}

#[test]
fn rejects_noncanonical() {
    for (marker, length, bytes) in [(126, 125u64, 2), (127, 65_535, 8)] {
        let mut wire = vec![0x82, marker];
        wire.extend_from_slice(&length.to_be_bytes()[8 - bytes..]);
        assert_eq!(
            frame::Head::parse(&wire, 0, usize::MAX).err(),
            Some(frame::Error::NonCanonical { marker, length })
        );
    }
}

#[test]
fn outputs_match() {
    let ping = masked(
        0x9,
        b"causal-control-causal-control-causal-control!",
        [0x11, 0x22, 0x33, 0x44],
        0,
    );
    assert_eq!(
        ping.as_ref(),
        &[
            0x89, 0xad, 0x11, 0x22, 0x33, 0x44, 0x72, 0x43, 0x46, 0x37, 0x70, 0x4e, 0x1e, 0x27,
            0x7e, 0x4c, 0x47, 0x36, 0x7e, 0x4e, 0x1e, 0x27, 0x70, 0x57, 0x40, 0x25, 0x7d, 0x0f,
            0x50, 0x2b, 0x7f, 0x56, 0x41, 0x2b, 0x7d, 0x0f, 0x50, 0x25, 0x64, 0x51, 0x52, 0x28,
            0x3c, 0x41, 0x5c, 0x2a, 0x65, 0x50, 0x5c, 0x28, 0x30,
        ]
    );
    let cases: &[(usize, &[u8])] = &[
        (0, &[0x82, 0x80, 1, 2, 3, 4]),
        (126, &[0x82, 0xfe, 0, 126, 1, 2, 3, 4]),
        (65_537, &[0x82, 0xff, 0, 0, 0, 0, 0, 1, 0, 1, 1, 2, 3, 4]),
    ];
    for &(len, header) in cases {
        let data = masked(0x2, &vec![0x5a; len], [1, 2, 3, 4], 1);
        assert!(data.as_ref().starts_with(header));
    }
}

fn masked(opcode: u8, data: &[u8], mask: [u8; 4], offset: usize) -> storage::Shared {
    let plan = frame::Plan::new(opcode, true, data.len(), true).expect("plan");
    let frame = plan.bind(data, Some(mask)).expect("bind");
    let len = plan.wire_len();
    let mut direct = vec![0xa5; offset + len + 3];
    assert_eq!(frame.encode(&mut direct[offset..]), Ok(len));
    let owned = frame.try_owned().expect("owned frame");
    assert_eq!(owned.as_ref(), &direct[offset..offset + len]);
    assert_eq!(owned.resident(), len);
    assert!(direct[..offset].iter().all(|&byte| byte == 0xa5));
    assert_eq!(&direct[offset + len..], &[0xa5; 3]);
    owned
}

#[test]
fn bind_rejects_drift() {
    let plan = frame::Plan::new(0xa, true, 2, false).expect("wire length");
    assert!(matches!(
        plan.bind(b"x", None),
        Err(frame::BindError::Payload {
            expected: 2,
            actual: 1,
        })
    ));
    assert!(matches!(
        plan.bind(b"ok", Some([0; 4])),
        Err(frame::BindError::Mask {
            expected: false,
            actual: true,
        })
    ));
    let frame = plan.bind(b"ok", None).expect("matching frame");
    let mut short = [0xa5; 3];
    assert!(matches!(
        frame.encode(&mut short),
        Err(frame::BindError::Capacity {
            required: 4,
            available: 3,
        })
    ));
    assert_eq!(short, [0xa5; 3]);
}
