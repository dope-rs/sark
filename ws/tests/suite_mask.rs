pub mod common;

use std::cell::Cell;

use o3::buffer::{resident, segments, storage, write};
use sark_core::duplex::Session as _;
use sark_ws::{frame, mask, server};

use crate::common::{Echo, Mask as _, protocol::Payload as _};

#[test]
fn spans_match_naive() {
    const GUARD: u8 = 0xA5;
    let mask = [0x01, 0x80, 0x7f, 0xfe];
    let calls = Cell::new(0);

    for len in (0..=257).chain([383, 384, 385, 447, 448, 449, 1024, 2003, 4096]) {
        let plan = frame::Plan::new(0x2, true, len, true).expect("masked plan");
        let wire = plan.wire_len();
        let head = wire - len;
        let echo = frame::Plan::new(0x2, true, len, false)
            .expect("echo plan")
            .wire_len();
        for shift in 0..=15 {
            let mut bytes = vec![GUARD; shift + len + 8];
            for (index, byte) in bytes[shift..shift + len].iter_mut().enumerate() {
                *byte = index.wrapping_mul(131) as u8;
            }
            let plain = bytes[shift..shift + len].to_vec();
            let mut want = plain.clone();
            want.unmask(mask);

            for target in 0..=15 {
                let mut copied = vec![GUARD; target + wire + 8];
                let written = plan
                    .bind(&bytes[shift..shift + len], Some(mask))
                    .expect("bound frame")
                    .encode(&mut copied[target..target + wire])
                    .expect("encoded frame");
                assert_eq!(written, wire);
                assert_eq!(
                    copied[target + head..target + wire],
                    want[..],
                    "len={len}, source={shift}, target={target}"
                );
                assert_eq!(copied[target + head - 4..target + head], mask);
                assert!(copied[..target].iter().all(|&byte| byte == GUARD));
                assert!(copied[target + wire..].iter().all(|&byte| byte == GUARD));
            }

            let mut input = vec![0; shift].try_masked(0xa, true).expect("pong");
            let lead = input.len();
            input.resize(lead + wire, 0);
            plan.bind(&plain, Some(mask))
                .expect("bound frame")
                .encode(&mut input[lead..])
                .expect("encoded frame");
            let sink = Echo {
                calls: &calls,
                repeat: None,
                activity: &|_| {},
                failed: &|error| panic!("session failure: {error:?}"),
            };
            let mut session = server::Session::new(sink, 8192, 8192);
            let mut scratch = Vec::new();
            let mut pending = None;
            let mut echoed = vec![GUARD; echo + frame::MAX_SERVER_CONTROL_WIRE];
            let mut output = write::raw::Slice::new(&mut echoed);
            let input = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(&input).expect("frame owner"),
            ))
            .expect("nonempty input");
            let _ = session.receive(input, output.reborrow(), &mut scratch, &mut pending);
            assert!(pending.is_none());
            assert_eq!(output.len(), echo);
            assert_eq!(scratch, plain, "len={len}, source={shift}");
            assert_eq!(echoed[echo - len..echo], plain[..]);
            assert!(echoed[echo..].iter().all(|&byte| byte == GUARD));

            let output = mask::Key::new(mask).apply(&mut bytes[shift..shift + len]);
            assert_eq!(output, want, "len={len}, shift={shift}");
            assert!(bytes[..shift].iter().all(|&byte| byte == GUARD));
            assert!(bytes[shift + len..].iter().all(|&byte| byte == GUARD));
        }
    }
    assert_eq!(calls.get(), 267 * 16);
}

#[test]
fn cursor_keeps_phase() {
    let mask = [0x37, 0xfa, 0x21, 0x3d];
    let input: Vec<u8> = (0usize..259)
        .map(|index| index.wrapping_mul(193) as u8)
        .collect();
    let mut want = input.clone();
    want.unmask(mask);

    for first in 0..=input.len() {
        for second in first..=input.len() {
            let mut actual = input.clone();
            let mut key = mask::Key::new(mask);
            let (a, rest) = actual.split_at_mut(first);
            let (b, c) = rest.split_at_mut(second - first);
            assert_eq!(key.apply(a), &want[..first]);
            key = key.advanced(first);
            assert_eq!(key.apply(b), &want[first..second]);
            key = key.advanced(second - first);
            assert_eq!(key.apply(c), &want[second..]);
            key = key.advanced(input.len() - second);
            assert_eq!(actual, want, "splits=({first}, {second})");
            assert!(key == mask::Key::new(mask).advanced(input.len()));
        }
    }
}
