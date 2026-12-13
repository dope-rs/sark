use std::array;

use crate::common::{Echo, Mask as _, protocol::Payload as _};
use o3::buffer::write::raw::Slice;
use sark_core::manifold::duplex::Session as _;
use sark_ws::{frame, mask, server};

#[test]
fn spans_match_naive() {
    const GUARD: u8 = 0xA5;
    let mask = [0x01, 0x80, 0x7f, 0xfe];
    let key = mask::Key::new(mask);
    let sink = Echo::default();
    let pongs: [_; 16] = array::from_fn(|i| [0; 15][..i].try_masked(0xa, true).expect("pong"));
    let last = pongs[15].len();
    let data: [_; 4096] = array::from_fn(|i| i.wrapping_mul(131) as u8);
    let mut masked = data;
    masked.unmask(mask);

    for len in (0..=257).chain([383, 384, 385, 447, 448, 449, 1024, 2003, 4096]) {
        let plain = &data[..len];
        let want = &masked[..len];
        let plan = frame::Plan::new(0x2, true, len, true).expect("masked plan");
        let wire = plan.wire_len();
        let head = wire - len;
        let echo = wire - mask.len();
        let mut echoed = vec![GUARD; echo + frame::MAX_SERVER_CONTROL_WIRE];
        let mut copied = vec![GUARD; last + wire + 8];
        let mut bytes = vec![GUARD; 15 + len + 8];
        for (shift, pong) in pongs.iter().enumerate() {
            let source = &mut bytes[shift..shift + len];
            source.copy_from_slice(plain);
            let frame = plan.bind(source, Some(mask)).expect("bound frame");
            for target in last - 15..=last {
                copied.fill(GUARD);
                let dst = &mut copied[target..target + wire];
                assert_eq!(frame.encode(dst).expect("encoded frame"), wire);
                assert_eq!(
                    &dst[head..],
                    want,
                    "len={len}, source={shift}, target={target}"
                );
                assert_eq!(dst[head - 4..head], mask);
                assert!(copied[..target].iter().all(|&byte| byte == GUARD));
                assert!(copied[target + wire..].iter().all(|&byte| byte == GUARD));
            }

            let input = &mut copied[last - pong.len()..last + wire];
            input[..pong.len()].copy_from_slice(pong);
            let mut session = server::Session::new(&sink, 8192, 8192);
            let mut scratch = Vec::new();
            let mut pending = None;
            echoed[..echo].fill(GUARD);
            let mut output = Slice::new(&mut echoed);
            let input = input.try_input().expect("frame owner").expect("input");
            let _ = session.receive(input, output.reborrow(), &mut scratch, &mut pending);
            assert!(pending.is_none());
            assert_eq!(output.len(), echo);
            assert_eq!(scratch, plain, "len={len}, source={shift}");
            assert_eq!(&echoed[echo - len..echo], plain);
            assert!(echoed[echo..].iter().all(|&byte| byte == GUARD));

            assert_eq!(key.apply(source), want, "len={len}, shift={shift}");
            assert!(bytes[..shift].iter().all(|&byte| byte == GUARD));
            assert!(bytes[shift + len..].iter().all(|&byte| byte == GUARD));
            bytes[shift] = GUARD;
        }
    }
    assert_eq!(sink.calls.get(), 267 * 16);
    assert_eq!(sink.faults.get(), 0);
}

#[test]
fn cursor_keeps_phase() {
    let mask = [0x37, 0xfa, 0x21, 0x3d];
    let input: [u8; 259] = array::from_fn(|i| i.wrapping_mul(193) as u8);
    let mut want = input;
    want.unmask(mask);
    let start = mask::Key::new(mask);
    let end = start.advanced(input.len());

    let mut actual = input;
    for first in 0..=input.len() {
        assert_eq!(start.apply(&mut actual[..first]), &want[..first]);
        let next = start.advanced(first);
        for second in first..=input.len() {
            assert_eq!(next.apply(&mut actual[first..second]), &want[first..second]);
            let last = next.advanced(second - first);
            assert_eq!(last.apply(&mut actual[second..]), &want[second..]);
            assert_eq!(actual, want, "splits=({first}, {second})");
            assert!(last.advanced(input.len() - second) == end);
            actual[first..].copy_from_slice(&input[first..]);
        }
        actual[..first].copy_from_slice(&input[..first]);
    }
}
