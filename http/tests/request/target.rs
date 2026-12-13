use std::array;

use sark_http::request::Target;

#[test]
fn lanes_match_scalar() {
    let all = array::from_fn::<_, 256, _>(|i| i as u8);
    let mut buffer = [b'a'; 129];
    for len in [0, 1, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 129] {
        let input = &mut buffer[..len];
        assert!(Target::is_valid(input));
        let lanes = matches!(len, 16 | 17 | 32 | 33 | 48 | 65 | 129);
        for pos in 0..len {
            let edge = pos == 0 || pos == len - 1;
            let lane = matches!(pos, 7 | 15 | 16 | 23 | 31 | 32 | 47 | 48 | 63 | 64 | 127);
            let bytes: &[u8] = if lanes && (edge || lane) {
                &all
            } else if edge || pos == len / 2 {
                b"\0\t\x1f !~\x7f\x80"
            } else {
                continue;
            };
            for &byte in bytes {
                input[pos] = byte;
                assert_eq!(
                    Target::is_valid(input),
                    byte > 0x20 && byte != 0x7f,
                    "len={len} pos={pos} byte={byte:#x}",
                );
            }
            input[pos] = b'a';
        }
    }
}
