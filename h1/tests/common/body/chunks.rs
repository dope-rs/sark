pub const FRAMING: &[(&[u8], &[u8])] = &[
    (b"a".as_slice(), b"1\r\na\r\n".as_slice()),
    (
        b"123456789abcdef".as_slice(),
        b"f\r\n123456789abcdef\r\n".as_slice(),
    ),
    (
        b"123456789abcdef0".as_slice(),
        b"10\r\n123456789abcdef0\r\n".as_slice(),
    ),
];
