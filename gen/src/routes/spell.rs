/// a path as a request has to write it: a letter that may not stand there goes out as `%XX`
pub(super) fn path(text: &str) -> String {
    let bytes = text.as_bytes();
    let letters = bytes.iter().enumerate().map(|(at, byte)| {
        let code = bytes.get(at + 1..at + 3);
        let is_code = code.is_some_and(|code| code.iter().all(u8::is_ascii_hexdigit));
        match byte {
            b'%' if is_code => "%".to_owned(),
            b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' => char::from(*byte).to_string(),
            _ if b"-._~!$&'()*+,;=:@/".contains(byte) => char::from(*byte).to_string(),
            _ => format!("%{byte:02X}"),
        }
    });
    letters.collect()
}
