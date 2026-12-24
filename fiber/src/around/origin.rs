#[derive(Clone, Copy, Debug)]
pub struct Origin(pub(super) &'static str);

impl Origin {
    pub const fn new(text: &'static str) -> Self {
        let bytes = text.as_bytes();
        let mut at = 0;
        let mut name = 0;
        while at < bytes.len() {
            assert!(
                !matches!(bytes[at], b'A'..=b'Z' | b' ' | b','),
                "cors names one origin as a browser writes it, in lower case"
            );
            if bytes[at] == b'/' {
                assert!(
                    name == 0 && at != 0 && bytes[at - 1] == b':' && at + 2 < bytes.len(),
                    "cors names an origin, https://a.example, without a path and without a / at its end"
                );
                assert!(bytes[at + 1] == b'/', "an origin begins https://");
                at += 1;
                name = at;
            }
            at += 1;
        }
        assert!(
            name != 0 || matches!(bytes, b"*"),
            "cors is an origin, https://a.example, or *"
        );
        Self(text)
    }
}
