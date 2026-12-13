pub(in super::super) const HOST: &str = "host";
pub(in super::super) const CONNECTION: &str = "connection";
pub(in super::super) const CONTENT_LENGTH: &str = "content-length";
pub(in super::super) const TRANSFER_ENCODING: &str = "transfer-encoding";
pub(in super::super) const EXPECT: &str = "expect";
pub(in super::super) const ACCEPT_ENCODING: &str = "accept-encoding";
pub(in super::super) const TE: &str = "te";
pub(in super::super) const KEEP_ALIVE: &str = "keep-alive";
pub(in super::super) const PROXY_CONNECTION: &str = "proxy-connection";
pub(in super::super) const UPGRADE: &str = "upgrade";

pub(in super::super) struct Known<'a>(&'a [&'a [&'a str]]);

impl<'a> Known<'a> {
    pub(in super::super) fn get(&self, name: &[u8]) -> Option<&'a str> {
        let [first, middle @ .., last] = name else {
            return None;
        };
        let first = first.to_ascii_lowercase();
        let last = last.to_ascii_lowercase();
        self.0.get(name.len())?.iter().copied().find(|word| {
            matches!(word.as_bytes(), [head, body @ .., tail]
                if *head == first && *tail == last && middle.eq_ignore_ascii_case(body))
        })
    }
}

pub(in super::super) const NAMES: Known<'_> = Known(&[
    &[],
    &[],
    &[TE],
    &["age", "dnt", "via"],
    &["date", "etag", "from", HOST, "link", "vary"],
    &["allow", "range"],
    &["accept", "cookie", EXPECT, "origin", "pragma", "server"],
    &[
        "alt-svc", "expires", "referer", "refresh", "trailer", UPGRADE, "warning",
    ],
    &["if-match", "if-range", "location"],
    &["forwarded"],
    &[CONNECTION, KEEP_ALIVE, "set-cookie", "user-agent"],
    &["retry-after"],
    &["cache-status", "content-type", "max-forwards"],
    &[
        "accept-ranges",
        "authorization",
        "cache-control",
        "content-range",
        "if-none-match",
        "last-modified",
    ],
    &["accept-charset", CONTENT_LENGTH],
    &[
        ACCEPT_ENCODING,
        "accept-language",
        "public-key-pins",
        "referrer-policy",
        "x-frame-options",
    ],
    &[
        "content-encoding",
        "content-language",
        "content-location",
        PROXY_CONNECTION,
        "www-authenticate",
        "x-xss-protection",
    ],
    &[
        "cdn-cache-control",
        "if-modified-since",
        "sec-websocket-key",
        TRANSFER_ENCODING,
    ],
    &["proxy-authenticate"],
    &[
        "content-disposition",
        "if-unmodified-since",
        "proxy-authorization",
    ],
    &["sec-websocket-accept"],
    &["sec-websocket-version"],
    &[
        "access-control-max-age",
        "sec-websocket-protocol",
        "x-content-type-options",
        "x-dns-prefetch-control",
    ],
    &["content-security-policy"],
    &["sec-websocket-extensions"],
    &["strict-transport-security", "upgrade-insecure-requests"],
    &[],
    &["access-control-allow-origin", "public-key-pins-report-only"],
    &[
        "access-control-allow-headers",
        "access-control-allow-methods",
    ],
    &[
        "access-control-expose-headers",
        "access-control-request-method",
    ],
    &["access-control-request-headers"],
    &[],
    &["access-control-allow-credentials"],
    &[],
    &[],
    &["content-security-policy-report-only"],
]);
