use sark_core::http::field;
use sark_ws::{
    client::{self, headers},
    upgrade::{self, Negotiation},
};

#[test]
fn reject_negotiation() {
    for (name, offer) in [
        ("Sec-WebSocket-Extensions", Negotiation::Extensions),
        ("Sec-WebSocket-Protocol", Negotiation::Protocol),
    ] {
        let config = client::Config::new("localhost", "/");
        let config = config.expect("endpoint");
        assert!(matches!(config.with_header(name, "unsupported"),
            Err(client::Error::Header(headers::Error::Unsupported(actual))) if actual == offer));
        assert!(
            matches!(upgrade::response::Admission::default().push(name.as_bytes(), b"unsupported"),
            Err(upgrade::Error::Unsupported(actual)) if actual == offer)
        );
    }
}

#[test]
fn config_rejects_injection() {
    use client::{Config, Error};
    let endpoint = |host| Config::new(host, "/ws").expect("endpoint");
    let invalid = field::Error::InvalidByte { index: 1, byte: 0 };
    assert!(matches!(
        endpoint("127.0.0.1").user_agent("a\0b"),
        Err(Error::Agent(error)) if error == invalid
    ));
    assert!(matches!(
        endpoint("127.0.0.1").with_header("X-Probe", "a\0b"),
        Err(Error::Header(headers::Error::Value(error))) if error == invalid
    ));

    let host = "safe.example\r\nX-Injected: yes";
    let second = "/ws\r\n\r\nGET /second";
    assert!(matches!(Config::new(host, "/ws"), Err(Error::Target(_))));
    assert!(matches!(
        endpoint("safe.example").with_host(host),
        Err(Error::Target(_))
    ));
    for path in [
        "/ws HTTP/1.1\r\nHost: injected.example",
        second,
        "https://other.example/ws",
        "*",
    ] {
        assert!(matches!(
            Config::new("safe.example", path),
            Err(Error::Origin(_))
        ));
    }
    assert!(matches!(
        endpoint("safe.example").with_path(second),
        Err(Error::Origin(_))
    ));
}
