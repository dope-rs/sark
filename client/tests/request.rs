use dope_fiber::resource;

#[test]
fn origin() {
    for url in [
        "https://example.org/v1",
        "http://[::1]:8080",
        "HTTP://local:80/",
        "https://api.example:443",
    ] {
        assert!(url.parse::<sark_client::Origin>().is_ok(), "{url}");
    }
    for url in [
        "file:///path",
        "http:///one",
        "http://name@local",
        "https://local:",
        "https://local:0",
        "http://local:65536",
        "http://::1",
        "https://[::1",
        "https://local/abc?query",
        "http://local/x#part",
        "http://local/\n",
        "http://local/%xx",
    ] {
        assert!(url.parse::<sark_client::Origin>().is_err(), "{url}");
    }
}

#[test]
fn target() {
    use dope_dns::Target;
    use sark_client::Client;
    type Pool = <Client as resource::Remote>::Pool;
    let origin: sark_client::Origin = "http://example.org:8080/v1".parse().expect("origin");
    let to = origin.open::<Pool, ()>(None, None).expect("target");
    let Target::Name(name, port) = to.peer else {
        panic!("expected a DNS target");
    };
    assert_eq!(name.as_str(), "example.org");
    assert_eq!(port.get(), 8080);
    let origin: sark_client::Origin = "http://[::1]".parse().expect("origin");
    let to = origin.open::<Pool, ()>(None, None).expect("target");
    assert!(matches!(to.peer, Target::Peer(_)));
    let origin: sark_client::Origin = "https://example.org".parse().expect("origin");
    let Err(why) = origin.open::<Pool, ()>(None, None) else {
        panic!("https:// in the clear")
    };
    assert!(
        why.to_string()
            .starts_with("https:// needs a TLS at its pool"),
        "{why}"
    );
}

#[test]
fn head() {
    use sark::Verb;
    use sark_client::Head;
    for path in ["http://elsewhere/", "/x\r\nGET /", "x", "/a b", "/%"] {
        assert!(Head::new(Verb::Get, path).is_err(), "{path}");
    }
    let mut head = Head::new(Verb::Post, "/order?price=3").expect("path");
    for name in [
        "",
        "bad\n",
        "bad:x",
        "Host",
        "connection",
        "TRANSFER-ENCODING",
        "content-length",
        "Sec-WebSocket-Key",
    ] {
        assert!(head.header(name, 1).is_err(), "{name}");
    }
    head.header("x-key", "a\nb").expect("field");
}

/// what may have arrived is never called unsent
#[test]
fn late() {
    use dope::{Away, Unsure};
    use dope_fiber::time::Elapsed;
    use sark_client::{Error, Fault, Miss};
    use std::error::Error as _;
    let [away, open] = [false, true].map(|sent| Error::from(Elapsed { sent }));
    assert_eq!(away.miss, Miss::Unsent(Fault::Late));
    assert!(away.source().is_some_and(|why| why.is::<Away>()));
    assert_eq!(open.miss, Miss::Open(Fault::Late));
    assert!(open.source().is_some_and(|why| why.is::<Unsure>()));
}
