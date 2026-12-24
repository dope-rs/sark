#[test]
fn schemes() {
    use std::net::SocketAddr;
    let local: SocketAddr = ([127, 0, 0, 1], 8080).into();
    for (scheme, door) in [
        ("http", sark::Listener::Http(local)),
        ("https", sark::Listener::Https(local)),
        ("h1-tls", sark::Listener::H1(local)),
        ("h2", sark::Listener::H2(local)),
        ("h2c", sark::Listener::H2c(local)),
        ("h3", sark::Listener::H3(local)),
    ] {
        assert_eq!(format!("{scheme}://localhost:8080").parse(), Ok(door));
    }
    assert_eq!(
        "unix:/run/a".parse(),
        Ok(sark::Listener::Unix("/run/a".into()))
    );
}

#[test]
fn refused() {
    for text in [
        "tcp://localhost:1",
        "http://host:1",
        "https://localhost:65536",
        "unix:",
        "unix:a",
    ] {
        assert!(text.parse::<sark::Listener>().is_err(), "{text}");
    }
}
