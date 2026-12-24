use dope_test::ws;

#[test]
fn accept() {
    use dope_test::ws::ACCEPT;
    use sark_ws::upgrade::Key;
    let (_, key) = ws::KEY.trim_end().split_once(": ").expect("a key");
    let key = key.as_bytes();
    let accept = Key::read(key).and_then(|key| key.accept());
    let accept = accept.expect("a key");
    let want = ACCEPT.as_bytes();
    assert!(accept == want[..]);
    assert!(accept != want[..want.len() - 1]);
    for (name, text) in [
        (None, ""),
        (Some("chat"), "sec-websocket-protocol: chat\r\n"),
    ] {
        use sark::reply::Sheet;
        let mut out = Sheet::default();
        out.run(accept.head(name, b"x-id: 7\r\n"));
        let wanted = format!(
            "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {}\r\n{text}x-id: 7\r\n\r\n",
            ACCEPT
        );
        assert_eq!(out.text(), wanted.as_bytes());
    }
    for bad in [
        &key[..23],
        b"dGhlIHNhbXBsZSBub25jZQ===",
        b"dGhlIHNhbXBsZSBub25jZR==",
        b"dGhlIHNhbXBsZSBub25jZQA=",
        b"dGhlIHNhbXBsZSBub25jZQ__",
        b"\x80GhlIHNhbXBsZSBub25jZQ==",
    ] {
        assert!(Key::read(bad).is_none());
    }
}

#[test]
fn handshake() -> Result<(), sark::Refusal> {
    use dope_test::ws::VERSION;
    let key = ws::KEY.replace("\r\n", " \r\n");
    let ver = VERSION;
    let name = "Sec-WebSocket-Protocol: ";
    for (lines, wanted) in [
        (format!("{key}{ver}"), Ok("")),
        (
            format!("{key}{ver}{name}chat, superchat\r\n"),
            Ok("chat,superchat"),
        ),
        (format!("{name}a\r\n{key}{ver}{name}b ,c\r\n"), Ok("a,b,c")),
        (
            format!("{key}{ver}Sec-WebSocket-Extensions: permessage-deflate\r\n"),
            Ok(""),
        ),
        (
            format!("{key}sec-websocket-version: 12\r\n"),
            Err(sark::Refusal::Upgrade),
        ),
        (key.clone(), Err(sark::Refusal::Upgrade)),
        (ver.to_owned(), Err(sark::Refusal::Bad)),
        (format!("{key}{key}{ver}"), Err(sark::Refusal::Bad)),
        (format!("{key}{ver}{ver}"), Err(sark::Refusal::Bad)),
        (
            format!("{key}{ver}Transfer-Encoding: chunked\r\n"),
            Err(sark::Refusal::Bad),
        ),
        (format!("{key}{ver}{name}a,,b\r\n"), Err(sark::Refusal::Bad)),
        (format!("{key}{ver}{name}a b\r\n"), Err(sark::Refusal::Bad)),
        (format!("{key}{ver}{name}a\r\n{name}a\r\n"), Ok("a,a")),
        (
            format!("{ver}Sec-WebSocket-Key: abc\r\n"),
            Err(sark::Refusal::Bad),
        ),
    ] {
        use sark::{
            Verb,
            head::{Head, Host, Lines},
            request::Target,
        };
        use sark_ws::upgrade::Upgrade;
        let target = Target::parse(b"/").expect("path");
        let mut head = Head::new(lines.as_bytes(), Verb::Get, target);
        head.host = Host::parse(b"example.org");
        head.body.upgrade = Some(b"WebSocket");
        head.lines = Lines::new(lines.as_bytes());
        let read = head.read::<Upgrade<'_>>().read(&head);
        let names = read.as_ref().map(|(_, names)| &**names);
        assert_eq!(names.map_err(|refusal| *refusal), wanted, "{lines}");
        if wanted.is_err() {
            continue;
        }
        head.verb = Verb::Post;
        assert!(head.read::<Upgrade<'_>>().read(&head).is_err());
        head.verb = Verb::Get;
        for other in [None, Some(&b"h2c"[..])] {
            head.body.upgrade = other;
            let read = head.read::<Upgrade<'_>>().read(&head);
            assert_eq!(read.err(), Some(sark::Refusal::Upgrade));
        }
    }
    Ok(())
}
