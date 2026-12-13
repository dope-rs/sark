use sark_core::http::{
    h1::{
        field, framing, head,
        head::request::{Parts, pool::Pool, scan},
        switch,
    },
    payload::response::Method,
};

#[test]
fn upgrade_selection() {
    let offers = [b"h2c, websocket".as_slice(), b"example/1"];
    let choice = switch::Selection::select(offers, b"WebSocket").expect("selection");
    let conn = field::Connection::default()
        .try_push(b"upgrade")
        .expect("connection");

    assert!(
        framing::Outcome::admit(
            Method::Other,
            switch::Intent::Upgrade,
            101,
            framing::Message::new(None, framing::Transfer::None),
            conn,
            Some(choice),
        ) == Ok(framing::Outcome::Switch(switch::Kind::Upgrade))
    );
    for (selected, error) in [
        (b"h2c".as_slice(), switch::UpgradeError::NotOffered),
        (b"websocket, h2c", switch::UpgradeError::MultipleSelections),
    ] {
        assert_eq!(
            switch::Selection::select([b"websocket".as_slice()], selected).err(),
            Some(error)
        );
    }
    let wire = b"GET / HTTP/1.1\r\nHost: example.test\r\nUpgrade: websocket\r\n\r\n";
    assert!(matches!(
        Parts::scan(wire, head::Limit::DEFAULT),
        Err(head::ParseError::Semantic(head::Semantic::Transition(
            switch::Error::IncompleteUpgradeRequest
        )))
    ));
}

#[test]
fn retention_length() {
    let method = "M".repeat(257);
    let target = format!("/{}", "p".repeat(4096));
    let wire = format!(
        "{method} {target} HTTP/1.1\r\nHost: example.test\r\nConnection: upgrade\r\nUpgrade: h2c, websocket\r\nUpgrade: chat/1\r\n\r\n"
    );
    let mut seen = Vec::new();
    let mut parser = scan::State::new(wire.as_bytes(), head::Limit::DEFAULT);
    while let Some(field) = parser.field::<()>().expect("parser operation") {
        seen.push(field.value());
    }
    let scan::Progress::Complete(parts) = parser.finish() else {
        panic!("complete input");
    };
    assert_eq!(
        seen,
        [
            b"example.test".as_slice(),
            b"upgrade",
            b"h2c, websocket",
            b"chat/1"
        ]
    );
    assert_eq!(parts.transition(), switch::Intent::Upgrade);
    assert!(parts.upgrades().is_present());
    assert_eq!(
        parts.upgrades().compact_len(),
        b"h2c, websocket\0chat/1".len()
    );
    let route = parts.into_route();
    let pool = Pool::try_new(2, wire.len()).expect("request pool");
    let compact = pool
        .open()
        .expect("compact slot")
        .seal(route)
        .expect("compact head");
    let buffer = pool
        .open()
        .expect("buffered slot")
        .buffer(&[])
        .expect("prefix");
    let buffered = route
        .try_copy(buffer)
        .map_err(|(_, error)| error)
        .expect("buffered head")
        .seal();
    for meta in [compact, buffered] {
        assert_eq!(
            (meta.method(), meta.target()),
            (method.as_str(), target.as_str())
        );
        assert!(meta.transition() == switch::Intent::Upgrade);
        assert!(meta.select(b"chat/1").expect("retained offer").is_some());
    }
}

#[test]
fn http10_ignores_upgrade() {
    for wire in [
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n"
            .as_slice(),
        b"GET / HTTP/1.0\r\nHost: local\r\nUpgrade: websocket\r\n\r\n",
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\n\r\n",
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: web socket\r\n\r\n",
    ] {
        let head = Parts::scan(wire, head::Limit::DEFAULT)
            .expect("valid HTTP/1.0 head")
            .expect("complete head");
        assert!(head.transition() == switch::Intent::None);
        assert!(!head.upgrades().is_present());
    }

    let connect = b"CONNECT local:443 HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n";
    let head = Parts::scan(connect, head::Limit::DEFAULT)
        .expect("valid CONNECT head")
        .expect("complete head");
    assert!(head.transition() == switch::Intent::Connect);

    let invalid =
        b"GET / HTTP/1.1\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: web socket\r\n\r\n";
    assert!(matches!(
        Parts::scan(invalid, head::Limit::DEFAULT),
        Err(head::ParseError::Semantic(head::Semantic::Upgrade(
            switch::UpgradeError::InvalidProtocol
        )))
    ));

    let bad =
        b"GET / HTTP/1.0\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: web\0socket\r\n\r\n";
    assert!(matches!(
        Parts::scan(bad, head::Limit::DEFAULT),
        Err(head::ParseError::Field(field::syntax::Error::Value {
            actual: 0,
            ..
        }))
    ));
}
