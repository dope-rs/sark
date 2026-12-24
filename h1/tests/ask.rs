use sark::{head, reply, request};
use sark_h1::ask;

const KEY: &ask::Field = &ask::Field::new("x-key", "abc");

/// where a request is written, and how far it has come
struct Window(Vec<u8>, u32);

impl Window {
    fn new(room: usize) -> Self {
        Self(vec![0; room], 0)
    }

    fn sheet(&mut self) -> reply::Sheet<'_> {
        use dope_manifold::io::{Apart, Space};
        use sark::reply::Room as _;
        Space::<Apart>::new(&mut self.0, &mut self.1).open(usize::MAX)
    }

    fn text(&self) -> &str {
        use std::str::from_utf8;
        from_utf8(&self.0[..self.1 as usize]).expect("text")
    }
}

#[test]
fn lines() {
    let base = ask::Base::new("/v1/", "a:80", "Accept: */*\r\n").expect("base");
    let mut place = ask::Head::new(sark::Verb::Put, "/one?b=%20").expect("path");
    place.field(KEY);
    place.header("x-count", 7).expect("field");
    let mut window = Window::new(256);
    let whole = ask::Lines::start(window.sheet(), &base, &place)
        .field(KEY)
        .header("x-more", "a\nb")
        .and_then(|lines| lines.header("x-none", None::<u8>)?.body(b"ab"))
        .expect("whole");
    assert_eq!((whole.verb, whole.load.is_none()), (sark::Verb::Put, true));
    assert_eq!(
        window.text(),
        "PUT /v1/one?b=%20 HTTP/1.1\r\nHost: a:80\r\nAccept: */*\r\nx-key: abc\r\nx-count: 7\r\n\
         x-key: abc\r\nx-more: a b\r\nContent-Length: 2\r\n\r\nab"
    );
}

#[test]
fn bodies() {
    let base = ask::Base::new("", "a", "").expect("base");
    for (verb, size, line) in [
        (sark::Verb::Get, 0, ""),
        (sark::Verb::Get, 1, "Content-Length: 1\r\n"),
        (sark::Verb::Post, 0, "Content-Length: 0\r\n"),
        (sark::Verb::Put, 0, "Content-Length: 0\r\n"),
        (sark::Verb::Patch, 0, "Content-Length: 0\r\n"),
        (sark::Verb::Delete, 0, ""),
        (sark::Verb::Post, 9, "Content-Length: 9\r\n"),
    ] {
        let body = "x".repeat(size);
        let head = format!("{} / HTTP/1.1\r\nHost: a\r\n{line}\r\n", verb.as_str());
        let mut window = Window::new(256);
        let lines = ask::Lines::open(window.sheet(), &base, verb, "/").expect("path");
        lines.body(body.as_bytes()).expect("room");
        assert_eq!(window.text(), format!("{head}{body}"));
        use sark::reply::Load;
        let load = Load::from(body.into_bytes());
        let mut window = Window::new(256);
        let lines = ask::Lines::open(window.sheet(), &base, verb, "/").expect("path");
        let whole = lines.load(&load).expect("room");
        assert_eq!(whole.load.map(Load::as_ref), Some(load.as_ref()));
        assert_eq!(window.text(), head);
    }
}

#[test]
fn refused() {
    use sark_h1::ask::Wrong;
    for (path, host, why) in [
        ("x", "a", Wrong::Path),
        ("/a?b", "a", Wrong::Path),
        ("/%z", "a", Wrong::Path),
        ("", "", Wrong::Host),
        ("", "a\r\nb", Wrong::Host),
        ("", "u@a", Wrong::Host),
    ] {
        assert_eq!(
            ask::Base::new(path, host, "").err(),
            Some(why),
            "{path} {host}"
        );
    }
    for path in ["", "x", "http://b/", "/a b", "/%", "/x\r\nGET /", "/#a"] {
        assert_eq!(
            ask::Head::new(sark::Verb::Get, path).err(),
            Some(Wrong::Path),
            "{path}"
        );
    }
    assert_eq!(
        ask::Head::new(sark::Verb::Connect, "/").err(),
        Some(Wrong::Path)
    );
    let mut head = ask::Head::new(sark::Verb::Get, "/").expect("path");
    for name in [
        "",
        "a b",
        "a:",
        "a\n",
        "Host",
        "connection",
        "TRANSFER-ENCODING",
        "content-length",
        "upgrade",
        "te",
        "keep-alive",
        "proxy-connection",
        "Sec-WebSocket-Key",
    ] {
        assert_eq!(head.header(name, 1), Err(Wrong::Field), "{name}");
    }
    let base = ask::Base::new("", "a", "").expect("base");
    let text = "GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\n\r\nx";
    for (room, why) in [(256, None), (text.len() - 1, Some(Wrong::Space))] {
        let mut window = Window::new(room);
        let lines = ask::Lines::start(window.sheet(), &base, &head);
        assert_eq!(lines.body(b"x").err(), why, "{room}");
    }
}

#[test]
fn answers() {
    use sark_h1::{Body, Chunks};
    for (verb, text, code, body, last) in [
        (
            sark::Verb::Get,
            &b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nX: a\r\n\r\n"[..],
            200,
            Body::sized(12),
            false,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 200 \r\nTransfer-Encoding: chunked\r\nConnection:Close\r\n\r\n",
            200,
            Body::Chunked(Chunks::NEW),
            true,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
            200,
            Body::Chunked(Chunks::NEW),
            false,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n",
            200,
            Body::Open,
            true,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 404 Missing\r\n\r\n",
            404,
            Body::Open,
            true,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.0 200 OK\r\nContent-Length:0\r\n\r\n",
            200,
            Body::sized(0),
            true,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.0 200 OK\r\nConnection:keep-alive\r\nContent-Length:1\r\n\r\n",
            200,
            Body::sized(1),
            false,
        ),
        (
            sark::Verb::Head,
            b"HTTP/1.1 200 OK\r\nContent-Length:4\r\n\r\n",
            200,
            Body::None,
            false,
        ),
        (
            sark::Verb::Connect,
            b"HTTP/1.1 200 OK\r\nContent-Length:4\r\n\r\n",
            200,
            Body::None,
            false,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 103 Early Hints\r\n\r\n",
            103,
            Body::None,
            false,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 204 No Content\r\n\r\n",
            204,
            Body::None,
            false,
        ),
        (
            sark::Verb::Get,
            b"HTTP/1.1 304 Not Modified\r\nTransfer-Encoding:chunked\r\n\r\n",
            304,
            Body::None,
            false,
        ),
    ] {
        for end in 0..text.len() {
            let read = ask::Answer::read::<()>(&text[..end], verb);
            assert!(matches!(read, Ok(None)));
        }
        let input = [text, b"body"].concat();
        let (read, ()) = ask::Answer::read::<()>(&input, verb)
            .expect("valid")
            .expect("whole");
        assert_eq!(read.size, text.len());
        assert_eq!(u16::from(read.code), code);
        assert_eq!(read.body, body);
        assert_eq!(read.is_coded, text.windows(4).any(|word| word == b"gzip"));
        assert_eq!(read.is_last, last);
        assert_eq!(
            read.lines.count(),
            text.iter().filter(|b| **b == b'\n').count() - 2
        );
    }
}

/// who reads an answer is told whether it is one
#[test]
fn codes() {
    use sark::Status;
    use sark_h1::ask::Code;
    for (figures, code) in [
        ("100", Code::Info(100)),
        ("101", Code::Switch),
        ("103", Code::Info(103)),
        ("199", Code::Info(199)),
        ("200", Code::Status(Status::OK)),
        ("404", Code::Status(Status::NOT_FOUND)),
    ] {
        let text = format!("HTTP/1.1 {figures} Any\r\n\r\n");
        let read = ask::Answer::read::<()>(text.as_bytes(), sark::Verb::Get);
        let (answer, ()) = read.expect("valid").expect("whole");
        assert_eq!(
            (answer.code, u16::from(code).to_string()),
            (code, figures.into())
        );
    }
}

#[test]
fn invalid() {
    for text in [
        &b"HTTP/1.1 20 OK\r\n\r\n"[..],
        b"HTTP/1.1 099 OK\r\n\r\n",
        b"HTTP/1.1 600 OK\r\n\r\n",
        b"HTTP/1.1 2a0 OK\r\n\r\n",
        b"HTTP/1.1 200\r\n\r\n",
        b"HTTP/1.1 200 OK\n\r\n",
        b"HTTP/1.1 200 O\0K\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length:-1\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length:1\r\nContent-Length:2\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding:chunked\r\nContent-Length:1\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding:chunked,chunked\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked, gzip\r\n\r\n",
    ] {
        use sark::Refusal;
        let read = ask::Answer::read::<()>(text, sark::Verb::Get);
        assert_eq!(read.err(), Some(Refusal::Bad));
    }
}

struct Told;

impl<'a> head::Fields<'a> for Told {
    const NAMES: head::List = head::List::of(&["x-count", "content-type"]);

    type Slots = [Vec<&'a [u8]>; 2];
    type Held = head::Reads;

    fn file(slots: &mut Self::Slots, at: usize, text: request::Text<'a>) {
        slots[at].push(text.raw());
    }
}

#[test]
fn fields() {
    let text = b"HTTP/1.1 200 OK\r\nX-Count: 1\r\nContent-Length: 0\r\nContent-Type: a/b\r\n\
        X-Other: 2\r\nx-count:3 \r\n\r\n";
    let read = ask::Answer::read::<Told>(text, sark::Verb::Get);
    let (answer, [counts, media]) = read.expect("valid").expect("whole");
    assert_eq!(answer.lines.count(), 5);
    assert_eq!(counts, [b"1", b"3"]);
    assert_eq!(media, [b"a/b"]);
}
