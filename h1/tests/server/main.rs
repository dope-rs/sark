mod lane;
mod ring;
mod rules;
mod shop;
mod strict;

use dope_test::http;
use std::{thread, time};

const PLAIN: &str = "content-type: text/plain; charset=utf-8\r\n";
const HTML: &str = "content-type: text/html\r\n";
const JSON: &str = "content-type: application/json\r\n";
const EXTRA: &str = "x-count: 42\r\n";
const CLOSE: &str = "connection: close\r\n";
const KEEP: &str = "connection: keep-alive\r\n";

/// what is asked is answered so, in one piece and in many
fn check(ask: &str, want: &str) {
    for step in [ask.len(), 1000, 7, 1] {
        let said = lane::Lane::new().run(ask.as_bytes(), &[step]);
        let from = &ask[..ask.len().min(200)];
        assert_eq!(said.text, want, "{from} by {step}");
        assert_eq!(said.is_shut, want.contains(CLOSE), "{from} by {step}");
    }
}

/// the first answer under TLS says where HTTP/3 is, however its head came, and no other does
#[test]
fn near() {
    const ASK: &str = "GET /bare HTTP/1.1\r\nHost: a\r\n\r\n";
    const LINE: &str = "alt-svc: h3=\":443\"\r\n";
    let firsts = [
        ASK.to_owned(),
        format!("\r\n\r\n{ASK}"),
        "OPTIONS * HTTP/1.1\r\nHost: a\r\n\r\n".to_owned(),
        "GET /none HTTP/1.1\r\nHost: a\r\n\r\n".to_owned(),
    ];
    for first in firsts {
        let asks = format!("{first}{ASK}{ASK}");
        for step in [asks.len(), first.len(), 7, 1] {
            let [near, bare] = [lane::Lane::near(), lane::Lane::new()]
                .map(|lane| lane.run(asks.as_bytes(), &[step]).text);
            let (head, rest) = near.split_once(LINE).expect("the first says it");
            assert_eq!(head.matches("HTTP/1.1 ").count(), 1, "{near} by {step}");
            assert_eq!(format!("{head}{rest}"), bare, "by {step}");
        }
    }
}

fn whole((kind, size): (&str, usize), link: &str, body: &str) -> String {
    format!("HTTP/1.1 200 OK\r\n{kind}content-length: {size}\r\n{link}\r\n{body}")
}

fn text(body: &str, link: &str) -> String {
    whole((PLAIN, body.len()), link, body)
}

fn empty(status: &str, link: &str) -> String {
    format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n{link}\r\n")
}

#[test]
fn answers() {
    let ok = text("ok", "");
    for (ask, want) in [
        ("GET /ok HTTP/1.1\r\nHost: a", &*ok),
        ("GET /ok?x=1 HTTP/1.1\r\nHost: a", &*ok),
        ("GET http://b/ok HTTP/1.1\r\nHost: a", &*ok),
        ("\r\nGET /ok HTTP/1.1\r\nHost: a", &*ok),
        ("GET /ok HTTP/1.2\r\nHost: a", &*ok),
        (
            "GET /ok HTTP/1.1\r\nHost: a\r\nAccept-Encoding: identity;q=0",
            &*ok,
        ),
        ("HEAD /ok HTTP/1.1\r\nHost: a", ok.trim_end_matches("ok")),
        (
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: x, Close",
            &text("ok", CLOSE),
        ),
        ("GET /ok HTTP/1.0", &text("ok", CLOSE)),
        ("GET /ok HTTP/1.0\r\nHost: a", &text("ok", CLOSE)),
        (
            "GET /ok HTTP/1.0\r\nConnection: keep-alive",
            &text("ok", KEEP),
        ),
        (
            "OPTIONS * HTTP/1.1\r\nHost: a",
            "HTTP/1.1 204 No Content\r\n\r\n",
        ),
        ("GET /none HTTP/1.1\r\nHost: a", &empty("404 Not Found", "")),
        (
            "POST /ok HTTP/1.1\r\nHost: a",
            &empty("405 Method Not Allowed", "allow: GET, HEAD\r\n"),
        ),
        (
            "BREW /ok HTTP/1.1\r\nHost: a",
            &empty("501 Not Implemented", CLOSE),
        ),
        (
            "get /ok HTTP/1.1\r\nHost: a",
            &empty("501 Not Implemented", CLOSE),
        ),
        (
            "GET /ok HTTP/2.0\r\nHost: a",
            &empty("505 HTTP Version Not Supported", CLOSE),
        ),
        ("GET /ok HTTP/1.1", &empty("400 Bad Request", CLOSE)),
        (
            "GET /ok HTTP/1.1\r\nHost: a\r\nExpect: fancy",
            &empty("417 Expectation Failed", CLOSE),
        ),
        (
            "POST /echo HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip, chunked",
            &empty("501 Not Implemented", CLOSE),
        ),
    ] {
        check(&format!("{ask}\r\n\r\n"), want);
    }
}

/// one blank and the number, whatever was known of a body before it was written
#[test]
fn lengths() {
    for size in [
        0, 9, 10, 99, 100, 999, 1000, 9999, 10_000, 99_999, 100_000, 999_999, 1_000_000,
    ] {
        let fill = "x".repeat(size);
        let json = format!("\"{}\"", "x".repeat(size.saturating_sub(2)));
        for (page, (kind, body)) in [
            ("fill", (PLAIN, &fill)),
            ("true", (JSON, &json)),
            ("zero", (JSON, &json)),
            ("high", (JSON, &json)),
        ] {
            let size = body.len();
            for (verb, rest, (link, body)) in [
                ("GET", "1.1\r\nHost: a", ("", &**body)),
                ("HEAD", "1.1\r\nHost: a", ("", "")),
                ("GET", "1.0\r\nConnection: keep-alive", (KEEP, body)),
                ("GET", "1.1\r\nHost: a\r\nConnection: close", (CLOSE, body)),
            ] {
                let ask = format!("{verb} /{page}/{size} HTTP/{rest}\r\n\r\n");
                let want = whole((kind, size), link, body);
                let many = if link == CLOSE { 1 } else { 3 };
                let asks = ask.repeat(many);
                let said = lane::Lane::new().run(asks.as_bytes(), &[asks.len()]);
                assert!(said.text == want.repeat(many), "{ask}");
                assert_eq!(said.is_shut, link == CLOSE, "{ask}");
            }
        }
    }
}

/// every way in which an answer is spelled
#[test]
fn forms() {
    let load = "y".repeat(9000);
    let file = concat!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/css; charset=utf-8\r\ncontent-length: 4\r\n",
        "etag: \"c57ac87d680fe308\"\r\nlast-modified: Thu, 01 Jan 1970 00:00:00 GMT\r\n",
        "accept-ranges: bytes\r\n\r\n"
    );
    for (ask, want) in [
        ("GET /whole HTTP/1.1\r\nHost: a", &*text("ok", "")),
        (
            "HEAD /whole HTTP/1.1\r\nHost: a",
            text("ok", "").trim_end_matches("ok"),
        ),
        (
            "GET /whole HTTP/1.1\r\nHost: a\r\nConnection: close",
            &text("ok", CLOSE),
        ),
        (
            "GET /whole HTTP/1.0\r\nConnection: keep-alive",
            &text("ok", KEEP),
        ),
        (
            "GET /vary HTTP/1.1\r\nHost: a",
            &format!(
                "HTTP/1.1 200 OK\r\n{PLAIN}vary: accept-encoding\r\ncontent-length: 2\r\n\r\nab"
            ),
        ),
        ("GET /file HTTP/1.1\r\nHost: a", &(file.to_owned() + "a {}")),
        ("HEAD /file HTTP/1.1\r\nHost: a", file),
        (
            "GET /blank HTTP/1.1\r\nHost: a",
            &format!("HTTP/1.1 204 No Content\r\n{EXTRA}\r\n"),
        ),
        (
            "GET /fresh HTTP/1.1\r\nHost: a\r\nConnection: close",
            &format!("HTTP/1.1 304 Not Modified\r\n{EXTRA}{CLOSE}\r\n"),
        ),
        (
            "GET /gone HTTP/1.1\r\nHost: a\r\nConnection: close",
            &empty("404 Not Found", &format!("{EXTRA}{CLOSE}")),
        ),
        (
            "GET /load/9000 HTTP/1.1\r\nHost: a",
            &format!("HTTP/1.1 200 OK\r\n{HTML}content-length: 9000\r\n\r\n{load}"),
        ),
    ] {
        check(&format!("{ask}\r\n\r\n"), want);
    }
}

/// a worker with nothing to lend: a long text of a page is refused, before a letter of it is out, and all else goes on
#[test]
fn poor() {
    let ask = |path: &str| format!("GET {path} HTTP/1.1\r\nHost: a\r\n\r\n");
    let (ok, busy) = (text("ok", ""), empty("503 Service Unavailable", ""));
    let asks = ["/ok", "/load/9000", "/ok", "/zero/100000", "/ok"].map(ask);
    let all = asks.concat();
    for step in [all.len(), 1000, 7, 1] {
        let said = lane::Lane::poor().run(all.as_bytes(), &[step]);
        assert_eq!(said.text, [&*ok, &busy, &ok, &busy, &ok].concat(), "{step}");
    }
    let said = lane::Lane::poor().run(ask("/load/4096").as_bytes(), &[100]);
    let load = "y".repeat(4096);
    assert_eq!(said.text, whole((HTML, 4096), "", &load));
    let body = "b".repeat(20_000);
    for path in ["alone", "echo"] {
        let ask = format!(
            "POST /{path} HTTP/1.1\r\nHost: a\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let said = lane::Lane::poor().run(ask.as_bytes(), &[1000]);
        assert!(said.text.starts_with("HTTP/1.1 503 "), "{:.100}", said.text);
    }
    let ask = b"POST /few HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\nhello";
    let said = lane::Lane::poor().run(ask, &[1]);
    assert_eq!(said.text, text("hello", ""));
}

/// an answer that its page writes in pieces
#[test]
fn pours() {
    let head = format!("HTTP/1.1 200 OK\r\n{HTML}");
    for (ask, want) in [
        (
            "GET /pour HTTP/1.1\r\nHost: a",
            format!(
                "{head}{EXTRA}transfer-encoding: chunked\r\n\r\n2\r\nxx\r\n3\r\nxxx\r\n0\r\n\r\n"
            ),
        ),
        (
            "GET /pour HTTP/1.0",
            format!("{head}{EXTRA}{CLOSE}\r\nxxxxx"),
        ),
        (
            "HEAD /pour HTTP/1.1\r\nHost: a",
            format!("{head}{EXTRA}transfer-encoding: chunked\r\n{CLOSE}\r\n"),
        ),
        (
            "GET /pour HTTP/1.0\r\nConnection: keep-alive",
            format!("{head}{EXTRA}{CLOSE}\r\nxxxxx"),
        ),
    ] {
        check(&format!("{ask}\r\n\r\n"), &want);
    }
}

/// each piece has its size in front of it, in as many letters as that has, whatever the one before it had
#[test]
fn sizes() {
    use crate::shop::SIZES;
    let head = format!("HTTP/1.1 200 OK\r\n{HTML}{EXTRA}transfer-encoding: chunked\r\n\r\n");
    let ask = |path: &str| format!("GET /{path} HTTP/1.1\r\nHost: a\r\n\r\n");
    let pieces = SIZES.iter();
    let pieces = pieces.map(|size| format!("{size:x}\r\n{}\r\n", "x".repeat(*size)));
    let want = format!("{head}{}0\r\n\r\n", pieces.collect::<String>());
    let said = lane::Lane::with(1 << 17).run(ask("sizes").as_bytes(), &[100]);
    assert!(said.text == want, "{:.300}", said.text);
    for room in (8192..8200)
        .chain(65_536..65_552)
        .chain([34 << 10, 1 << 17])
    {
        let said = lane::Lane::with(room).run(ask("long").as_bytes(), &[100]);
        let mut rest = said.text.strip_prefix(&head).expect("head");
        let mut sum = 0;
        while let Some((size, tail)) = rest.split_once("\r\n") {
            let count = usize::from_str_radix(size, 16).expect("size");
            assert_eq!(size, format!("{count:x}"), "{room}");
            let body = tail.get(..count).expect("body");
            assert!(count <= room && body.bytes().all(|byte| byte == b'x'));
            rest = tail[count..].strip_prefix("\r\n").expect("end");
            sum += count;
            assert!(count != 0 || rest.is_empty(), "{room}");
        }
        assert_eq!(sum, 200_000, "{room}");
    }
}

/// the pieces of a body that have come together are one part for its page
#[test]
fn parts() {
    let head = format!("HTTP/1.1 200 OK\r\n{HTML}{EXTRA}transfer-encoding: chunked\r\n\r\n");
    let ask = |path: &str, body: &str| {
        format!("POST {path} HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n{body}")
    };
    let ten = "3\r\nabc\r\n".repeat(10);
    for (path, body, want, is_shut) in [
        (
            "/parts",
            format!("{ten}0\r\n\r\n"),
            "3\r\n30;\r\n0\r\n\r\n",
            false,
        ),
        ("/parts", "0\r\n\r\n".to_owned(), "0\r\n\r\n", false),
        (
            "/parts",
            format!("{ten}1;a=b\r\nx\r\n0\r\nt: 1\r\n\r\n"),
            "3\r\n31;\r\n0\r\n\r\n",
            false,
        ),
        // what is broken or too much is said when the page has had what stands in front of it
        ("/parts", format!("{ten}x\r\n"), "3\r\n30;\r\n", true),
        ("/eight", ten.clone(), "2\r\n6;\r\n", true),
        (
            "/eight",
            "8\r\nabcdefgh\r\n0\r\n\r\n".to_owned(),
            "2\r\n8;\r\n0\r\n\r\n",
            false,
        ),
    ] {
        let ask = ask(path, &body);
        let said = lane::Lane::new().run(ask.as_bytes(), &[ask.len()]);
        assert_eq!(
            (said.text, said.is_shut),
            (format!("{head}{want}"), is_shut),
            "{ask}"
        );
    }
    let ask = ask("/parts", &format!("{ten}0\r\n\r\n"));
    let start = ask.len() - ten.len() - 5;
    for cut in start..ask.len() {
        let said = lane::Lane::new().run(ask.as_bytes(), &[cut, ask.len()]);
        let parts = said
            .text
            .split("\r\n")
            .filter_map(|part| part.strip_suffix(';'));
        let sizes = parts.map(|size| size.parse::<usize>().expect("size"));
        assert_eq!(sizes.sum::<usize>(), 30, "{cut} {}", said.text);
    }
}

/// a body is asked for once, by a page that reads one, or if it reads as it comes, before it has begun
#[test]
fn asks() {
    let lines = "HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n";
    for (path, asked) in [
        ("/echo", [1, 1, 1]),
        ("/hold", [1, 0, 0]),
        ("/bare", [0, 0, 0]),
        ("/none", [0, 0, 0]),
    ] {
        let ask = format!("POST {path} {lines}20");
        for (sent, asked) in asked.into_iter().enumerate() {
            let first = ask.len() - 2 + sent;
            let said = lane::Lane::new().run(ask.as_bytes(), &[first, 2]);
            assert_eq!(said.asked, asked, "{path} {sent}");
            let is_read = ["/echo", "/hold"].contains(&path);
            assert_eq!(said.is_shut, !is_read, "{path} {sent}");
            assert_eq!(said.text.ends_with("20"), is_read, "{path} {sent}");
        }
    }
}

#[test]
fn limits() {
    const UNREAD: usize = 256 << 10;
    let (large, kind) = ("413 Content Too Large", "415 Unsupported Media Type");
    let ok = text("ok", "");
    let post = |path, size, body: usize| {
        let body = "1".repeat(body);
        format!("POST {path} HTTP/1.1\r\nHost: a\r\nContent-Length: {size}\r\n\r\n{body}")
    };
    let get = |path: &str, more: &str| format!("GET {path} HTTP/1.1\r\nHost: a\r\n{more}\r\n");
    let bare = text("Post /bare  a [] ", "");
    for (ask, want) in [
        (get("/ok", &"X: 1\r\n".repeat(127)), &ok),
        (get("/ok", &"X: 1\r\n".repeat(128)), &ok),
        (get("/ok", &format!("X: {}\r\n", "v".repeat(8187))), &ok),
        (get("/ok", &format!("X: {}\r\n", "v".repeat(8188))), &ok),
        (
            get(&format!("/{}", "p".repeat(9000)), ""),
            &empty("404 Not Found", ""),
        ),
        (post("/none", 3, 3), &empty("404 Not Found", "")),
        (post("/json", 3, 3), &empty(kind, "")),
        (post("/small", 9, 9), &empty(large, "")),
        (post("/small", UNREAD + 1, 0), &empty(large, CLOSE)),
        (post("/bare", UNREAD, UNREAD), &bare),
        (
            post("/bare", UNREAD + 1, 0),
            &text("Post /bare  a [] ", CLOSE),
        ),
    ] {
        let said = lane::Lane::new().run(ask.as_bytes(), &[16 << 10]);
        assert_eq!(&said.text, want, "{}", &ask[..60]);
        assert_eq!(said.is_shut, want.contains(CLOSE), "{}", &ask[..60]);
    }
    let head = "GET /ok HTTP/1.1\r\nHost: a\r\nX: ";
    let open = format!("{head}{}", "x".repeat((16 << 10) - head.len()));
    check(&open, &empty("431 Request Header Fields Too Large", CLOSE));
}

/// a request of so many letters, all of them its head
fn long(size: usize) -> String {
    let head = "GET /ok HTTP/1.1\r\nHost: a\r\nX: ";
    let rest = size - head.len() - "\r\n\r\n".len();
    format!("{head}{}\r\n\r\n", "x".repeat(rest))
}

/// a head may have so many letters and no more, however they come, and so may a line behind a body
#[test]
fn heads() {
    use sark::head::LIMIT;
    let ok = text("ok", "");
    let large = empty("431 Request Header Fields Too Large", CLOSE);
    let next = "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n";
    let post = "POST /alone HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n";
    for step in [1 << 20, LIMIT + 9, LIMIT, 10_000, 1_000, 77] {
        for size in [100, LIMIT - 1, LIMIT, LIMIT + 1, 20_000, 40_000, 70_000] {
            let is_long = size > LIMIT;
            let (line, blank) = ("x".repeat(size - 5), "\r\n\r\n");
            for (ask, first) in [
                (format!("{}{next}", long(size)), ""),
                (format!("{next}{}", long(size)), ok.as_str()),
                (format!("{post}0\r\nX: {line}{blank}{next}"), &text("a", "")),
                (format!("{post}0;x{line}{blank}{next}"), &text("a", "")),
            ] {
                let is_body = ask.starts_with(post);
                let want = match (is_long, is_body) {
                    (true, true) => large.clone(),
                    (true, false) => format!("{first}{large}"),
                    (false, true) => format!("{first}{ok}"),
                    (false, false) => format!("{ok}{ok}"),
                };
                let said = lane::Lane::new().run(ask.as_bytes(), &[step]);
                assert_eq!(said.text, want, "{size} by {step}: {}", &ask[..99]);
                assert_eq!(said.is_shut, is_long, "{size} by {step}");
            }
        }
    }
}

/// a body in a landing of its own is answered as one that came with its head, or in pieces
#[test]
fn landings() {
    let post = |path, lines: &str| format!("POST /{path} HTTP/1.1\r\nHost: a\r\n{lines}\r\n");
    let next = "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n";
    let (sized, chunked) = ("Content-Length: 8\r\n", "Transfer-Encoding: chunked\r\n");
    let large = empty("413 Content Too Large", CLOSE);
    for path in ["alone", "few", "sent"] {
        for (lines, body, want) in [
            (sized, "abcdefgh", Some("abcdefgh")),
            (chunked, "8\r\nabcdefgh\r\n0\r\n\r\n", Some("abcdefgh")),
            (chunked, "0\r\n\r\n", Some("")),
            (
                chunked,
                "9\r\nabcdefghi\r\n0\r\n\r\n",
                (path != "few").then_some("abcdefghi"),
            ),
        ] {
            let head = post(path, lines);
            let ask = format!("{head}{body}{next}");
            let want = match want {
                Some(body) => text(body, "") + &text("ok", ""),
                None => large.clone(),
            };
            for steps in [
                vec![ask.len()],
                vec![head.len(), body.len(), next.len()],
                vec![head.len(), ask.len()],
                vec![head.len(), 1, ask.len()],
                vec![head.len() + 1, ask.len()],
                vec![1],
            ] {
                let said = lane::Lane::new().run(ask.as_bytes(), &steps);
                assert_eq!(said.text, want, "{path} {steps:?} {body}");
            }
        }
    }
}

/// a peer that ends in the middle of its request is told so
#[test]
fn halves() {
    for ask in [
        "GET /ok HT",
        "GET /ok HTTP/1.1\r\nHost: a\r\n",
        "POST /echo HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\n2",
    ] {
        for step in [ask.len(), 1] {
            let said = lane::Lane::new().run(ask.as_bytes(), &[step]);
            assert_eq!(said.text, empty("408 Request Timeout", CLOSE), "{ask}");
        }
    }
}

/// a body that is wrong and its peer's end in one landing: what is wrong with the body is said
#[test]
fn ended() {
    let head = "POST /eight HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n";
    for (body, status) in [
        ("14\r\n01234567890123456789\r\n", "413 Content Too Large"),
        ("z\r\n", "400 Bad Request"),
        ("2\r\n", "400 Bad Request"),
    ] {
        let said = lane::Lane::new().last(format!("{head}{body}").as_bytes());
        assert_eq!(said.text, empty(status, CLOSE), "{body}");
    }
}

/// a body that breaks off while it is written leaves nothing of itself in the answer that says so
#[test]
fn torn() {
    let pages = [("torn", "403 Forbidden"), ("well", "200 OK")];
    for (size, (page, status)) in [1, 5, 50, 500, 5000, 20_000]
        .into_iter()
        .flat_map(|size| pages.map(|page| (size, page)))
    {
        let ask = format!("GET /{page}/{size} HTTP/1.1\r\nHost: a\r\n\r\n").repeat(2);
        for line in ["", "Accept-Encoding: gzip\r\n", "Connection: close\r\n"] {
            let ask = ask.replace("\r\n\r\n", &format!("\r\n{line}\r\n"));
            let said = lane::Lane::new().run(ask.as_bytes(), &[ask.len()]);
            let (link, times) = if line.starts_with("Conn") {
                (CLOSE, 1)
            } else {
                ("", 2)
            };
            let want = whole((PLAIN, 4), link, "torn").replace("200 OK", status);
            assert_eq!(said.text, want.repeat(times), "{page} {size} {line}");
        }
    }
}

/// more answers than the wire takes at a time
#[test]
fn pipeline() {
    let ask = "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n".repeat(400);
    for room in [16 << 10, 1500] {
        let said = lane::Lane::with(room).run(ask.as_bytes(), &[ask.len(), 100]);
        assert_eq!(said.text, text("ok", "").repeat(400));
    }
}

#[test]
fn bodies() {
    use std::io::Write as _;
    let address = ring::serve::<false>();
    for size in [1, 100, 5000, 10_240, 16_000, 16_384, 40_000, 5_000_000] {
        let mut peer = dope_test::Server::reach(address).expect("connect");
        let body: Vec<u8> = (0..size).map(|at| (at % 251) as u8).collect();
        let head = "POST /back HTTP/1.1\r\nHost: a\r\n";
        write!(peer, "{head}Content-Length: {size}\r\n\r\n").expect("head");
        peer.write_all(&body).expect("body");
        let answer = http::Answer::read(&mut peer, false).expect("answer");
        assert!(answer.status == 200 && answer.body == body, "{size}");
        let part = &body[..size.min(20_000)];
        for piece in [1, 7, 4096] {
            let mut ask = format!("{head}Transfer-Encoding: chunked\r\n\r\n").into_bytes();
            for part in part.chunks(piece) {
                write!(ask, "{:x}\r\n", part.len()).expect("size");
                ask.extend_from_slice(part);
                ask.extend_from_slice(b"\r\n");
            }
            ask.extend_from_slice(b"0\r\n\r\n");
            peer.write_all(&ask).expect("chunks");
            let answer = http::Answer::read(&mut peer, false).expect("answer");
            assert!(answer.body == part, "{size} {piece}");
        }
    }
}

/// who still writes a head that is too long hears so, and no reset
#[test]
fn loud() {
    use std::io::Write as _;
    let address = ring::serve::<false>();
    for size in [20_000, 40_000, 70_000] {
        for step in [size, 10_000, 1_000] {
            let mut peer = dope_test::Server::reach(address).expect("connect");
            for part in long(size).as_bytes().chunks(step) {
                peer.write_all(part).expect("head");
                thread::sleep(time::Duration::from_micros(part.len() as u64 / 10));
            }
            let answer = http::Answer::last(&mut peer).expect("answer");
            answer.check(431, b"");
        }
    }
}

/// who asks too slowly is told so, who does not read is cut off, nobody else waits for them
#[test]
fn stalls() {
    use std::{
        io::{Read as _, Write as _},
        time::Instant,
    };
    let address = ring::serve::<true>();
    let mut slow = dope_test::Server::reach(address).expect("connect");
    let start = Instant::now();
    slow.write_all(b"G").expect("byte");
    thread::sleep(time::Duration::from_secs(1));
    slow.write_all(b"E").expect("byte");
    http::Answer::last(&mut slow)
        .expect("answer")
        .check(408, b"");
    assert!((1280..2000).contains(&start.elapsed().as_millis()));
    let mut deaf = dope_test::Server::reach(address).expect("connect");
    deaf.write_all(b"GET /fill/5000000 HTTP/1.1\r\nHost: a\r\n\r\n")
        .expect("ask");
    for wait in [0, 1600] {
        thread::sleep(time::Duration::from_millis(wait));
        let mut peer = dope_test::Server::reach(address).expect("connect");
        let answer = http::Answer::ask(&mut peer, "GET /ok", "").expect("answer");
        answer.check(200, b"ok");
    }
    let mut bytes = Vec::new();
    if let Err(cause) = deaf.read_to_end(&mut bytes) {
        use std::io::ErrorKind;
        assert_eq!(cause.kind(), ErrorKind::ConnectionReset);
    }
    assert!(bytes.starts_with(b"HTTP/1.1 200 OK\r\n") && bytes.len() < 5_000_000);
}
