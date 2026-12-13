//! Byte-exact H1 responses for a fixed request corpus, pinned in `golden/h1_conformance.txt`.
//! Run with `SARK_BLESS=1` to record the file after an intended behaviour change.

pub mod common;

use std::{
    convert::Infallible,
    ffi::OsString,
    fs,
    io::{ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    thread,
    time::Duration,
};

use clap::{Arg, Command, value_parser};
use common::server::{MAX_CONNECTIONS, Plan};
use sark_http::{
    field::text::IntError,
    payload::{fixed, response::status::Code},
};

#[sark_fiber::request]
struct Sum {
    #[query("a", default = "0")]
    a: u64,
    #[query("b", default = "0")]
    b: u64,
}

#[sark_fiber::request]
struct SumBody {
    #[query("a", default = "0")]
    a: u64,
    #[ascii_u64_body]
    payload: Result<u64, IntError>,
}

#[sark_fiber::response(json)]
#[status(Code::OK)]
#[header("content-type", "text/plain")]
struct Number {
    body: u64,
}

#[sark_fiber::response(raw)]
#[header("content-type", "text/plain")]
struct Plain<'d> {
    status: Code,
    body: fixed::Body<'d>,
}

#[sark_fiber::static_response(Code::OK, b"ok")]
#[header("content-type", "text/plain")]
struct Fixed;

fn total<'d>(left: u64, right: u64) -> Result<Number, Plain<'d>> {
    left.checked_add(right)
        .map(|body| Number { body })
        .ok_or(Plain {
            status: Code::BAD_REQUEST,
            body: fixed::Body::new(b"overflow"),
        })
}

#[sark_fiber::handler]
#[skip(gzip)]
fn sum(request: Sum) -> Result<Number, Plain<'d>> {
    total(request.a, request.b)
}

#[sark_fiber::handler]
#[skip(gzip)]
fn sum_body(request: SumBody) -> Result<Number, Plain<'d>> {
    match request.payload {
        Ok(value) => total(request.a, value),
        Err(_) => Err(Plain {
            status: Code::BAD_REQUEST,
            body: fixed::Body::new(b"body"),
        }),
    }
}

sark_fiber::define_route! {
    Conformance: () => {
        GET "/ok" => Fixed,
        GET "/sum" => request(query) sum,
        POST "/sum" => request(query) sum_body,
    }
}

const HOST: &str = "Host: a\r\n";

/// Each case is the writes of one connection; a pause separates them.
fn corpus() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let one = |name, text: &str| (name, vec![text.as_bytes().to_vec()]);
    let head = |line: &str, fields: &str| format!("{line}\r\n{fields}\r\n");
    let mut cases = vec![
        one("fixed", &head("GET /ok HTTP/1.1", HOST)),
        one("fixed query", &head("GET /ok?x=1 HTTP/1.1", HOST)),
        one("sum", &head("GET /sum?a=13&b=42 HTTP/1.1", HOST)),
        one("sum defaults", &head("GET /sum HTTP/1.1", HOST)),
        one("sum one key", &head("GET /sum?b=7 HTTP/1.1", HOST)),
        one("sum repeated key", &head("GET /sum?a=1&a=2 HTTP/1.1", HOST)),
        one("sum unknown key", &head("GET /sum?a=1&z=9 HTTP/1.1", HOST)),
        one("sum empty value", &head("GET /sum?a=&b=2 HTTP/1.1", HOST)),
        one("sum no value", &head("GET /sum?a&b=2 HTTP/1.1", HOST)),
        one(
            "sum escaped digit",
            &head("GET /sum?a=%31&b=2 HTTP/1.1", HOST),
        ),
        one("sum escaped key", &head("GET /sum?%61=3 HTTP/1.1", HOST)),
        one("sum bad escape", &head("GET /sum?a=%zz HTTP/1.1", HOST)),
        one("sum letter", &head("GET /sum?a=x HTTP/1.1", HOST)),
        one("sum sign", &head("GET /sum?a=+1 HTTP/1.1", HOST)),
        one(
            "sum max",
            &head("GET /sum?a=18446744073709551615 HTTP/1.1", HOST),
        ),
        one(
            "sum parse overflow",
            &head("GET /sum?a=18446744073709551616 HTTP/1.1", HOST),
        ),
        one(
            "sum add overflow",
            &head("GET /sum?a=18446744073709551615&b=1 HTTP/1.1", HOST),
        ),
        one("sum leading zeros", &head("GET /sum?a=0007 HTTP/1.1", HOST)),
        one("sum control byte", &head("GET /sum?a=\u{1} HTTP/1.1", HOST)),
        one("sum fragment", &head("GET /sum?a=1#f HTTP/1.1", HOST)),
        one("missing", &head("GET /none HTTP/1.1", HOST)),
        one("prefix of route", &head("GET /o HTTP/1.1", HOST)),
        one("longer than route", &head("GET /okay HTTP/1.1", HOST)),
        one("trailing slash", &head("GET /ok/ HTTP/1.1", HOST)),
        one("double slash", &head("GET //ok HTTP/1.1", HOST)),
        one("escaped path", &head("GET /%6fk HTTP/1.1", HOST)),
        one("dot segment", &head("GET /./ok HTTP/1.1", HOST)),
        one("wrong method", &head("POST /ok HTTP/1.1", HOST)),
        one("head method", &head("HEAD /ok HTTP/1.1", HOST)),
        one("options asterisk", &head("OPTIONS * HTTP/1.1", HOST)),
        one("unknown method", &head("BREW /ok HTTP/1.1", HOST)),
        one("lowercase method", &head("get /ok HTTP/1.1", HOST)),
        one("empty method", &head(" /ok HTTP/1.1", HOST)),
        one("two spaces", &head("GET  /ok HTTP/1.1", HOST)),
        one("tab separator", &head("GET\t/ok HTTP/1.1", HOST)),
        one("no version", &head("GET /ok", HOST)),
        one("version 1.2", &head("GET /ok HTTP/1.2", HOST)),
        one("version 2.0", &head("GET /ok HTTP/2.0", HOST)),
        one("lowercase version", &head("GET /ok http/1.1", HOST)),
        one("trailing space", &head("GET /ok HTTP/1.1 ", HOST)),
        one("bare lf line", "GET /ok HTTP/1.1\nHost: a\n\n"),
        one("bare lf end", "GET /ok HTTP/1.1\r\nHost: a\r\n\n"),
        one(
            "leading crlf",
            &format!("\r\n{}", head("GET /ok HTTP/1.1", HOST)),
        ),
        one("absolute form", &head("GET http://b/ok HTTP/1.1", HOST)),
        one("absolute no path", &head("GET http://b HTTP/1.1", HOST)),
        one(
            "absolute bad scheme",
            &head("GET 1http://b/ok HTTP/1.1", HOST),
        ),
        one("authority form", &head("GET b:80 HTTP/1.1", HOST)),
        one("asterisk get", &head("GET * HTTP/1.1", HOST)),
        one("version 1.0", &head("GET /ok HTTP/1.0", "")),
        one("version 1.0 host", &head("GET /ok HTTP/1.0", HOST)),
        one(
            "version 1.0 keep",
            &head("GET /ok HTTP/1.0", "Connection: keep-alive\r\n").repeat(2),
        ),
        one("no host", &head("GET /ok HTTP/1.1", "")),
        one("empty host", &head("GET /ok HTTP/1.1", "Host:\r\n")),
        one(
            "two hosts",
            &head("GET /ok HTTP/1.1", "Host: a\r\nHost: a\r\n"),
        ),
        one(
            "host port",
            &head("GET /ok HTTP/1.1", "Host: a.b-c:8080\r\n"),
        ),
        one("host bad port", &head("GET /ok HTTP/1.1", "Host: a:x\r\n")),
        one("host userinfo", &head("GET /ok HTTP/1.1", "Host: u@a\r\n")),
        one("host ipv6", &head("GET /ok HTTP/1.1", "Host: [::1]:80\r\n")),
        one(
            "host padded",
            &head("GET /ok HTTP/1.1", "Host: \t a \t\r\n"),
        ),
        one(
            "host uppercase name",
            &head("GET /ok HTTP/1.1", "HOST: a\r\n"),
        ),
        one("host space", &head("GET /ok HTTP/1.1", "Host: a b\r\n")),
        one(
            "obs fold",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX: 1\r\n 2\r\n"),
        ),
        one(
            "space before colon",
            &head("GET /ok HTTP/1.1", "Host : a\r\n"),
        ),
        one(
            "empty name",
            &head("GET /ok HTTP/1.1", "Host: a\r\n: v\r\n"),
        ),
        one(
            "name control",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX\u{1}: v\r\n"),
        ),
        one(
            "value control",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX: v\u{1}\r\n"),
        ),
        one(
            "value nul",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX: v\u{0}\r\n"),
        ),
        one(
            "value bare cr",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX: v\rw\r\n"),
        ),
        one(
            "value high",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX: \u{e9}\r\n"),
        ),
        one(
            "empty value",
            &head("GET /ok HTTP/1.1", "Host: a\r\nX:\r\n"),
        ),
        one("no colon", &head("GET /ok HTTP/1.1", "Host: a\r\nX\r\n")),
        one(
            "close",
            &head("GET /ok HTTP/1.1", "Host: a\r\nConnection: close\r\n").repeat(2),
        ),
        one(
            "close list",
            &head("GET /ok HTTP/1.1", "Host: a\r\nConnection: x, Close\r\n"),
        ),
        one(
            "keep alive",
            &head("GET /ok HTTP/1.1", "Host: a\r\nConnection: keep-alive\r\n"),
        ),
        one(
            "connection bad",
            &head("GET /ok HTTP/1.1", "Host: a\r\nConnection: a b\r\n"),
        ),
        one(
            "upgrade half",
            &head("GET /ok HTTP/1.1", "Host: a\r\nConnection: upgrade\r\n"),
        ),
        one(
            "upgrade header only",
            &head("GET /ok HTTP/1.1", "Host: a\r\nUpgrade: x\r\n"),
        ),
        one(
            "upgrade pair",
            &head(
                "GET /ok HTTP/1.1",
                "Host: a\r\nConnection: upgrade\r\nUpgrade: x\r\n",
            ),
        ),
        one(
            "accept gzip",
            &head("GET /ok HTTP/1.1", "Host: a\r\nAccept-Encoding: gzip\r\n"),
        ),
        one(
            "accept refuses identity",
            &head(
                "GET /ok HTTP/1.1",
                "Host: a\r\nAccept-Encoding: identity;q=0\r\n",
            ),
        ),
        one(
            "accept malformed",
            &head("GET /ok HTTP/1.1", "Host: a\r\nAccept-Encoding: ;;\r\n"),
        ),
        one(
            "te header",
            &head("GET /ok HTTP/1.1", "Host: a\r\nTE: trailers\r\n"),
        ),
        one(
            "get length zero",
            &head("GET /ok HTTP/1.1", "Host: a\r\nContent-Length: 0\r\n"),
        ),
        one(
            "get length body",
            &format!(
                "{}xyz",
                head("GET /ok HTTP/1.1", "Host: a\r\nContent-Length: 3\r\n")
            ),
        ),
        one(
            "get chunked",
            &format!(
                "{}0\r\n\r\n",
                head(
                    "GET /ok HTTP/1.1",
                    "Host: a\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "expect unknown",
            &head("GET /ok HTTP/1.1", "Host: a\r\nExpect: fancy\r\n"),
        ),
        one(
            "expect no body",
            &head("GET /ok HTTP/1.1", "Host: a\r\nExpect: 100-continue\r\n"),
        ),
        one(
            "post length",
            &format!(
                "{}20",
                head("POST /sum?a=1 HTTP/1.1", "Host: a\r\nContent-Length: 2\r\n")
            ),
        ),
        one("post no body", &head("POST /sum?a=1 HTTP/1.1", HOST)),
        one(
            "post empty body",
            &head("POST /sum?a=1 HTTP/1.1", "Host: a\r\nContent-Length: 0\r\n"),
        ),
        one(
            "post bad body",
            &format!(
                "{}zz",
                head("POST /sum HTTP/1.1", "Host: a\r\nContent-Length: 2\r\n")
            ),
        ),
        one(
            "post two lengths",
            &format!(
                "{}20",
                head(
                    "POST /sum HTTP/1.1",
                    "Host: a\r\nContent-Length: 2\r\nContent-Length: 2\r\n"
                )
            ),
        ),
        one(
            "post length list",
            &format!(
                "{}20",
                head("POST /sum HTTP/1.1", "Host: a\r\nContent-Length: 2, 2\r\n")
            ),
        ),
        one(
            "post length sign",
            &format!(
                "{}20",
                head("POST /sum HTTP/1.1", "Host: a\r\nContent-Length: +2\r\n")
            ),
        ),
        one(
            "post length zeros",
            &format!(
                "{}20",
                head("POST /sum HTTP/1.1", "Host: a\r\nContent-Length: 002\r\n")
            ),
        ),
        one(
            "post length huge",
            &head(
                "POST /sum HTTP/1.1",
                "Host: a\r\nContent-Length: 99999999999999999999999\r\n",
            ),
        ),
        one(
            "post length over limit",
            &head(
                "POST /sum HTTP/1.1",
                "Host: a\r\nContent-Length: 1048577\r\n",
            ),
        ),
        one(
            "post chunked",
            &format!(
                "{}1\r\n2\r\n1\r\n0\r\n0\r\n\r\n",
                head(
                    "POST /sum?a=1 HTTP/1.1",
                    "Host: a\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "post chunked extension trailer",
            &format!(
                "{}2;x=y\r\n20\r\n0\r\nX-T: 1\r\n\r\n",
                head(
                    "POST /sum HTTP/1.1",
                    "Host: a\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "post chunked bad size",
            &format!(
                "{}z\r\n20\r\n0\r\n\r\n",
                head(
                    "POST /sum HTTP/1.1",
                    "Host: a\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "post chunked banned trailer",
            &format!(
                "{}2\r\n20\r\n0\r\nHost: b\r\n\r\n",
                head(
                    "POST /sum HTTP/1.1",
                    "Host: a\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "post gzip chunked",
            &head(
                "POST /sum HTTP/1.1",
                "Host: a\r\nTransfer-Encoding: gzip, chunked\r\n",
            ),
        ),
        one(
            "post chunked gzip",
            &head(
                "POST /sum HTTP/1.1",
                "Host: a\r\nTransfer-Encoding: chunked, gzip\r\n",
            ),
        ),
        one(
            "post length and chunked",
            &format!(
                "{}0\r\n\r\n",
                head(
                    "POST /sum HTTP/1.1",
                    "Host: a\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n"
                )
            ),
        ),
        one(
            "post chunked 1.0",
            &format!(
                "{}0\r\n\r\n",
                head("POST /sum HTTP/1.0", "Transfer-Encoding: chunked\r\n")
            ),
        ),
        one(
            "post expect",
            &format!(
                "{}20",
                head(
                    "POST /sum?a=1 HTTP/1.1",
                    "Host: a\r\nContent-Length: 2\r\nExpect: 100-continue\r\n"
                )
            ),
        ),
        one(
            "pipeline mixed",
            &[
                head("GET /ok HTTP/1.1", HOST),
                head("GET /sum?a=1&b=2 HTTP/1.1", HOST),
                format!(
                    "{}20",
                    head("POST /sum?a=1 HTTP/1.1", "Host: a\r\nContent-Length: 2\r\n")
                ),
                head("GET /none HTTP/1.1", HOST),
                head("GET /ok HTTP/1.1", HOST),
            ]
            .concat(),
        ),
        one(
            "pipeline then garbage",
            &format!("{}{}", head("GET /ok HTTP/1.1", HOST), "\u{1}\u{2}\r\n\r\n"),
        ),
        one("pipeline long", &head("GET /ok HTTP/1.1", HOST).repeat(400)),
        one(
            "field count limit",
            &head(
                "GET /ok HTTP/1.1",
                &format!("{HOST}{}", "X: 1\r\n".repeat(127)),
            ),
        ),
        one(
            "field count over",
            &head(
                "GET /ok HTTP/1.1",
                &format!("{HOST}{}", "X: 1\r\n".repeat(128)),
            ),
        ),
        one(
            "field line limit",
            &head(
                "GET /ok HTTP/1.1",
                &format!("{HOST}X: {}\r\n", "v".repeat(8192 - 5)),
            ),
        ),
        one(
            "field line over",
            &head(
                "GET /ok HTTP/1.1",
                &format!("{HOST}X: {}\r\n", "v".repeat(8192 - 4)),
            ),
        ),
        one(
            "path long",
            &head(&format!("GET /{} HTTP/1.1", "p".repeat(9000)), HOST),
        ),
        one("eof in line", "GET /ok HT"),
        one("eof in fields", "GET /ok HTTP/1.1\r\nHost: a\r\n"),
        one(
            "eof in body",
            &format!(
                "{}2",
                head("POST /sum HTTP/1.1", "Host: a\r\nContent-Length: 2\r\n")
            ),
        ),
    ];
    let whole = head(
        "GET /sum?a=13&b=42 HTTP/1.1",
        "Host: a\r\nX-Pad: one two\r\n",
    );
    cases.push((
        "split every byte",
        whole.bytes().map(|byte| vec![byte]).collect(),
    ));
    let post = format!(
        "{}6\r\n123456\r\n0\r\n\r\n",
        head(
            "POST /sum?a=1 HTTP/1.1",
            "Host: a\r\nTransfer-Encoding: chunked\r\n"
        )
    );
    cases.push((
        "split chunked every byte",
        post.bytes().map(|byte| vec![byte]).collect(),
    ));
    let fixed = format!(
        "{}123456",
        head("POST /sum?a=1 HTTP/1.1", "Host: a\r\nContent-Length: 6\r\n")
    );
    cases.push((
        "split fixed every byte",
        fixed.bytes().map(|byte| vec![byte]).collect(),
    ));
    let twice = head("GET /ok HTTP/1.1", HOST).repeat(2);
    let (first, second) = twice.as_bytes().split_at(twice.len() / 2 + 3);
    cases.push(("split inside second", vec![first.to_vec(), second.to_vec()]));
    cases
}

fn exchange(address: SocketAddr, writes: &[Vec<u8>]) -> Vec<u8> {
    let mut socket = TcpStream::connect(address).expect("connect");
    socket.set_nodelay(true).expect("nodelay");
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read deadline");
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("write deadline");
    for (index, bytes) in writes.iter().enumerate() {
        if index != 0 {
            thread::sleep(Duration::from_millis(2));
        }
        if let Err(error) = socket.write_all(bytes) {
            match error.kind() {
                ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => break,
                _ => panic!("write request: {error}"),
            }
        }
    }
    thread::sleep(Duration::from_millis(20));
    if let Err(error) = socket.shutdown(Shutdown::Write) {
        assert_eq!(error.kind(), ErrorKind::NotConnected, "{error}");
    }
    let mut reply = Vec::new();
    if let Err(error) = socket.read_to_end(&mut reply) {
        assert_eq!(error.kind(), ErrorKind::ConnectionReset, "{error}");
    }
    reply
}

/// Replaces each `Date` value, which is the only wall-clock dependent part of a reply.
fn render(name: &str, reply: &[u8]) -> String {
    let mut text = format!("## {name}\n");
    for line in reply.split_inclusive(|&byte| byte == b'\n') {
        if line.starts_with(b"Date: ") {
            text.push_str("Date: <date>\\r\\n\n");
            continue;
        }
        for &byte in line {
            match byte {
                b'\r' => text.push_str("\\r"),
                b'\n' => text.push_str("\\n\n"),
                0x20..=0x7e if byte != b'\\' => text.push(char::from(byte)),
                _ => text.push_str(&format!("\\x{byte:02x}")),
            }
        }
    }
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text
}

#[test]
fn matches_golden() {
    let bless = Command::new("h1_conformance")
        .arg(
            Arg::new("bless")
                .env("SARK_BLESS")
                .value_parser(value_parser!(OsString)),
        )
        .get_matches_from(["h1_conformance"])
        .remove_one::<OsString>("bless")
        .is_some();
    let (pair, plan) = Plan::isolated().expect("isolated listener");
    let mut actual = String::new();
    pair.run(
        |context, listener| {
            Plan::try_plain::<Conformance, _>(
                plan.with_bound(listener),
                context,
                (),
                sark_fiber::Config::new(MAX_CONNECTIONS),
            )
            .expect("server execution");
            Ok::<(), Infallible>(())
        },
        |address| {
            for (name, writes) in corpus() {
                actual.push_str(&render(name, &exchange(address, &writes)));
            }
        },
    )
    .expect("H1 test server");
    let path = "tests/golden/h1_conformance.txt";
    if bless {
        fs::write(path, &actual).expect("record golden");
        return;
    }
    let golden = fs::read_to_string(path).expect("golden file; record it with SARK_BLESS=1");
    for (index, (want, got)) in golden.split("## ").zip(actual.split("## ")).enumerate() {
        assert_eq!(got, want, "case {index} differs from the golden file");
    }
    assert_eq!(
        actual.len(),
        golden.len(),
        "case count differs from the golden file"
    );
}
