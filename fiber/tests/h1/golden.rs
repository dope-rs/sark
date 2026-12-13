//! Byte-exact H1 responses for a fixed request corpus, pinned in `golden/h1_conformance.txt`.
//! Run with `SARK_BLESS=1` to record the file after an intended behaviour change.

use std::{
    convert::Infallible,
    ffi::OsString,
    fmt::Write as _,
    fs,
    io::{ErrorKind, Read, Write},
    iter::repeat_n,
    net::{Shutdown, SocketAddr, TcpStream},
    slice::Chunks,
    thread,
    time::Duration,
};

use crate::common::server::{MAX_CONNECTIONS, Plan};
use clap::{Arg, Command, value_parser};
use sark_core::http::{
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

/// Each case is the writes of one connection; a pause separates them.
fn corpus(address: SocketAddr, actual: &mut String) {
    let mut reply = Vec::new();
    let mut run = |name: &str, text: &str, width| {
        reply.clear();
        exchange(address, text.as_bytes().chunks(width), &mut reply);
        render(actual, name, &reply);
    };
    for &(name, text) in &[
        ("fixed", "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("fixed query", "GET /ok?x=1 HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("sum", "GET /sum?a=13&b=42 HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("sum defaults", "GET /sum HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("sum one key", "GET /sum?b=7 HTTP/1.1\r\nHost: a\r\n\r\n"),
        (
            "sum repeated key",
            "GET /sum?a=1&a=2 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum unknown key",
            "GET /sum?a=1&z=9 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum empty value",
            "GET /sum?a=&b=2 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        ("sum no value", "GET /sum?a&b=2 HTTP/1.1\r\nHost: a\r\n\r\n"),
        (
            "sum escaped digit",
            "GET /sum?a=%31&b=2 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum escaped key",
            "GET /sum?%61=3 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum bad escape",
            "GET /sum?a=%zz HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        ("sum letter", "GET /sum?a=x HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("sum sign", "GET /sum?a=+1 HTTP/1.1\r\nHost: a\r\n\r\n"),
        (
            "sum max",
            "GET /sum?a=18446744073709551615 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum parse overflow",
            "GET /sum?a=18446744073709551616 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum add overflow",
            "GET /sum?a=18446744073709551615&b=1 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum leading zeros",
            "GET /sum?a=0007 HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "sum control byte",
            "GET /sum?a=\u{1} HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        ("sum fragment", "GET /sum?a=1#f HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("missing", "GET /none HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("prefix of route", "GET /o HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("longer than route", "GET /okay HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("trailing slash", "GET /ok/ HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("double slash", "GET //ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("escaped path", "GET /%6fk HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("dot segment", "GET /./ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("wrong method", "POST /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("head method", "HEAD /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("options asterisk", "OPTIONS * HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("unknown method", "BREW /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("lowercase method", "get /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("empty method", " /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("two spaces", "GET  /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("tab separator", "GET\t/ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("no version", "GET /ok\r\nHost: a\r\n\r\n"),
        ("version 1.2", "GET /ok HTTP/1.2\r\nHost: a\r\n\r\n"),
        ("version 2.0", "GET /ok HTTP/2.0\r\nHost: a\r\n\r\n"),
        ("lowercase version", "GET /ok http/1.1\r\nHost: a\r\n\r\n"),
        ("trailing space", "GET /ok HTTP/1.1 \r\nHost: a\r\n\r\n"),
        ("bare lf line", "GET /ok HTTP/1.1\nHost: a\n\n"),
        ("bare lf end", "GET /ok HTTP/1.1\r\nHost: a\r\n\n"),
        ("leading crlf", "\r\nGET /ok HTTP/1.1\r\nHost: a\r\n\r\n"),
        (
            "absolute form",
            "GET http://b/ok HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "absolute no path",
            "GET http://b HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "absolute bad scheme",
            "GET 1http://b/ok HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        ("authority form", "GET b:80 HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("asterisk get", "GET * HTTP/1.1\r\nHost: a\r\n\r\n"),
        ("version 1.0", "GET /ok HTTP/1.0\r\n\r\n"),
        ("version 1.0 host", "GET /ok HTTP/1.0\r\nHost: a\r\n\r\n"),
        (
            "version 1.0 keep",
            "GET /ok HTTP/1.0\r\nConnection: keep-alive\r\n\r\nGET /ok HTTP/1.0\r\nConnection: keep-alive\r\n\r\n",
        ),
        ("no host", "GET /ok HTTP/1.1\r\n\r\n"),
        ("empty host", "GET /ok HTTP/1.1\r\nHost:\r\n\r\n"),
        (
            "two hosts",
            "GET /ok HTTP/1.1\r\nHost: a\r\nHost: a\r\n\r\n",
        ),
        ("host port", "GET /ok HTTP/1.1\r\nHost: a.b-c:8080\r\n\r\n"),
        ("host bad port", "GET /ok HTTP/1.1\r\nHost: a:x\r\n\r\n"),
        ("host userinfo", "GET /ok HTTP/1.1\r\nHost: u@a\r\n\r\n"),
        ("host ipv6", "GET /ok HTTP/1.1\r\nHost: [::1]:80\r\n\r\n"),
        ("host padded", "GET /ok HTTP/1.1\r\nHost: \t a \t\r\n\r\n"),
        ("host uppercase name", "GET /ok HTTP/1.1\r\nHOST: a\r\n\r\n"),
        ("host space", "GET /ok HTTP/1.1\r\nHost: a b\r\n\r\n"),
        (
            "obs fold",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: 1\r\n 2\r\n\r\n",
        ),
        ("space before colon", "GET /ok HTTP/1.1\r\nHost : a\r\n\r\n"),
        ("empty name", "GET /ok HTTP/1.1\r\nHost: a\r\n: v\r\n\r\n"),
        (
            "name control",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX\u{1}: v\r\n\r\n",
        ),
        (
            "value control",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: v\u{1}\r\n\r\n",
        ),
        (
            "value nul",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: v\u{0}\r\n\r\n",
        ),
        (
            "value bare cr",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: v\rw\r\n\r\n",
        ),
        (
            "value high",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: \u{e9}\r\n\r\n",
        ),
        ("empty value", "GET /ok HTTP/1.1\r\nHost: a\r\nX:\r\n\r\n"),
        ("no colon", "GET /ok HTTP/1.1\r\nHost: a\r\nX\r\n\r\n"),
        (
            "close",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\nGET /ok HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
        ),
        (
            "close list",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: x, Close\r\n\r\n",
        ),
        (
            "keep alive",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: keep-alive\r\n\r\n",
        ),
        (
            "connection bad",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: a b\r\n\r\n",
        ),
        (
            "upgrade half",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: upgrade\r\n\r\n",
        ),
        (
            "upgrade header only",
            "GET /ok HTTP/1.1\r\nHost: a\r\nUpgrade: x\r\n\r\n",
        ),
        (
            "upgrade pair",
            "GET /ok HTTP/1.1\r\nHost: a\r\nConnection: upgrade\r\nUpgrade: x\r\n\r\n",
        ),
        (
            "accept gzip",
            "GET /ok HTTP/1.1\r\nHost: a\r\nAccept-Encoding: gzip\r\n\r\n",
        ),
        (
            "accept refuses identity",
            "GET /ok HTTP/1.1\r\nHost: a\r\nAccept-Encoding: identity;q=0\r\n\r\n",
        ),
        (
            "accept malformed",
            "GET /ok HTTP/1.1\r\nHost: a\r\nAccept-Encoding: ;;\r\n\r\n",
        ),
        (
            "te header",
            "GET /ok HTTP/1.1\r\nHost: a\r\nTE: trailers\r\n\r\n",
        ),
        (
            "get length zero",
            "GET /ok HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n",
        ),
        (
            "get length body",
            "GET /ok HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nxyz",
        ),
        (
            "get chunked",
            "GET /ok HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        ),
        (
            "expect unknown",
            "GET /ok HTTP/1.1\r\nHost: a\r\nExpect: fancy\r\n\r\n",
        ),
        (
            "expect no body",
            "GET /ok HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\n\r\n",
        ),
        (
            "post length",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\n20",
        ),
        ("post no body", "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\n\r\n"),
        (
            "post empty body",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n",
        ),
        (
            "post bad body",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\nzz",
        ),
        (
            "post two lengths",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n20",
        ),
        (
            "post length list",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 2, 2\r\n\r\n20",
        ),
        (
            "post length sign",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: +2\r\n\r\n20",
        ),
        (
            "post length zeros",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 002\r\n\r\n20",
        ),
        (
            "post length huge",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 99999999999999999999999\r\n\r\n",
        ),
        (
            "post length over limit",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 1048577\r\n\r\n",
        ),
        (
            "post chunked",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n2\r\n1\r\n0\r\n0\r\n\r\n",
        ),
        (
            "post chunked extension trailer",
            "POST /sum HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n2;x=y\r\n20\r\n0\r\nX-T: 1\r\n\r\n",
        ),
        (
            "post chunked bad size",
            "POST /sum HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nz\r\n20\r\n0\r\n\r\n",
        ),
        (
            "post chunked banned trailer",
            "POST /sum HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n20\r\n0\r\nHost: b\r\n\r\n",
        ),
        (
            "post gzip chunked",
            "POST /sum HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
        ),
        (
            "post chunked gzip",
            "POST /sum HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked, gzip\r\n\r\n",
        ),
        (
            "post length and chunked",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        ),
        (
            "post chunked 1.0",
            "POST /sum HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        ),
        (
            "post expect",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nExpect: 100-continue\r\n\r\n20",
        ),
        (
            "pipeline mixed",
            "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n\
             GET /sum?a=1&b=2 HTTP/1.1\r\nHost: a\r\n\r\n\
             POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\n20\
             GET /none HTTP/1.1\r\nHost: a\r\n\r\n\
             GET /ok HTTP/1.1\r\nHost: a\r\n\r\n",
        ),
        (
            "pipeline then garbage",
            "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n\u{1}\u{2}\r\n\r\n",
        ),
    ] {
        run(name, text, text.len());
    }
    let mut long = "GET /ok HTTP/1.1\r\nHost: a\r\n\r\n".repeat(400);
    run("pipeline long", &long, long.len());
    for (limit, over, prefix, unit, count, end) in [
        (
            "field count limit",
            "field count over",
            "GET /ok HTTP/1.1\r\nHost: a\r\n",
            "X: 1\r\n",
            127,
            "\r\n",
        ),
        (
            "field line limit",
            "field line over",
            "GET /ok HTTP/1.1\r\nHost: a\r\nX: ",
            "v",
            8192 - 5,
            "\r\n\r\n",
        ),
    ] {
        long.clear();
        long.push_str(prefix);
        long.extend(repeat_n(unit, count));
        let at = long.len();
        long.push_str(end);
        run(limit, &long, long.len());
        long.truncate(at);
        long.push_str(unit);
        long.push_str(end);
        run(over, &long, long.len());
    }
    long.clear();
    long.push_str("GET /");
    long.extend(repeat_n('p', 9000));
    long.push_str(" HTTP/1.1\r\nHost: a\r\n\r\n");
    run("path long", &long, long.len());
    for (name, text) in [
        ("eof in line", "GET /ok HT"),
        ("eof in fields", "GET /ok HTTP/1.1\r\nHost: a\r\n"),
        (
            "eof in body",
            "POST /sum HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\n2",
        ),
    ] {
        run(name, text, text.len());
    }
    for (name, text) in [
        (
            "split every byte",
            "GET /sum?a=13&b=42 HTTP/1.1\r\nHost: a\r\nX-Pad: one two\r\n\r\n",
        ),
        (
            "split chunked every byte",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n123456\r\n0\r\n\r\n",
        ),
        (
            "split fixed every byte",
            "POST /sum?a=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 6\r\n\r\n123456",
        ),
    ] {
        run(name, text, 1);
    }
    let twice = "GET /ok HTTP/1.1\r\nHost: a\r\n\r\nGET /ok HTTP/1.1\r\nHost: a\r\n\r\n";
    run("split inside second", twice, twice.len() / 2 + 3);
}

fn exchange(address: SocketAddr, writes: Chunks<'_, u8>, reply: &mut Vec<u8>) {
    let mut socket = TcpStream::connect(address).expect("connect");
    socket.set_nodelay(true).expect("nodelay");
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read deadline");
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("write deadline");
    for (index, bytes) in writes.enumerate() {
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
    if let Err(error) = socket.read_to_end(reply) {
        assert_eq!(error.kind(), ErrorKind::ConnectionReset, "{error}");
    }
}

/// Replaces each `Date` value, which is the only wall-clock dependent part of a reply.
fn render(text: &mut String, name: &str, reply: &[u8]) {
    writeln!(text, "## {name}").expect("case");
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
                _ => write!(text, "\\x{byte:02x}").expect("escape"),
            }
        }
    }
    if !text.ends_with('\n') {
        text.push('\n');
    }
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
        |address| corpus(address, &mut actual),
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
