const SMALL: &[u8] = b"GET /pipeline HTTP/1.1\r\nHost: localhost:8080\r\n\r\n";
const LARGE: &[u8] = b"GET /pipeline HTTP/1.1\r\nHost: localhost:8080\r\nUser-Agent: curl/8.0\r\nAccept: */*\r\nAccept-Encoding: gzip\r\nConnection: keep-alive\r\n\r\n";

const BROWSER: &[u8; 700] = b"GET /articles/rust?view=full HTTP/1.1\r\n\
    Host: www.example.org\r\n\
    Connection: keep-alive\r\n\
    sec-ch-ua: \"Chromium\";v=\"140\", \"Not=A?Brand\";v=\"24\", \"Google Chrome\";v=\"140\"\r\n\
    sec-ch-ua-mobile: ?0\r\n\
    sec-ch-ua-platform: \"Linux\"\r\n\
    Upgrade-Insecure-Requests: 1\r\n\
    User-Agent: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36\r\n\
    Accept: text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7\r\n\
    Sec-Fetch-Site: same-origin\r\n\
    Referer: https://www.example.org/articles/systems-programming/ownership-and-borrowing/1\r\n\
    Accept-Encoding: gzip, deflate, br, zstd\r\n\
    Accept-Language: en-US,en;q=0.9\r\n\r\n";

#[test]
fn refused() {
    use sark::Refusal;
    for (text, error) in [
        (&b"TRACE / HTTP/1.1\r\nHost:x\r\n\r\n"[..], Refusal::Unknown),
        (b"get / HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Unknown),
        (b"G(ET / HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b" / HTTP/1.1\r\n\r\n", Refusal::Bad),
        (b"GET  / HTTP/1.1\r\n\r\n", Refusal::Bad),
        (b"GET\t/ HTTP/1.1\r\n\r\n", Refusal::Bad),
        (b"GET /\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.2\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/2.0\r\n\r\n", Refusal::Version),
        (b"GET / http/1.1\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1 \r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\r\n\n", Refusal::Bad),
        (b"GET /?x=\x01 HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET /?x=%zz HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET /#a HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET 1http://x/ HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET ftp://x/ HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET x:80 HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET * HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"CONNECT / HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"CONNECT x HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"CONNECT x: HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"CONNECT x:65536 HTTP/1.1\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET http://x/ HTTP/1.1\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost::80\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x:y\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:u@x\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:a b\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:a%zz\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:a:+1\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:a:000001\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x:80 \t1\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\x0b\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:[::1\r\nX:]\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\r\nX:y\r\nhOSt:z\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\r\nHost:x\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx:v\r\n x\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx :v\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\n:v\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx\x01:v\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx:\x01\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx:\0\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx:\ra\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nx\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.0\r\nConnection:a b\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\r\nExpect:foo\r\n\r\n", Refusal::Expect),
        (b"POST / HTTP/1.0\r\nContent-Length:2\r\nContent-Length:2\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.0\r\nContent-Length:1,2\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.0\r\nContent-Length:+2\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.0\r\nContent-Length:9223372036854775808\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.0\r\nContent-Length:18446744073709551616\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:gzip,chunked\r\n\r\n", Refusal::Unknown),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:chunked,gzip\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:gzip,chunked,gzip\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:gzip,chunked\r\nContent-Length:0\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:chunked\r\nTransfer-Encoding:chunked\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nContent-Length:0\r\nTransfer-Encoding:chunked\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:chunked\r\nContent-Length:1\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.0\r\nTransfer-Encoding:chunked\r\n\r\n", Refusal::Bad),
        (b"POST / HTTP/1.1\r\nHost:x\r\nContent-Type:a\r\nContent-Type:a\r\n\r\n", Refusal::Bad),
        (b"GET / HTTP/1.1\r\nHost:x\r\nUpgrade:a\r\nUpgrade:a\r\n\r\n", Refusal::Bad),
    ] {
        assert_eq!(sark_h1::Head::read(text).err(), Some(error), "{text:?}");
    }
}

fn cuts(text: &[u8]) {
    for end in 0..text.len() {
        assert!(
            matches!(sark_h1::Head::read(&text[..end]), Ok(None)),
            "{text:?} {end}"
        );
    }
}

#[test]
fn requests() {
    use sark_h1::{Body, Chunks};
    for (text, body, path, query, host, last) in [
        (SMALL, Body::None, "/pipeline", "", "localhost:8080", false),
        (LARGE, Body::None, "/pipeline", "", "localhost:8080", false),
        (BROWSER, Body::None, "/articles/rust", "view=full", "www.example.org", false),
        (b"GET / HTTP/1.1\r\nHosts:x\r\nhOsT:\t [::1]:65535\t \r\n\r\n", Body::None, "/", "", "[::1]:65535", false),
        (b"GET /%aa?q=%23 HTTP/1.1\r\nHost:a%62:00080\r\n\r\n", Body::None, "/%aa", "q=%23", "a%62:00080", false),
        (b"\r\n\r\nHEAD /a//b/../%61?x=2 HTTP/1.1\r\nHOST: \tx \r\nConnection: keep-alive, CLOSE\r\n\r\n", Body::None, "/a//b/../%61", "x=2", "x", true),
        (b"GET http://a HTTP/1.1\r\nHost:b\r\n\r\n", Body::None, "/", "", "a", false),
        (b"GET HTTPS://a?b HTTP/1.1\r\nHost:b\r\n\r\n", Body::None, "/", "b", "a", false),
        (b"GET https://x:3/p?q HTTP/1.0\r\n\r\n", Body::None, "/p", "q", "x:3", true),
        (b"CONNECT [::1]:443 HTTP/1.1\r\nHost:y\r\n\r\n", Body::None, "", "", "[::1]:443", false),
        (b"OPTIONS * HTTP/1.1\r\nHost:[::1]\r\n\r\n", Body::None, "*", "", "[::1]", false),
        (b"GET / HTTP/1.0\r\nExpect:no\r\nX:\xff\r\nY:\r\n\r\n", Body::None, "/", "", "", true),
        (b"POST / HTTP/1.0\r\nHost:x\r\nConnection: Keep-Alive\r\nContent-length:0007\r\n\r\n", Body::sized(7), "/", "", "x", false),
        (b"GET / HTTP/1.1\r\nHost:x\r\nTE: trailers\r\nContent-Length:0\r\n\r\n", Body::sized(0), "/", "", "x", false),
        (b"GET / HTTP/1.1\r\nHost:x\r\nTransfer-Encoding:Chunked\r\n\r\n", Body::Chunked(Chunks::NEW), "/", "", "x", false),
        (b"POST / HTTP/1.1\r\nHost:x\r\nContent-Length:9223372036854775807\r\n\r\n", Body::sized(i64::MAX as u64), "/", "", "x", false),
    ] {
        use dope_manifold::io::Seen;
        use dope_test::{Clock, Turn};
        use sark::head::{Host, Kept};
        use sark_h1::Said;
        cuts(text);
        let input = [text, SMALL].concat();
        let read = sark_h1::Head::read(&input).expect("valid").expect("whole");
        assert_eq!(read.rest, SMALL);
        assert_eq!(read.head.text, text.trim_ascii_start());
        assert_eq!(read.after.left, body);
        assert_eq!(read.after.said.contains(Said::LAST), last);
        assert!(!read.head.body.expect);
        let turn = Turn::new();
        let pass = turn.pass(Clock::tick(0));
        let kept = Kept::new(&read.head, b"", 0, &Seen::from(&pass)).expect("kept");
        let head = kept.head();
        assert_eq!(head.body.length, read.head.body.length);
        assert_eq!(head.target.path, path.as_bytes());
        assert_eq!(head.target.query, query.as_bytes());
        assert_eq!(head.host.map_or(&b""[..], Host::get), host.as_bytes());
    }
}

#[test]
fn fields() {
    for (extra, upgrade) in [
        ("Upgrade: ws\r\n", None),
        ("Connection: Upgrade\r\n", None),
        (
            "Connection: , upgrade\r\nConnection: other\r\nUpgrade: ws\r\n",
            Some(&b"ws"[..]),
        ),
    ] {
        use sark::head::Coding;
        let text = format!(
            "POST / HTTP/1.1\r\nHost:x\r\nExpect:100-continue\r\nContent-Type:t\r\nAccept-Encoding:gzip, identity;q=0\r\n{extra}\r\n"
        );
        cuts(text.as_bytes());
        let read = sark_h1::Head::read(text.as_bytes())
            .expect("valid")
            .expect("whole");
        assert!(read.head.body.expect);
        assert_eq!(read.head.body.upgrade, upgrade);
        assert_eq!(read.head.body.media, Some(&b"t"[..]));
        assert_eq!(read.head.accept.weight(Coding::Plain), 0);
        assert!(read.head.lines.count() >= 5);
    }
}

#[test]
fn both() {
    use dope_test::Dice;
    let firsts = [
        "GET / HTTP/1.1",
        "GET /pipeline HTTP/1.1",
        "POST /a?b=1 HTTP/1.1",
        "HEAD / HTTP/1.1",
        "GET /a%20b?x=%zz HTTP/1.1",
        "GET /a/long/path/that/fills/more/than/one/block/of/sixty/four/bytes?q=0123456789 HTTP/1.1",
        "GET http://x/y HTTP/1.1",
        "OPTIONS * HTTP/1.1",
        "CONNECT x:80 HTTP/1.1",
        "GET / HTTP/1.0",
        "GET /",
        "GET  / HTTP/1.1",
        "get / HTTP/1.1",
        "GET /\u{e9} HTTP/1.1",
        "GET /a\tb HTTP/1.1",
        "",
        "POST/ HTTP/1.1",
        "GET ? HTTP/1.1",
        "GET /?? HTTP/1.1",
        "GET /a#b HTTP/1.1",
    ];
    let lines = [
        "Host: localhost:8080",
        "Host: www.example.org",
        "host:x",
        "Host: a b",
        "Host: ",
        "Host: x:99999",
        "Host: 127.0.0.1:18080",
        "Host: a-very-long-name.of-a-host.example.org",
        "Host: api.internal.example.com:65535",
        "Host: [::1]:80",
        "Hosts: x",
        "Accept: */*",
        "Content-Length: 3",
        "Content-Length: x",
        "Transfer-Encoding: chunked",
        "Transfer-Encoding: gzip, chunked",
        "Connection: close",
        "Connection: keep-alive, upgrade",
        "Upgrade: ws",
        "Expect: 100-continue",
        "Expect: x",
        "Accept-Encoding: gzip, deflate, br, zstd",
        "Accept-Encoding: gzip;q=0",
        "Content-Type: text/plain",
        "Cookie: a=b; c=d",
        " folded",
        "no colon",
        "x : y",
        "x:\ty",
        "x: \u{e9}",
        "User-Agent: Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36",
    ];
    let mut dice = Dice(0x5851_f42d_4c95_7f2d);
    let mut whole = 0;
    for _ in 0..400_000 {
        let mut text = dice.pick(&firsts).to_owned();
        text.push_str(if dice.roll(60) == 0 { "\n" } else { "\r\n" });
        if dice.roll(4) != 0 {
            text.push_str(dice.pick(&lines[..2]));
            text.push_str("\r\n");
        }
        for _ in 0..dice.roll(5) {
            text.push_str(dice.pick(&lines));
            text.push_str(if dice.roll(60) == 0 {
                dice.pick(&["\r", "\n", "\0\r\n", "\r\r\n"])
            } else {
                "\r\n"
            });
        }
        text.push_str("\r\n");
        text.push_str(dice.pick(&["", "abc", "GET / HTTP/1.1\r\n"]));
        let mut text = text.into_bytes();
        if dice.roll(4) == 0 {
            let at = dice.roll(text.len());
            text[at] = dice.roll(256) as u8;
        }
        if dice.roll(4) == 0 {
            text.truncate(dice.roll(text.len() + 1));
        }
        let late = [b"\r\n", text.as_slice()].concat();
        let (one, two) = (sark_h1::Head::read(&text), sark_h1::Head::read(&late));
        assert_eq!(
            format!("{one:?}"),
            format!("{two:?}"),
            "{}",
            text.escape_ascii()
        );
        whole += usize::from(matches!(one, Ok(Some(_))));
    }
    assert!(whole > 30_000, "{whole}");
}
