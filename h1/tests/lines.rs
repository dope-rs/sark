const TOKEN: &[u8] = b"!#$%&'*+-.^_`|~";

#[derive(Debug, PartialEq, Eq)]
enum Plain<'a> {
    Bad,
    More,
    End(&'a [u8]),
}

type Pairs<'a> = Vec<(&'a [u8], &'a [u8])>;

/// the lines of a head, letter by letter
fn plain<'a>(text: &'a [u8], pairs: &mut Pairs<'a>) -> Plain<'a> {
    let mut rest = text;
    loop {
        match rest {
            [] | [b'\r'] => return Plain::More,
            [b'\r', b'\n', rest @ ..] => return Plain::End(rest),
            _ => {}
        }
        let is_name = |byte: &&u8| byte.is_ascii_alphanumeric() || TOKEN.contains(byte);
        let len = rest.iter().take_while(is_name).count();
        if len == rest.len() {
            return Plain::More;
        }
        if len == 0 || rest[len] != b':' {
            return Plain::Bad;
        }
        let value = &rest[len + 1..];
        let is_value = |byte: &&u8| **byte >= b' ' || **byte == b'\t';
        let size = value.iter().take_while(is_value).count();
        match &value[size..] {
            [] | [b'\r'] => return Plain::More,
            [b'\r', b'\n', tail @ ..] => {
                pairs.push((&rest[..len], value[..size].trim_ascii()));
                rest = tail;
            }
            _ => return Plain::Bad,
        }
    }
}

/// names that say nothing to a server, so that only the reading is judged
fn check(text: &[u8]) {
    let mut pairs = Vec::new();
    let want = plain(text, &mut pairs);
    for path in [
        "/",
        "/a/path/that/is/longer/than/one/block/of/sixty-four/bytes/0123",
    ] {
        let all = [format!("GET {path} HTTP/1.0\r\n").as_bytes(), text].concat();
        use sark_h1::Head;
        let got = match Head::read(&all) {
            Err(refusal) => {
                use sark::Refusal;
                assert_eq!(refusal, Refusal::Bad);
                Plain::Bad
            }
            Ok(None) => Plain::More,
            Ok(Some(read)) => {
                let lines = read.head.lines;
                let found: Pairs<'_> = lines
                    .map(|(name, value)| (name.raw(), value.raw()))
                    .collect();
                assert_eq!(found, pairs, "{:?}", text.escape_ascii());
                assert_eq!(read.head.text.len() + read.rest.len(), all.len());
                Plain::End(read.rest)
            }
        };
        assert_eq!(got, want, "{:?}", text.escape_ascii());
    }
}

#[test]
fn borders() {
    for byte in 0..=u8::MAX {
        check(&[byte, b'a', b':', b'x', b'\r', b'\n']);
        check(&[b'a', b':', byte, b'x', b'\r', b'\n']);
        check(&[b'a', b':', byte, b'x', b'\r', b'\n', b'\r', b'\n']);
    }
    for pad in 0..200 {
        for tail in ["", "x", "\r\n", "GET / HTTP/1.1\r\n"] {
            for value in ["", "v", "a\tb", "\t", " v \t", "é"] {
                let text = format!("a:{}\r\nc: {value}\r\nb: 1\r\n\r\n{tail}", "v".repeat(pad));
                check(text.as_bytes());
            }
            for bad in ["\n", "\r", "\0", "\x1f", " \r\r\n", "\r\n x", "\r\n\tx"] {
                let text = format!("a:{}{bad}\r\nc: v\r\n\r\n{tail}", "v".repeat(pad));
                check(text.as_bytes());
            }
        }
        let name = "n".repeat(pad);
        for line in ["", ":", ": v", " : v", "\t: v", "(: v", "é: v"] {
            check(format!("{name}{line}\r\n\r\n").as_bytes());
            check(format!("a: b\r\n{name}{line}\r\nc:x\r\n\r\n").as_bytes());
        }
    }
}

#[test]
fn cuts() {
    let text = b"Hosts: www.example.org:8080\r\nsec-ch-ua-platform: \"Linux\"\r\nX-Request-Id:7d0e\r\n\
        A-Name-That-Is-Longer-Than-Two-Words-Of-Sixteen: \t yes \r\nUpgrade-Insecure-Requests: 1\r\n\
        Sec-Fetch-User: ?1\r\nCookie: a=b; c=d; e=0123456789012345678901234567890123456789\r\n\
        A:\r\nContent-Lengt: 12\r\nContent-Lengthx: 9\r\nTransfer_Encoding: chunked\r\n\
        transfer-encodinh: x\r\n\r\nhello world!";
    for from in 0..80 {
        for end in from..=text.len() {
            check(&text[from..end]);
        }
    }
}

#[test]
fn random() {
    use dope_test::Dice;
    let names = [
        "hos",
        "a",
        "A",
        "Content-Lengt",
        "X-Request-Id",
        "sec-fetch-user",
        "Upgrade-Insecure-Requests",
        "",
        "x y",
        "x\t",
        "a-name-that-is-longer-than-two-words-of-sixteen",
        "accept-encodin",
        "accept-encoding-",
        "transfer-encodin",
        "a-name-of-thirty-two-letters-abc",
    ];
    let values = [
        "",
        " ",
        "v",
        " v",
        "v ",
        "\tv",
        "a\tb",
        "12",
        "é",
        "a: b",
        "\"x\"",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0",
    ];
    let odd = [
        "\n", "\r", "\r\r\n", "\0\r\n", "\x01", "\r\n ", "\r\n\t", "", "\x7f\r\n",
    ];
    let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
    for _ in 0..100_000 {
        let mut text = String::new();
        for _ in 0..dice.roll(9) {
            text.push_str(dice.pick(&names));
            text.push_str(if dice.roll(40) == 0 { " " } else { ":" });
            text.push_str(dice.pick(&values));
            text.push_str(if dice.roll(30) == 0 {
                dice.pick(&odd)
            } else {
                "\r\n"
            });
        }
        text.push_str("\r\n");
        text.push_str(dice.pick(&["", "rest", "GET / HTTP/1.1\r\n\r\n"]));
        let mut text = text.into_bytes();
        if dice.roll(3) == 0 {
            for _ in 0..=dice.roll(3) {
                let at = dice.roll(text.len());
                text[at] = dice.roll(256) as u8;
            }
        }
        if dice.roll(3) == 0 {
            text.truncate(dice.roll(text.len() + 1));
        }
        check(&text);
    }
}
