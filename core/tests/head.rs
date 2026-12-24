use sark::head;

#[test]
fn lines() {
    use sark::{head::Lines, request::Invalid};
    let text = b"a:b\r\nA: b \r\nc:\td\r\n\r\nrest";
    let lines = Lines::new(text).until(b"rest");
    assert_eq!(lines.as_bytes(), b"a:b\r\nA: b \r\nc:\td\r\n");
    let pairs: Vec<_> = lines
        .map(|(name, value)| (name.raw(), value.raw()))
        .collect();
    assert_eq!(pairs, [(&b"a"[..], &b"b"[..]), (b"A", b"b"), (b"c", b"d")]);
    let find = |name| {
        use sark::head::Name;
        let found = lines.find(Name::new(name));
        found.map(|text| text.map(|text| text.raw()))
    };
    assert_eq!(find("a"), Err(Invalid::Twice));
    assert_eq!(find("c"), Ok(Some(&b"d"[..])));
    assert_eq!(find("d"), Ok(None));
}

#[test]
fn hosts() {
    let names = [
        "localhost",
        "a",
        "www.example.org",
        "127.0.0.1",
        "a%41b",
        "a%4",
        "[::1]",
        "",
        "x_y",
        "a b",
        "exactly.16.bytes",
        "seventeen.bytes.x",
        "api.internal.example.com",
        "api.int%65rnal.example.com",
        "api.int/ernal.example.com",
        "api.internal.exam/ple.com",
        "a.name.of.32.bytes.is.the.last.1",
        "a.name.of.thirty.three.bytes.is.x",
        "a.name.of.twenty.seven.byte",
    ];
    let ports = [
        "", ":", ":0", ":80", ":8080", ":65535", ":65536", ":99999", ":123456", ":8a", ":8:8",
    ];
    for name in names {
        for port in ports {
            for (front, back) in [(" ", ""), ("", ""), ("  ", ""), (" ", " ")] {
                for pad in ["", "x: y\r\n", "0123456789: 0123456789\r\n"] {
                    let text = format!("HOST:{front}{name}{port}{back}\r\n{pad}\r\n");
                    let whole = format!("{name}{port}");
                    let want = head::Host::parse(whole.as_bytes()).map(head::Host::get);
                    let is_plain = !whole.contains(['%', '[']) && front == " " && back.is_empty();
                    let text = text.as_bytes();
                    let host = head::Host::lead(text).map(|(host, rest)| {
                        assert_eq!(rest, [pad.as_bytes(), b"\r\n"].concat());
                        host.get()
                    });
                    assert_eq!(host, want.filter(|_| is_plain), "{:?}", text.escape_ascii());
                }
            }
        }
    }
}

fn is_host(text: &[u8]) -> bool {
    let is_name = |byte: u8| byte.is_ascii_alphanumeric() || b"!$&'()*+,-.;=_~".contains(&byte);
    let mut rest = text;
    loop {
        rest = match rest {
            [b'%', a, b, tail @ ..] if a.is_ascii_hexdigit() && b.is_ascii_hexdigit() => tail,
            [byte, tail @ ..] if is_name(*byte) => tail,
            _ => break,
        };
    }
    let is_port = |digits: &[u8]| {
        let port = digits.iter().try_fold(0u32, |port, digit| {
            let digit = digit.is_ascii_digit().then(|| u32::from(digit - b'0'))?;
            Some((port * 10 + digit).min(99_999))
        });
        digits.len() <= 5 && port.is_some_and(|port| port <= 65535)
    };
    rest.len() != text.len() && (rest.is_empty() || rest[0] == b':' && is_port(&rest[1..]))
}

#[test]
fn values() {
    let mut dice = dope_test::Dice(0x9e37_79b9_7f4a_7c15);
    let parts = [
        "a",
        "ab",
        "localhost",
        "example.org",
        "x-y_z~",
        "%41",
        "%4",
        "%zz",
        ":",
        ":80",
        ":8443",
        ":65535",
        ":65536",
        ":123456",
        "0",
        "9",
        "/",
        "@",
        " ",
        "\u{e9}",
        "!$&'()*+,;=",
        "0123456789abcdef",
        "0123456789abcdef0123456789abcdef",
    ];
    let mut whole = 0;
    for _ in 0..300_000 {
        let mut text = String::new();
        for _ in 0..dice.roll(5) {
            text.push_str(dice.pick(&parts));
        }
        if dice.roll(3) == 0 {
            text.push_str(dice.pick(&[":0", ":8080", ":99999", ":00080", ":"]));
        }
        let want = is_host(text.as_bytes());
        assert_eq!(
            head::Host::parse(text.as_bytes()).is_some(),
            want,
            "{text:?}"
        );
        whole += usize::from(want);
    }
    assert!(whole > 30_000, "{whole}");
    for (host, is_right) in [
        ("[::1]", true),
        ("[2001:db8::1]:80", true),
        ("[::1]:", true),
        ("[::1]:99999", false),
        ("[::1]x", false),
        ("[::1", false),
        ("[bad]", false),
    ] {
        assert_eq!(
            head::Host::parse(host.as_bytes()).is_some(),
            is_right,
            "{host}"
        );
    }
}

/// how much each coding is wanted, `u16::MAX` where nobody spoke of it
fn weights(value: &[u8]) -> [u16; 4] {
    let mut slots = [u16::MAX; 4];
    for item in value.split(|byte| *byte == b',') {
        let mut parts = item.split(|byte| *byte == b';').map(<[u8]>::trim_ascii);
        let name = parts.next().expect("name").to_ascii_lowercase();
        let slot = match name.as_slice() {
            b"identity" => 0,
            b"gzip" | b"x-gzip" => 1,
            b"br" => 2,
            b"*" => 3,
            _ => continue,
        };
        let quality = parts.find_map(|part| {
            use std::str::from_utf8;
            let digits = part.strip_prefix(b"q=").or(part.strip_prefix(b"Q="))?;
            let text = from_utf8(digits).unwrap_or("x");
            let is_right = match digits {
                [b'0' | b'1'] => true,
                [b'0' | b'1', b'.', rest @ ..] => {
                    rest.len() < 4 && rest.iter().all(u8::is_ascii_digit)
                }
                _ => false,
            };
            let value: f64 = text.parse().unwrap_or(0.0);
            Some(if is_right && value <= 1.0 {
                (value * 1000.0).round() as u16
            } else {
                0
            })
        });
        slots[slot] = quality.unwrap_or(1000);
    }
    slots
}

#[test]
fn codings() {
    let pieces = [
        "gzip",
        "GZip",
        "x-gzip",
        "br",
        "Br",
        "identity",
        "*",
        "deflate",
        "zstd",
        ",",
        ", ",
        " ,",
        ";",
        "; ",
        " ;",
        "q=0",
        "q=1",
        "Q=0.5",
        "q=0.123",
        "q=0.1234",
        "q=1.000",
        "q=1.1",
        "q=",
        "q=x",
        "x=1",
        " ",
        "\t",
        "gzip, deflate, br, zstd",
        "gzi",
        "ip",
        "\u{e9}",
        "=",
        "a-name-of-more-than-sixteen-bytes",
    ];
    let mut dice = dope_test::Dice(0x1234_5678_9abc_def1);
    for _ in 0..400_000 {
        let mut value = String::new();
        for _ in 0..dice.roll(8) {
            value.push_str(dice.pick(&pieces));
        }
        let [plain, gzip, brotli, other] = weights(value.as_bytes());
        let accept = head::Accept::ANY.with(value.as_bytes());
        for (coding, own) in [
            (head::Coding::Plain, plain),
            (head::Coding::Gzip, gzip),
            (head::Coding::Brotli, brotli),
        ] {
            let want = match (own, other) {
                (u16::MAX, u16::MAX) => u16::from(coding == head::Coding::Plain),
                (u16::MAX, other) => other,
                (own, _) => own,
            };
            assert_eq!(accept.weight(coding), want, "{value:?} {coding:?}");
        }
    }
}

#[test]
fn quality() {
    let all = [
        head::Coding::Plain,
        head::Coding::Gzip,
        head::Coding::Brotli,
    ];
    for (line, want) in [
        ("gzip;q=1.0, br;q=1.000, identity;q=0", [0, 1000, 1000]),
        ("gzip;q=0.8, br;q=0.855", [1, 800, 855]),
        ("*;q=1, gzip;q=0.8555, br;q=1.5", [1000, 0, 0]),
        ("gzip \t; q=0.8 \t, br ; q = 0.8", [1, 800, 1000]),
        ("gzip;q= 0.8, br;q =0", [1, 0, 1000]),
        ("gzip;x=1;q=0.8, br;q=0;q=1", [1, 800, 0]),
        ("*;q=0.8, gzip extra;q=0, br", [800, 800, 1000]),
        ("*;q=0, x-gzip", [0, 1000, 0]),
        ("identity;q=0", [0, 0, 0]),
        ("GZIP;Q=0.8, BR, IDENTITY;Q=1", [1000, 800, 1000]),
    ] {
        let accept = head::Accept::ANY.with(line.as_bytes());
        assert_eq!(all.map(|coding| accept.weight(coding)), want, "{line}");
    }
}

#[test]
fn picks() {
    let offers = [
        head::Coding::Gzip,
        head::Coding::Brotli,
        head::Coding::Plain,
    ];
    assert_eq!(head::Accept::ANY.pick(&offers), Some(&head::Coding::Plain));
    for (value, pick) in [
        ("gzip", Some(head::Coding::Gzip)),
        ("gzip;q=0", Some(head::Coding::Plain)),
        ("br, gzip", Some(head::Coding::Gzip)),
        ("br;q=0.8, gzip;q=0.5", Some(head::Coding::Brotli)),
        ("identity;q=0", None),
        ("*;q=0", None),
    ] {
        let accept = head::Accept::ANY.with(value.as_bytes());
        assert_eq!(accept.pick(&offers), pick.as_ref(), "{value}");
    }
}
