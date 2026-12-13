use dope_test::alloc::Tracker;
use sark_json::dynamic::{Document, Error};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn render(body: &[u8], k: u32) -> Vec<u8> {
    let mut doc = Document::parse(body).expect("document");
    doc.reorder(k).expect("reorder");
    let mut out = Vec::new();
    doc.try_write(&mut out).expect("write");
    out
}

#[test]
fn renders_values() {
    let nested = "[1,2,3,[4,5]]";
    let three = "[1,2,3]";
    for (body, k, expected) in [
        (nested, 1, "[1,[4,5],3,2]"),
        (nested, 0, "[[5,4],3,2,1]"),
        (three, 2, "[2,1,3]"),
        (three, 4, "[1,3,2]"),
        (three, 6, "[3,2,1]"),
        (three, 999_999_999, "[3,2,1]"),
        (
            r#"{"b":[true,false],"a":{"x":[]},"e":{"f":[[1,2],[3]]}}"#,
            2,
            r#"{"b":[false,true],"a":{"x":[]},"e":{"f":[[3],[2,1]]}}"#,
        ),
        (
            "[2.0,129.99,3.25e-7,1e5]",
            0,
            "[100000.0,3.25e-7,129.99,2.0]",
        ),
        ("[1,1.5,true,null]", 2, "[1.5,1,null,true]"),
        (
            r#"["a","\u0000","\ud83d\ude00","A"]"#,
            1,
            r#"["a","A","😀","\u0000"]"#,
        ),
    ] {
        let output = render(body.as_bytes(), k);
        assert_eq!(output, expected.as_bytes(), "{body} k={k}");
    }
    for (body, k) in [
        ("[]", 7),
        (r#"{"o":{},"a":[],"t":true,"f":false,"n":null}"#, 3),
        (r#"{"A":1,"a":2,"Name":3,"NAME":4}"#, 0),
        (r#"{"items":[{"id":1},{"id":2}],"count":2}"#, 1),
        (
            r#"{"int":2,"neg":-3,"big":9007199254740991,"low":-9007199254740991}"#,
            0,
        ),
        (r#"{"ka":"é","kb":"São Paulo","kc":"\n\t"}"#, 0),
        (r#"[["x"],["y","z"]]"#, 1),
    ] {
        let input = body.as_bytes();
        assert_eq!(render(input, k), input, "{body} k={k}");
    }
}

#[test]
fn rejects_invalid() {
    for body in [
        &b""[..],
        b"{",
        b"[1,]",
        b"01",
        b"1.",
        b"1e+",
        b"1e400",
        b"18446744073709551616",
        b"1 2",
        b"{\"a\":1}x",
        b"\"\\x\"",
        b"tru",
        b"-",
        b"{\"a\":1,\"a\":2}",
        br#"{"a":1,"\u0061":2}"#,
        b"9007199254740992",
        b"-9007199254740992",
        b"\"\xff\"",
    ] {
        assert!(
            matches!(Document::parse(body), Err(Error::Invalid)),
            "{:?}",
            String::from_utf8_lossy(body)
        );
    }
}

#[test]
fn admits_thirty_two_levels() {
    const DEPTH: usize = 33;
    let mut deep = [b']'; 2 * DEPTH + 1];
    deep[..DEPTH].fill(b'[');
    deep[DEPTH] = b'1';
    let body = &deep[1..deep.len() - 1];
    assert_eq!(render(body, 1), body);
    assert!(matches!(Document::parse(&deep), Err(Error::Depth)));
}

#[test]
fn admits_one_mebibyte() {
    const MIB: usize = 1 << 20;
    for (head, item, k) in [
        (b"[10,".as_slice(), b"0,".as_slice(), 1),
        (b"[", b"\"\xc3\xa9\",", 2),
    ] {
        let mut body = Vec::with_capacity(MIB);
        body.extend_from_slice(head);
        while body.len() < MIB {
            body.extend_from_slice(item);
        }
        assert_eq!(body.len(), MIB);
        body[MIB - 1] = b']';
        let (out, (_, bytes)) = Tracker::usage(|| render(&body, k));
        assert_eq!(out, body);
        assert!(bytes < 32 * MIB, "k={k} allocated {bytes}");
    }
}
