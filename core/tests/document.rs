pub mod common;

use sark::{json, request};

fn read(text: &str) -> json::Document {
    json::Reader::parse(text.as_bytes()).expect("document")
}

#[test]
fn arrays() {
    let text = r#"[[],[1],{"a":[2,3,4]},[[5,6],7,8,9]]"#;
    for (k, want) in [
        (0, r#"[[9,8,7,[6,5]],{"a":[4,3,2]},[1],[]]"#),
        (1, r#"[[],[[5,6],9,8,7],{"a":[2,4,3]},[1]]"#),
        (7, r#"[{"a":[2,4,3]},[1],[],[8,7,[5,6],9]]"#),
        (999_999_999, r#"[{"a":[4,3,2]},[1],[],[8,7,[5,6],9]]"#),
    ] {
        let mut doc = read(text);
        let mut sizes = Vec::new();
        for mut array in doc.arrays() {
            sizes.push(array.len());
            array.reverse();
            array.rotate_right(k);
        }
        sizes.sort_unstable();
        assert_eq!(sizes, [0, 1, 2, 3, 4, 4]);
        assert_eq!(common::Text::write(&doc), want, "{k}");
    }
}

#[test]
fn orders() {
    for len in 0..20 {
        let items: Vec<_> = (0..len).map(|at| at.to_string()).collect();
        for (is_deep, close) in [(false, "]"), (true, ",[[7]]]")] {
            let is_deep = is_deep && len != 0;
            let text = format!("[{}{}", items.join(","), if is_deep { close } else { "]" });
            for step in 0..3 {
                for k in [0, 1, 2, 5, len, usize::MAX] {
                    let mut want = items.clone();
                    if is_deep {
                        want.push("[[7]]".into());
                    }
                    let mut doc = read(&text);
                    let mut array = doc
                        .arrays()
                        .find(|array| array.len() == want.len())
                        .expect("array");
                    for turn in 0..=step {
                        let k = if want.is_empty() { 0 } else { k % want.len() };
                        want.rotate_right(k);
                        array.rotate_right(k);
                        if turn != 1 {
                            want.reverse();
                            array.reverse();
                        }
                    }
                    drop(array);
                    assert_eq!(
                        common::Text::write(&doc),
                        format!("[{}]", want.join(",")),
                        "{text} {k}"
                    );
                }
            }
        }
    }
}

#[test]
fn columns() {
    for at in [63, 64, 127, 128, 1023, 1024] {
        let head = "x".repeat(at - 2);
        let text = format!(
            r#"["{head}\\\"\uD834\udd1e",   {{"a" :[1, 2, 3], "a" :[ ]}}, [true,null], 4]"#
        );
        let mut doc = read(&text);
        for mut array in doc.arrays() {
            if array.len() == 3 {
                array.reverse();
            } else {
                array.rotate_right(usize::MAX);
            }
        }
        let want = format!(r#"[{{"a":[3,2,1],"a":[]}},[null,true],4,"{head}\\\"𝄞"]"#);
        assert_eq!(common::Text::write(&doc), want);
        let outer = format!(r#"[{text}, "z", 1e-5, true, {{}}]"#);
        let docs = json::Reader::parse::<Vec<json::Document>, _>(outer.as_bytes()).expect("items");
        assert_eq!(docs.len(), 5);
        assert_eq!(common::Text::write(&docs[1]), r#""z""#);
        assert_eq!(common::Text::write(&docs[2]), "1e-5");
        assert_eq!(common::Text::write(&docs[3]), "true");
        assert_eq!(common::Text::write(&docs[4]), "{}");
    }
    for bad in [
        r#"[{},"x":1]"#,
        r#"{"x":[],3}"#,
        r#"1,"x":1"#,
        r#"{"x":"a"   "b"}"#,
        r#"[1,{"x":true},["a":1]]"#,
    ] {
        assert!(json::Reader::parse::<json::Document, _>(bad.as_bytes()).is_err());
    }
}

#[test]
fn edges() {
    for n in [29, 30, 31] {
        let prefix = "1,".repeat(n);
        let text = format!(r#"[{prefix}"\u0061\u000a\ud83d\ude80\u03b1",2   ]"#);
        let mut doc = read(&text);
        doc.arrays().next().expect("array").reverse();
        assert_eq!(
            common::Text::write(&doc),
            format!(r#"[2,"a\n🚀α",{}]"#, &prefix[..prefix.len() - 1])
        );
    }
    for text in ["[1  ,true \t]", "true   ", "[0 ,null    ]"] {
        assert_eq!(
            common::Text::write(&read(text)),
            text.replace([' ', '\t'], "")
        );
    }
    for bad in [
        "[0\u{1a}1]",
        "[\u{c}]",
        "\"x\u{1a}y\"",
        r#"["\ud800\u0000"]"#,
    ] {
        assert!(json::Reader::parse::<json::Document, _>(bad.as_bytes()).is_err());
    }
}

#[test]
fn scalars() {
    let numbers = [
        "-0",
        "0.00",
        "-0.0",
        "12.75",
        "2E-3",
        "-1e2",
        "1e999",
        "-12.5e+300",
        "1234567890123456789",
        "12345678901234567890123",
        "0.1000000000000000055511151231257827",
        "3965490249543.76",
        "-133.449704",
        "0.057856367877864856",
    ]
    .join(",");
    let text = format!(r#"{{"\u0022":"\u0009\u005c\/","v":[{numbers}]}}"#);
    let want = format!(r#"{{"\"":"\t\\/","v":[{numbers}]}}"#);
    assert_eq!(common::Text::write(&read(&text)), want);
    for (text, cause, at) in [
        ("[01]", request::Invalid::Number, 2),
        ("[-]", request::Invalid::Number, 2),
        ("[1e+]", request::Invalid::Number, 4),
        ("[1.5x]", request::Invalid::Number, 4),
        ("[falsex]", request::Invalid::Byte, 6),
        ("[nullx]", request::Invalid::Byte, 5),
        (r#"{"x":"a\q"}"#, request::Invalid::Escape, 7),
    ] {
        use sark::json::Error;
        assert_eq!(
            json::Reader::parse::<json::Document, _>(text.as_bytes()).err(),
            Some(Error {
                cause,
                at,
                name: None
            }),
            "{text}"
        );
    }
}

#[test]
fn depth() {
    for depth in [32, 128, 129] {
        let text = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        if depth == 129 {
            let err = json::Reader::parse::<json::Document, _>(text.as_bytes())
                .err()
                .expect("depth");
            assert_eq!(err.cause, request::Invalid::Depth);
        } else {
            let mut doc = read(&text);
            assert_eq!(doc.arrays().count(), depth);
            assert_eq!(common::Text::write(&doc), text);
        }
    }
}

#[test]
fn size() {
    let text = format!(r#"["{}"]"#, "x".repeat((1 << 20) - 4));
    assert_eq!(common::Text::write(&read(&text)), text);
    let mut text = String::from(r#"{"a":[true,null,1.2e-7,""#);
    use std::iter::repeat_n;
    text.extend(repeat_n('x', 200 - text.len() - 9));
    text.push_str(r#"\u0000"]}"#);
    assert_eq!(text.len(), 200);
    read(&text);
    for end in 0..text.len() {
        assert!(
            json::Reader::parse::<json::Document, _>(&text.as_bytes()[..end]).is_err(),
            "{end}"
        );
    }
}

/// one that does not fit takes its room at once, before its head is written
#[test]
fn rooms() {
    let body = format!("[{}]", [r#"{"a\n":[1,"x"]}"#; 30].join(","));
    for size in 0..body.len() + 200 {
        use crate::common::desk::Desk;
        use sark::reply::Offer;
        let text = Desk::new(size).send(Offer::default(), read(&body));
        let front = format!("200|application/json||{:>5}|", body.len());
        assert!(text == format!("{front}|{body}").as_bytes(), "{size}");
    }
}

#[test]
fn binding() {
    use sark::request::{Argument, Media};
    assert_eq!(json::Document::BODY, Some(Media::Json));
    let doc = {
        use crate::common::Ask;
        let text = String::from(r#"{"a":"text"}"#);
        let mut ask = Ask::new(b"", b"", text.as_bytes());
        use sark::Verb;
        ask.head.verb = Verb::Post;
        ask.pick::<json::Document, _>().expect("json")
    };
    assert_eq!(common::Text::write(&doc), r#"{"a":"text"}"#);
}
