//! what a page keeps of a body that says much with few letters is counted before it is there

use dope_test::alloc;

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

/// a value of `T` out of this body within so much memory, and how much of that is left
fn read<T>(text: &str, room: usize) -> (Result<T, sark::Refusal>, usize)
where
    T: for<'a> sark::Decode<'a>,
{
    use sark::{
        head::Head,
        request::{Body, Request},
    };
    let body = Body::new(text.as_bytes());
    let req = Request::new(&Head::NONE, body, &None);
    req.room.set(room);
    let value = req.json().map_err(Into::into);
    (value, req.room.get())
}

/// the bill is never less than what the value holds, nor much more than what the largest of its kind would
#[track_caller]
fn bill<T>(text: &str, times: usize)
where
    T: for<'a> sark::Decode<'a>,
{
    const MUCH: usize = 1 << 30;
    use dope_test::alloc::Span;
    let span = Span::begin();
    let (value, left) = read::<T>(text, MUCH);
    let used = span.finish();
    let live = used.bytes - used.released;
    let paid = MUCH - left;
    assert!(value.is_ok());
    assert!(live <= paid + text.len(), "{live} for {paid}");
    assert!(paid <= times * live, "{paid} for {live}");
    let (less, _) = read::<T>(text, paid - 1);
    assert!(matches!(less, Err(sark::Refusal::Busy)), "a byte too few");
    let span = Span::begin();
    let (none, _) = read::<T>(text, paid / 4);
    let used = span.finish();
    assert!(none.is_err());
    assert!(used.bytes <= paid, "it was there before the bill");
}

fn list(item: &str, count: usize) -> String {
    format!("[{}]", vec![item; count].join(","))
}

#[test]
fn lists() {
    #[derive(sark::Decode)]
    #[expect(dead_code)]
    struct Note {
        a: Option<u64>,
        b: Option<u64>,
        text: Option<String>,
    }
    for count in [1, 5, 1_000, 30_000] {
        bill::<Vec<u64>>(&list("1", count), 2);
        bill::<Vec<Vec<u8>>>(&list("[]", count), 4);
        bill::<Vec<Vec<u8>>>(&list("[1]", count), 4);
        bill::<Vec<String>>(&list(r#""a""#, count), 4);
        bill::<Vec<Note>>(&list("{}", count), 4);
        bill::<Vec<Note>>(&list(r#"{"text":"a"}"#, count), 4);
    }
}

#[test]
fn maps() {
    for count in [1, 5, 1_000, 30_000] {
        use sark::json::Pairs;
        use std::collections::BTreeMap;
        let names = (0..count).map(|name| format!(r#""{name}":1"#));
        let text = format!("{{{}}}", names.collect::<Vec<_>>().join(","));
        bill::<BTreeMap<String, u64>>(&text, 4);
        bill::<Pairs<String, u64>>(&text, 4);
    }
}

#[test]
fn trees() {
    for count in [1, 5, 1_000, 30_000] {
        use sark::json::Document;
        bill::<Document>(&list("[]", count), 4);
        bill::<Document>(&list(r#"{"a":[1,"b"]}"#, count), 4);
    }
}

/// whoever takes no list pays nothing, and one who does not wait is never refused
#[test]
fn others() {
    let (text, left) = read::<String>(r#""a text""#, 0);
    assert_eq!((text.expect("text").as_str(), left), ("a text", 0));
    let (pair, _) = read::<(u8, String)>(r#"[1,"b"]"#, 0);
    assert!(pair.is_ok());
    let (list, _) = read::<Vec<u8>>("[1]", usize::MAX);
    assert_eq!(list.expect("list"), [1]);
}
