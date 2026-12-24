use dope_test::alloc;
use sark::request;

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

const LINES: &[u8] = b"Host: a\r\n\r\n";
const MOST: usize = 32 << 20;

fn keep(length: Option<u64>) -> sark::head::Kept {
    let target = request::Target {
        path: &LINES[..0],
        query: &LINES[..0],
    };
    let mut head = sark::head::Head::new(LINES, sark::Verb::Post, target);
    head.body.length = length;
    sark::head::Kept::new(&head, MOST)
}

#[test]
fn prealloc() {
    let span = alloc::Span::begin();
    let idle: Vec<_> = (0..32_768).map(|_| keep(Some(MOST as u64))).collect();
    let used = span.finish();
    assert!(used.bytes < 32_768 * 512, "{used:?}");
    drop(idle);
}

#[test]
fn grows() {
    let part = [7; 1000];
    for length in [None, Some(5_000_000), Some(1000), Some(1500)] {
        let whole = length.unwrap_or(3_000_000) as usize;
        let mut kept = keep(length);
        let mut came = LINES.len();
        while kept.body().len() < whole {
            let rest = part.len().min(whole - kept.body().len());
            let span = alloc::Span::begin();
            kept.push(&part[..rest]).expect("body");
            came += rest;
            let used = span.finish();
            assert!(used.bytes <= 2 * came, "{used:?} for {came}");
        }
        assert!(kept.body().iter().all(|byte| *byte == 7));
        assert_eq!(kept.body().len(), whole);
    }
}

#[test]
fn limits() {
    for length in [None, Some(MOST as u64 + 1), Some(u64::MAX)] {
        let mut kept = keep(length);
        kept.push(&vec![0; MOST]).expect("most");
        assert_eq!(kept.push(b"x"), Err(sark::Refusal::Large));
        assert_eq!(kept.head().body.length, length);
    }
}

/// all of its parts lie in its own text
#[test]
fn whole() {
    let text = b"/p?qHost:x\r\nContent-Type:t\r\nUpgrade:y\r\nAccept-Encoding:gzip\r\n\r\n";
    let target = request::Target::parse(&text[..4]).expect("target");
    let mut head = sark::head::Head::new(text, sark::Verb::Post, target);
    head.lines = sark::head::Lines::new(&text[4..]).until(b"");
    head.body.length = Some(3);
    head.body.expect = true;
    for (name, value) in head.lines {
        match name.raw() {
            b"Host" => head.host = sark::head::Host::parse(value.raw()),
            b"Content-Type" => head.body.media = Some(value.raw()),
            b"Upgrade" => head.body.upgrade = Some(value.raw()),
            _ => head.accept = head.accept.with(value.raw()),
        }
    }
    let mut few = sark::head::Kept::new(&head, 2);
    assert_eq!(few.push(b"abc"), Err(sark::Refusal::Large));
    let mut kept = sark::head::Kept::new(&head, 3);
    let start = kept.body().as_ptr();
    kept.push(b"ab").expect("part");
    kept.push(b"c").expect("rest");
    assert_eq!(kept.push(b"d"), Err(sark::Refusal::Large));
    assert_eq!((kept.body(), kept.body().as_ptr()), (&b"abc"[..], start));
    let copy = kept.head();
    assert_eq!(
        (copy.text, copy.verb, copy.target),
        (head.text, head.verb, head.target)
    );
    assert_eq!(
        (copy.host, copy.body.upgrade, copy.accept),
        (head.host, head.body.upgrade, head.accept)
    );
    assert_eq!(
        (copy.body.media, copy.body.length),
        (head.body.media, Some(3))
    );
    assert!(copy.body.expect);
    assert_eq!(copy.lines.as_bytes(), head.lines.as_bytes());
}

/// its path is a constant, its query and its host lie in other texts
#[test]
fn apart() {
    let target = request::Target {
        path: b"/hello",
        query: b"to=bob",
    };
    let mut head = sark::head::Head::new(b"text/plain", sark::Verb::Get, target);
    head.host = sark::head::Host::parse(b"a.b:80");
    head.body.media = Some(head.text);
    head.lines = sark::head::Lines::new(b"x-one:1\nx-two:2\n");
    let mut kept = sark::head::Kept::new(&head, 3);
    kept.push(b"abc").expect("body");
    assert_eq!(kept.push(b"d"), Err(sark::Refusal::Large));
    assert_eq!(kept.body(), b"abc");
    let copy = kept.head();
    assert_eq!(copy.target, head.target);
    assert_eq!(copy.host, head.host);
    assert_eq!(copy.body.media, head.body.media);
    assert_eq!(copy.lines.as_bytes(), head.lines.as_bytes());
}

/// a body that comes in pieces takes a place that was used before, and what all of them hold has a bound
#[test]
fn spare() {
    use sark::Spare;
    use std::rc::Rc;
    fn fill(spare: &mut Spare<sark::head::Kept>, size: usize) -> Rc<sark::head::Kept> {
        let mut kept = spare.body(1 << 20);
        let own = Rc::get_mut(&mut kept).expect("alone");
        for _ in 0..size / 1024 {
            own.push(&[7; 1024]).expect("room");
        }
        kept
    }
    for (size, least, most) in [(64 << 10, 8, 16), (1024, 256, 256)] {
        let mut spare = Spare::default();
        let all: Vec<_> = (0..1000).map(|_| fill(&mut spare, size)).collect();
        for kept in all {
            spare.give(kept);
        }
        let mut again = Vec::with_capacity(least);
        let span = alloc::Span::begin();
        again.extend((0..least).map(|_| fill(&mut spare, size)));
        span.zero();
        for kept in again {
            spare.give(kept);
        }
        let span = alloc::Span::begin();
        drop(spare);
        let usage = span.finish();
        assert!(usage.released < (1 << 20) + most * 512, "{size}: {usage:?}");
    }
}
