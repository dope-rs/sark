use dope_manifold::io;
use dope_test::alloc;
use sark::request;
use std::rc;

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

const LINES: &[u8] = b"Host: a\r\n\r\n";
const MOST: usize = 32 << 20;

fn top(length: Option<u64>) -> sark::head::Head<'static> {
    let target = request::Target {
        path: &LINES[..0],
        query: &LINES[..0],
    };
    let mut top = sark::head::Head::new(LINES, sark::Verb::Post, target);
    top.body.length = length;
    top
}

fn keep(length: Option<u64>, seen: &io::Seen<'_, '_>) -> rc::Rc<sark::head::Kept> {
    sark::head::Kept::new(&top(length), b"", MOST, seen)
        .expect("room")
        .into()
}

/// `part` has come in this turn
fn push(
    kept: &mut rc::Rc<sark::head::Kept>,
    seen: &io::Seen<'_, '_>,
    part: &mut [u8],
) -> Result<(), sark::Refusal> {
    use dope_manifold::io::Input;
    let size = part.len();
    let mut input = Input::new(part, 0);
    let part = input.take(size).expect("part");
    sark::head::Kept::push(kept, (seen, &input), part)
}

#[test]
fn prealloc() {
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let span = alloc::Span::begin();
    let idle: Vec<_> = (0..32_768)
        .map(|_| keep(Some(MOST as u64), &seen))
        .collect();
    let used = span.finish();
    assert!(used.bytes < 32_768 * 512, "{used:?}");
    drop(idle);
}

#[test]
fn grows() {
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let mut part = [7; 1000];
    for length in [None, Some(5_000_000), Some(1000), Some(1500)] {
        let whole = length.unwrap_or(3_000_000) as usize;
        let mut kept = keep(length, &seen);
        let mut came = LINES.len();
        while kept.body().len() < whole {
            let rest = part.len().min(whole - kept.body().len());
            let span = alloc::Span::begin();
            push(&mut kept, &seen, &mut part[..rest]).expect("body");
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
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    for length in [None, Some(MOST as u64 + 1), Some(u64::MAX)] {
        let mut kept = keep(length, &seen);
        push(&mut kept, &seen, &mut vec![0; MOST]).expect("most");
        assert_eq!(
            push(&mut kept, &seen, b"x".to_vec().as_mut()),
            Err(sark::Refusal::Large)
        );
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
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let few = sark::head::Kept::new(&head, b"abc", 2, &seen).err();
    assert_eq!(few, Some(sark::Refusal::Large));
    let kept = sark::head::Kept::new(&head, b"a", 3, &seen);
    let mut kept = rc::Rc::new(kept.expect("room"));
    push(&mut kept, &seen, b"b".to_vec().as_mut()).expect("part");
    push(&mut kept, &seen, b"c".to_vec().as_mut()).expect("rest");
    assert_eq!(
        push(&mut kept, &seen, b"d".to_vec().as_mut()),
        Err(sark::Refusal::Large)
    );
    assert_eq!(kept.body(), b"abc");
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
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let kept = sark::head::Kept::new(&head, b"abc", 3, &seen);
    let mut kept = rc::Rc::new(kept.expect("room"));
    assert_eq!(
        push(&mut kept, &seen, b"d".to_vec().as_mut()),
        Err(sark::Refusal::Large)
    );
    assert_eq!(kept.body(), b"abc");
    let copy = kept.head();
    assert_eq!(copy.target, head.target);
    assert_eq!(copy.host, head.host);
    assert_eq!(copy.body.media, head.body.media);
    assert_eq!(copy.lines.as_bytes(), head.lines.as_bytes());
}

/// where nothing is left to lend a long copy finds no place; a short one does, and what a peer has just sent
#[test]
fn poor() {
    let turn = dope_test::Turn::poor();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let copy = |size| sark::head::Kept::new(&top(None), &vec![7; size], MOST, &seen).err();
    assert_eq!(copy(1000), None);
    assert_eq!(copy(1025), Some(sark::Refusal::Busy));
    let mut kept = sark::Spare::new(0).body(MOST);
    push(&mut kept, &seen, &mut [7; 5000]).expect("his own bytes");
    assert_eq!(kept.body(), [7; 5000]);
}

/// one that a page holds already does not grow
#[test]
fn held() {
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    let mut kept = keep(None, &seen);
    let page = kept.clone();
    assert_eq!(push(&mut kept, &seen, &mut [7]), Err(sark::Refusal::Busy));
    drop(page);
    assert_eq!(push(&mut kept, &seen, &mut [7]), Ok(()));
}

/// a body that comes in pieces takes memory that was used before, and what all places hold has a bound
#[test]
fn spare() {
    const ROOM: usize = sark::Spare::<sark::head::Kept>::ROOM;
    fn fill(
        spare: &mut sark::Spare<sark::head::Kept>,
        size: usize,
        seen: &io::Seen<'_, '_>,
    ) -> rc::Rc<sark::head::Kept> {
        let mut kept = spare.body(1 << 20);
        for _ in 0..size / 1024 {
            push(&mut kept, seen, &mut [7; 1024]).expect("room");
        }
        kept
    }
    let turn = dope_test::Turn::new();
    let pass = turn.pass(dope_test::Clock::tick(0));
    let seen = io::Seen::from(&pass);
    for (size, least) in [(64 << 10, 8), (1024, 256)] {
        let mut spare = sark::Spare::new(ROOM);
        let all: Vec<_> = (0..1000).map(|_| fill(&mut spare, size, &seen)).collect();
        for kept in all {
            spare.give(kept);
        }
        let mut again = Vec::with_capacity(least);
        let span = alloc::Span::begin();
        again.extend((0..least).map(|_| fill(&mut spare, size, &seen)));
        span.zero();
        for kept in again {
            spare.give(kept);
        }
        let span = alloc::Span::begin();
        drop(spare);
        let usage = span.finish();
        assert!(usage.released < ROOM + 256 * 512, "{size}: {usage:?}");
    }
}
