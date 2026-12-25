use dope::timer;
use dope_test::alloc;
use sark::reply;
use std::{hash, rc};

#[path = "../src/cache/rows/mod.rs"]
mod cache;

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

type Rows<K> = cache::Rows<K, cache::Text>;

const LIFE: timer::Span = timer::Span::ms(1_000);

/// a text on the shelf of these rows, if there is room for it
fn shelve<K>(rows: &mut Rows<K>, text: Vec<u8>) -> Option<rc::Rc<reply::Made>>
where
    K: Eq + hash::Hash,
{
    use sark::reply::Load;
    match rows.shelve(text) {
        Load::Shelf(text) => Some(text),
        _ => None,
    }
}

fn keep<K>(rows: &mut Rows<K>, key: cache::Key<K>, text: rc::Rc<reply::Made>, now: timer::Tick)
where
    K: Eq + hash::Hash,
{
    let end = now.after(LIFE);
    rows.keep(key, cache::Text { text, end }, now);
}

fn put(rows: &mut Rows<String>, key: &str, text: &str, ms: u64) {
    if let Some(text) = shelve(rows, text.as_bytes().to_vec()) {
        let key = rows.key(key.to_owned());
        keep(rows, key, text, dope_test::Clock::tick(ms));
    }
}

fn get(rows: &Rows<String>, key: &str, ms: u64) -> Option<String> {
    let held = rows.find(rows.key(key), dope_test::Clock::tick(ms))?;
    let text = (*held.text).as_ref().to_vec();
    Some(String::from_utf8(text).expect("text"))
}

#[test]
fn time() {
    let mut rows = cache::Rows::new(1 << 16);
    assert_eq!(get(&rows, "a", 0), None);
    for text in ["", "1", "12345678", "a text of more than a word"] {
        put(&mut rows, "a", text, 0);
        assert_eq!(get(&rows, "a", 1_000).as_deref(), Some(text));
        assert_eq!(get(&rows, "a", 1_001), None);
    }
    put(&mut rows, "a", "again", 1_001);
    assert_eq!(get(&rows, "a", 1_500).as_deref(), Some("again"));
    assert_eq!(get(&rows, "b", 1_500), None);
}

#[test]
fn ages() {
    for ms in dope_test::Clock::AGES {
        for life in [1_000, 60 * 86_400_000] {
            let mut rows = cache::Rows::new(1 << 16);
            let now = dope_test::Clock::tick(ms);
            let text = shelve(&mut rows, vec![1]).expect("room");
            let end = now.after(timer::Span::ms(life));
            rows.keep(rows.key(7), cache::Text { text, end }, now);
            let is_there = |ms| {
                let found = rows.find(rows.key(&7), dope_test::Clock::tick(ms));
                found.is_some()
            };
            for near in [ms, ms + life / 2, ms + life] {
                assert!(is_there(near));
            }
            for far in [ms + life + 1, ms + life + (1 << 31), ms + life + (1 << 33)] {
                assert!(!is_there(far));
            }
        }
    }
}

#[test]
fn remove() {
    let mut rows = cache::Rows::new(1 << 16);
    put(&mut rows, "a", "1", 0);
    put(&mut rows, "b", "2", 0);
    rows.remove(&rows.key("a".to_owned()));
    rows.remove(&rows.key("c".to_owned()));
    assert_eq!(get(&rows, "a", 1), None);
    assert_eq!(get(&rows, "b", 1).as_deref(), Some("2"));
    put(&mut rows, "a", "3", 1);
    assert_eq!(get(&rows, "a", 1).as_deref(), Some("3"));
    rows.clear();
    assert_eq!(get(&rows, "a", 1).or(get(&rows, "b", 1)), None);
    put(&mut rows, "b", "4", 1);
    assert_eq!(get(&rows, "b", 1).as_deref(), Some("4"));
}

#[test]
fn full() {
    let mut rows = cache::Rows::new(1 << 16);
    let text = "x".repeat(500);
    for n in 0..1_000 {
        put(&mut rows, &n.to_string(), &format!("{n} {text}"), 0);
        for near in n.max(40) - 40..=n {
            let found = get(&rows, &near.to_string(), 1).expect("near");
            assert_eq!(found, format!("{near} {text}"));
        }
    }
    assert_eq!(get(&rows, "0", 1), None);
    put(&mut rows, "long", &"y".repeat(1 << 15), 0);
    assert_eq!(get(&rows, "long", 1), None);
    assert!(
        get(&rows, "999", 1).is_some(),
        "what never fits takes nothing away"
    );
    let half = "z".repeat((1 << 15) - 200);
    put(&mut rows, "half", &half, 0);
    assert_eq!(get(&rows, "half", 1), Some(half));
    for n in 0..100_000 {
        put(&mut rows, "one", &n.to_string(), 0);
        assert_eq!(get(&rows, "one", 1), Some(n.to_string()));
    }
    assert!(get(&rows, "half", 1).is_some());
    let mut none = cache::Rows::new(1_000);
    put(&mut none, "a", "1", 0);
    assert_eq!(get(&none, "a", 1), None);
}

#[test]
fn lend() {
    let mut rows = cache::Rows::new(1 << 16);
    put(&mut rows, "a", "lent", 0);
    let held = rows.find(rows.key("a"), dope_test::Clock::tick(1));
    let share = held.expect("there").text.clone();
    rows.clear();
    let text: &[u8] = (*share).as_ref();
    assert_eq!((rc::Rc::strong_count(&share), text), (1, &b"lent"[..]));
}

fn bound<K: Clone + Eq + hash::Hash>(name: impl Fn(u64) -> K) {
    const MOST: usize = 1 << 20;
    use dope_test::Dice;
    let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
    let mut rows = cache::Rows::new(MOST);
    let (mut live, mut most, mut kept) = (0, 0, 0);
    for size in [1, 100, 5_000, 200, 60_000, 1, 600_000, 1_000] {
        for n in 0..30_000_000 / (size + 1_000) {
            let key = rows.key(name(dice.roll(50_000) as u64));
            let span = alloc::Span::begin();
            let now = dope_test::Clock::tick(n / 10);
            if let Some(text) = shelve(&mut rows, vec![7; dice.roll(size as usize)]) {
                keep(&mut rows, key.clone(), text, now);
            }
            if n % 7 == 0 {
                rows.remove(&rows.key(name(dice.roll(50_000) as u64)));
            }
            let used = span.finish();
            live = live + used.bytes - used.released;
            most = most.max(live);
            kept += usize::from(rows.find(key.lend(), now).is_some());
        }
    }
    assert!(most <= MOST, "{most} bytes for {MOST}");
    assert!(most > MOST / 2, "{most} bytes of {MOST} used");
    assert!(kept > 100_000, "{kept}");
}

#[test]
fn small() {
    bound(|key| key);
}

#[test]
fn names() {
    bound(|key| format!("{key}{}", "/a".repeat(key as usize % 3_000)));
    bound(|key| (key as u8, vec![format!("{key}"); 3], Some(vec![key; 9])));
}

/// texts that are still on their way count until they are out, whoever has forgotten them
#[test]
fn away() {
    const MOST: usize = 1 << 20;
    const SIZE: usize = 10_000;
    let mut rows = cache::Rows::new(MOST);
    let now = dope_test::Clock::tick(0);
    let span = alloc::Span::begin();
    let mut out = Vec::with_capacity(1_000);
    for key in 0..1_000 {
        if let Some(text) = shelve(&mut rows, vec![7; SIZE]) {
            let key = rows.key(key);
            keep(&mut rows, key, text.clone(), now);
            out.push(text);
        }
    }
    let used = span.finish();
    let live = used.bytes - used.released;
    assert!(live <= MOST + 8_000, "{live} bytes for {MOST}");
    assert!(out.len() > 90, "{} texts", out.len());
    // the first of them are at hand all the same, for to drop them would have freed nothing
    assert!(rows.find(rows.key(&0), now).is_some());
    rows.clear();
    // what the rows themselves took is free, their texts are not
    let more = (0..100).filter_map(|_| shelve(&mut rows, vec![7; SIZE]));
    let more = more.collect::<Vec<_>>();
    assert!(
        more.len() < 2,
        "{} fit beside those on their way",
        more.len()
    );
    drop(more);
    out.clear();
    assert!(
        shelve(&mut rows, vec![7; SIZE]).is_some(),
        "there is room again"
    );
}

/// what is found again and again stays, however much else comes and is asked for once
#[test]
fn often() {
    let mut rows = cache::Rows::new(1 << 16);
    let few = ["a", "b", "c", "d", "e"];
    for key in few {
        put(&mut rows, key, key, 0);
    }
    for n in 0..10_000 {
        put(&mut rows, &n.to_string(), &"x".repeat(300), 0);
        if n % 20 == 0 {
            for key in few {
                assert_eq!(get(&rows, key, 1).as_deref(), Some(key), "{n}");
            }
        }
    }
    for n in 0..200 {
        put(&mut rows, &n.to_string(), &"x".repeat(300), 0);
    }
    assert_eq!(get(&rows, "a", 1), None, "nobody asked for it any more");
}

/// room is taken before a text is there, and given back with it
#[test]
fn room() {
    let mut rows = Rows::new(1 << 16);
    put(&mut rows, "a", "1", 0);
    let mut text = rows.room(50_000).expect("room");
    text.fill(b"read into it");
    assert!(rows.room(20_000).is_none(), "it is taken");
    assert_eq!(get(&rows, "a", 1), None, "it had to go for it");
    let key = rows.key("b".to_owned());
    keep(&mut rows, key, text.into(), dope_test::Clock::tick(0));
    assert_eq!(get(&rows, "b", 1).as_deref(), Some("read into it"));
    rows.clear();
    assert!(rows.room(50_000).is_some());
}
