use dope::timer;
use dope_test::alloc;
use std::{hash, rc};

#[path = "../src/cache/rows/mod.rs"]
mod cache;

#[global_allocator]
static MEMORY: alloc::Tracker = alloc::Tracker;

const LIFE: timer::Span = timer::Span::ms(1_000);

fn put(rows: &mut cache::Rows<String>, key: &str, text: &str, ms: u64) {
    let now = dope_test::Clock::tick(ms);
    let text = rc::Rc::new(text.as_bytes().to_vec());
    let key = rows.key(key.to_owned());
    rows.keep(key, text, now.after(LIFE), now);
}

fn get(rows: &cache::Rows<String>, key: &str, ms: u64) -> Option<String> {
    let text = rows.find(&rows.key(key.to_owned()), dope_test::Clock::tick(ms))?;
    Some(String::from_utf8(text.to_vec()).expect("text"))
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
            let (now, text) = (dope_test::Clock::tick(ms), rc::Rc::new(vec![1]));
            rows.keep(rows.key(7), text, now.after(timer::Span::ms(life)), now);
            for near in [ms, ms + life / 2, ms + life] {
                assert!(
                    rows.find(&rows.key(7), dope_test::Clock::tick(near))
                        .is_some()
                );
            }
            for far in [ms + life + 1, ms + life + (1 << 31), ms + life + (1 << 33)] {
                assert!(
                    rows.find(&rows.key(7), dope_test::Clock::tick(far))
                        .is_none()
                );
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
    let key = rows.key("a".to_owned());
    let share = rows
        .find(&key, dope_test::Clock::tick(1))
        .expect("there")
        .clone();
    rows.clear();
    assert_eq!(
        (rc::Rc::strong_count(&share), share.as_slice()),
        (1, &b"lent"[..])
    );
}

fn bound<K: Clone + Eq + hash::Hash>(name: impl Fn(u64) -> K) {
    const MOST: usize = 1 << 20;
    use dope_test::Dice;
    let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
    let mut rows = cache::Rows::new(MOST);
    let (mut live, mut most, mut kept) = (0, 0, 0);
    for size in [1, 100, 5_000, 200, 60_000, 1, 600_000, 1_000] {
        for n in 0..30_000_000 / (size + 1_000) {
            use dope_test::alloc::Span;
            let key = rows.key(name(dice.roll(50_000) as u64));
            let span = Span::begin();
            let now = dope_test::Clock::tick(n / 10);
            let text = rc::Rc::new(vec![7; dice.roll(size as usize)]);
            rows.keep(key.clone(), text, now.after(LIFE), now);
            if n % 7 == 0 {
                rows.remove(&rows.key(name(dice.roll(50_000) as u64)));
            }
            let used = span.finish();
            live = live + used.bytes - used.released;
            most = most.max(live);
            kept += usize::from(rows.find(&key, now).is_some());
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
