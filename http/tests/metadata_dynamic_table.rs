pub mod common;

use std::num::NonZero;

use common::field::dynamics::{Acquire as _, Direct as _, Insert as _, Model as _, Random};
use dope_test::alloc::Tracker;
use sark_http::{
    field::{
        head,
        metadata::{block, map::record::Entry},
    },
    payload::compress::dynamic::{
        ENTRY_OVERHEAD,
        hash::Seed,
        mode, plan,
        table::{
            self,
            delta::{Draft, Failure, buffer::Storage},
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plan_has_exact_bounds() {
    let result = plan::Plan::<mode::Staged>::new(4096);
    let plan = result.expect("test operation must succeed");
    assert_eq!(plan.capacity(), 4096);
    let staged = plan.footprint();
    assert_eq!(staged.arena_bytes(), 8_128);
    assert_eq!(staged.index_bytes(), 0);
    assert_eq!(staged.ledger_bytes(), 1_024);
    assert_eq!(staged.tail_bytes(), 9_152);
    assert_eq!(staged.resident(), 9_216);
    assert_eq!(staged.allocations(), 1);

    let result = plan::Plan::<mode::Staged>::new(0);
    let empty = result.expect("test operation must succeed");
    assert_eq!(empty.footprint().tail_bytes(), 0);
    assert_eq!(empty.footprint().resident(), 64);
    let mut table = (empty.try_table(0)).expect("test operation must succeed");
    let error = (table.try_begin()).err().expect("empty dynamic table must reject an insertion");
    assert_eq!(error.required, ENTRY_OVERHEAD);
    assert_eq!(error.limit, 0);

    let result = plan::Plan::<mode::Direct>::new(4096);
    let direct = result.expect("test operation must succeed");
    let direct = direct.footprint();
    assert_eq!(direct.arena_bytes(), 4_064);
    assert_eq!(direct.index_bytes(), 4_096);
    assert_eq!(direct.ledger_bytes(), 3_072);
    assert_eq!(direct.tail_bytes(), 11_232);
    assert_eq!(direct.resident(), 11_312);
    assert_eq!(direct.allocations(), 1);
}

#[test]
fn index_keeps_load_limit() {
    let result = plan::Plan::<mode::Direct>::new(64 * ENTRY_OVERHEAD);
    let lower = result.expect("test operation must succeed").footprint();
    let result = plan::Plan::<mode::Direct>::new(65 * ENTRY_OVERHEAD);
    let upper = result.expect("test operation must succeed").footprint();
    assert_eq!(lower.index_bytes(), 2_048);
    assert_eq!(upper.index_bytes(), 4_096);
}

#[test]
fn table_matches_plan() {
    let result = plan::Plan::<mode::Direct>::new(4096);
    let plan = result.expect("test operation must succeed");
    let bounds = plan.footprint();
    let seed = Seed::try_acquire().expect("test entropy");
    let (table, usage) = Tracker::usage(|| {
        plan.try_table(plan.capacity(), seed)
            .expect("test operation must succeed")
    });
    assert_eq!(table.capacity(), 4096);
    assert_eq!(usage, (bounds.allocations(), bounds.resident()));
}

#[test]
fn ring_keeps_wrapping() {
    let result = plan::Plan::<mode::Direct>::new(128);
    let plan = result.expect("test operation must succeed");
    let mut table = (plan.try_table(plan.capacity(), Seed::try_acquire().expect("test entropy")))
        .expect("test operation must succeed");
    let value = b"0123456789ab";
    let mut pending = Storage::try_new(128, 4).expect("journal storage");
    for _ in 0..6 {
        assert!(table.insert(&mut pending, b"x-rings", value) == Ok(()));
    }

    let field = (table.field(0)).expect("test value must be present");
    assert!(!field.name().span().parts().1.is_empty());
    assert!(field.name().span().is_equal(b"x-rings"));
    assert!(field.value().is_equal(value));
    assert_eq!(table.find(&mut pending, b"x-rings", value).exact, Some(0));
}

#[test]
fn seed_keeps_table_hashes() {
    let result = plan::Plan::<mode::Direct>::new(128);
    let plan = result.expect("test operation must succeed");
    let mut first = (plan.try_table(plan.capacity(), Seed::try_acquire().expect("test entropy")))
        .expect("test operation must succeed");
    let seed = first.seed().clone();
    let probe = first.probe(Entry::new(b"x-segment", b"payload"));
    assert_eq!(
        seed.probe(Entry::new(b"x-segment", b"payload"))
            .digest()
            .words(),
        probe.digest().words()
    );
    assert_eq!(
        first.seed().needle(b"x-segment").hash(),
        probe.digest().name()
    );

    let mut pending = Storage::try_new(128, 4).expect("journal storage");
    assert!(first.insert(&mut pending, b"x-segment", b"payload") == Ok(()));
    assert_eq!(first.entry_count(), 1);
}

#[test]
fn staged_ring_commits() {
    let result = plan::Plan::<mode::Staged>::new(96);
    let plan = result.expect("test operation must succeed");
    let mut table = (plan.try_table(plan.capacity())).expect("test operation must succeed");
    let bytes = b"0123456789abcdefghijklm";
    Tracker::no_alloc(|| {
        for _ in 0..5 {
            let name = table.try_begin();
            let mut name = name.expect("test operation must succeed");
            assert!(name.push(b"x-ring") == Ok(()));
            let value = name.finish();
            let mut value = value.ok().expect("test operation must succeed");
            assert!(value.push(bytes) == Ok(()));
            value.commit();
        }
    });

    let field = (table.field(0)).expect("test value must be present");
    assert!(!field.value().parts().1.is_empty());
    assert!(field.name().span().is_equal(b"x-ring"));
    assert!(field.value().is_equal(bytes));
}

#[test]
fn insert_evict_share_owner() {
    let result = plan::Plan::<mode::Staged>::new(96);
    let plan = result.expect("test operation must succeed");
    let mut table = (plan.try_table(plan.capacity())).expect("test operation must succeed");

    table.try_insert(b":method", b"GET").expect("dynamic entry");
    table.try_insert(b"x-one", b"1").expect("dynamic entry");
    assert_eq!(table.entry_count(), 2);
    let newest = (table.field(0)).expect("test value must be present");
    assert!(newest.name().span().is_equal(b"x-one"));
    assert!(newest.value().is_equal(b"1"));
    assert!((newest.name().proof()) == (block::Name::REGULAR));

    table
        .try_insert(b":path", b"/bounded")
        .expect("dynamic entry");
    assert!(table.current_size() <= table.max_size());
    let newest = (table.field(0)).expect("test value must be present");
    assert!(newest.name().span().is_equal(b":path"));
    assert!((newest.name().proof().head()) == (head::Name::Path));
    let kept = (table.field(1)).expect("test value must be present");
    assert!(kept.name().span().is_equal(b"x-one"));
    assert!(kept.value().is_equal(b"1"));
}

#[test]
fn refs_stay_in_arena() {
    let result = plan::Plan::<mode::Staged>::new(128);
    let plan = result.expect("test operation must succeed");
    let mut table = (plan.try_table(128)).expect("test operation must succeed");
    table
        .try_insert(b"content-type", b"application/json")
        .expect("dynamic entry");

    let name = table.try_begin();
    let name = name.expect("test operation must succeed");
    let value = name.copy(0);
    let mut value = value.ok().expect("test operation must succeed");
    assert!(value.push(b"text/plain") == Ok(()));
    value.commit();
    let field = (table.field(0)).expect("test value must be present");
    assert!(field.name().span().is_equal(b"content-type"));
    assert!(field.value().is_equal(b"text/plain"));

    for _ in 0..8 {
        assert!(table.edit().duplicate(0) == Ok(()));
    }
    let copy = (table.field(0)).expect("test value must be present");
    assert!(copy.name().span().is_equal(b"content-type"));
    assert!(copy.value().is_equal(b"text/plain"));
}

#[test]
fn ring_matches_model() {
    for capacity in [0, 31, 32, 33, 63, 64, 95, 96, 127, 128, 255, 4096, 8192] {
        let result = plan::Plan::<mode::Direct>::new(capacity);
        let plan = result.expect("test operation must succeed");
        let mut table = (plan
            .try_table(plan.capacity(), Seed::try_acquire().expect("test entropy")))
        .expect("test operation must succeed");
        let mut model = Vec::<(Vec<u8>, Vec<u8>)>::new();
        let mut pending = Storage::try_new(4096, 16).expect("journal storage");
        for _ in 0..capacity / ENTRY_OVERHEAD {
            assert!(table.insert(&mut pending, b"", b"") == Ok(()));
            model.push((Vec::new(), Vec::new()));
        }
        assert_eq!(
            table.find(&mut pending, b"", b"").exact,
            (capacity >= ENTRY_OVERHEAD).then_some(0)
        );
        let mut limit = capacity;
        let mut random = Random::new(capacity as u64 + 1);
        for turn in 0..512 {
            if turn % 17 == 0 {
                limit = random.advance() % (capacity + 1);
                table.edit().set_limit(limit);
                model.trim(limit, 0);
            } else {
                let name = random.bytes(NonZero::new(23).expect("name width"));
                let value = random.bytes(NonZero::new(47).expect("value width"));
                let incoming = ENTRY_OVERHEAD + name.len() + value.len();
                let outcome = table.insert(&mut pending, &name, &value);
                if incoming > limit {
                    assert!(
                        outcome
                            == Err(Failure::Capacity {
                                required: incoming,
                                limit,
                            })
                    );
                } else {
                    assert!(outcome == Ok(()));
                    model.trim(limit, incoming);
                    model.insert(0, (name, value));
                }
            }
            assert_eq!(table.entry_count(), model.len());
            assert_eq!(table.max_size(), limit);
            let mut newest = 0;
            assert_eq!(table.newest_size(0), newest);
            for (index, (name, value)) in model.iter().enumerate() {
                newest += ENTRY_OVERHEAD + name.len() + value.len();
                assert_eq!(table.newest_size(index + 1), newest);
                let field = (table.field(index)).expect("test value must be present");
                assert!(field.name().span().is_equal(name));
                assert!(field.value().is_equal(value));
                let exact = model
                    .iter()
                    .position(|item| item.0 == *name && item.1 == *value);
                let named = model.iter().position(|item| item.0 == *name);
                assert_eq!(table.find(&mut pending, name, value).exact, exact);
                assert_eq!(table.find(&mut pending, name, b"absent").name, named);
            }
            assert_eq!(table.current_size(), newest);
            assert_eq!(table.newest_size(usize::MAX), newest);
        }
    }
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;
type Block<'a> = &'a [(&'a [u8], &'a [u8])];

fn direct(capacity: usize) -> table::Table<mode::Direct> {
    let plan = plan::Plan::<mode::Direct>::new(capacity).expect("table plan");
    plan.try_table(capacity, Seed::try_acquire().expect("test entropy"))
        .expect("table storage")
}

fn matches(table: &mut table::Table<mode::Direct>, model: &Rows) {
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    assert_eq!(table.entry_count(), model.len());
    assert_eq!(table.current_size(), model.size());
    assert!(table.field(model.len()).is_none());
    let mut newest = 0;
    for (index, (name, value)) in model.iter().enumerate() {
        newest += ENTRY_OVERHEAD + name.len() + value.len();
        assert_eq!(table.newest_size(index + 1), newest);
        let field = table.field(index).expect("live entry");
        assert!(field.name().span().is_equal(name));
        assert!(field.value().is_equal(value));
        let exact = model
            .iter()
            .position(|item| item.0 == *name && item.1 == *value);
        let named = model.iter().position(|item| item.0 == *name);
        assert_eq!(table.find(&mut pending, name, value).exact, exact);
        assert_eq!(table.find(&mut pending, name, b"absent").name, named);
    }
    assert_eq!(table.find(&mut pending, b"absent", b"").name, None);
}

fn insert(table: &mut table::Table<mode::Direct>, model: &mut Rows, name: &[u8], value: &[u8]) {
    let limit = table.max_size();
    let incoming = ENTRY_OVERHEAD + name.len() + value.len();
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    let outcome = table.insert(&mut pending, name, value);
    if incoming > limit {
        assert!(
            outcome
                == Err(Failure::Capacity {
                    required: incoming,
                    limit,
                })
        );
    } else {
        assert!(outcome == Ok(()));
        model.trim(limit, incoming);
        model.insert(0, (name.to_vec(), value.to_vec()));
    }
}

fn stage(
    table: &mut table::Table<mode::Direct>,
    model: &mut Rows,
    block: Block<'_>,
    keep: bool,
) {
    let limit = table.max_size();
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    let mut next = model.clone();
    let mut staged = 0;
    let mut draft = Draft::new(table, &mut pending);
    for (name, value) in block {
        let incoming = ENTRY_OVERHEAD + name.len() + value.len();
        let outcome = draft.query(Entry::new(name, value)).try_insert::<true>();
        if incoming > limit {
            let failure = Failure::Capacity {
                required: incoming,
                limit,
            };
            assert_eq!(outcome, Err(failure));
        } else {
            assert_eq!(outcome, Ok(()));
            next.trim(limit, incoming);
            staged = staged.min(next.len()) + 1;
            next.insert(0, (name.to_vec(), value.to_vec()));
        }
        let base = &next[staged..];
        for (name, value) in &next {
            let query = draft.query(Entry::new(name, value));
            let exact = next
                .iter()
                .position(|item| item.0 == *name && item.1 == *value);
            assert_eq!(query.exact_index(), exact);
            for first in 0..=base.len() {
                let exact = (first..base.len())
                    .find(|index| base[*index].0 == *name && base[*index].1 == *value);
                let named = (first..base.len()).find(|index| base[*index].0 == *name);
                assert_eq!(query.base_exact(first), exact);
                assert_eq!(query.base_name(first), named);
            }
        }
    }
    if keep {
        draft.finish().apply();
        *model = next;
    } else {
        draft.rollback();
    }
    matches(table, model);
}

#[test]
fn apply_keeps_edges() {
    let wide = [b'v'; 32];
    let cases: [(usize, Block<'_>, &[Block<'_>]); 6] = [
        (
            102,
            &[(b"n", b"1"), (b"n", b"2"), (b"m", b"3")],
            &[&[(b"m", b"4"), (b"m", b"3")], &[(b"m", b"4")]],
        ),
        (
            102,
            &[(b"n", b"1"), (b"m", b"2"), (b"m", b"3")],
            &[&[(b"m", b"3"), (b"n", b"1")], &[(b"m", b"3")]],
        ),
        (
            68,
            &[(b"a", b"1"), (b"b", b"1")],
            &[&[(b"a", b"1"), (b"b", b"1")], &[(b"b", b"1"), (b"b", b"1")]],
        ),
        (
            4096,
            &[(b"a", b"1")],
            &[&[(b"a", b"1"), (b"a", b"1")], &[(b"a", b"2"), (b"a", b"1")]],
        ),
        (
            102,
            &[(b"x", b"1"), (b"x", b"1"), (b"y", b"2")],
            &[&[(b"z", b"3")], &[(b"z", b"4")], &[(b"x", b"1")], &[(b"w", b"5")]],
        ),
        (
            64,
            &[(b"", &wide)],
            &[&[(b"a", b"1")], &[(b"", &wide)], &[(b"", b"")], &[(b"", b"")]],
        ),
    ];
    for (capacity, base, blocks) in cases {
        for keep in [true, false] {
            let mut table = direct(capacity);
            let mut model = Rows::new();
            for (name, value) in base {
                insert(&mut table, &mut model, name, value);
            }
            matches(&mut table, &model);
            for block in blocks {
                stage(&mut table, &mut model, block, keep);
            }
            for (name, value) in base {
                insert(&mut table, &mut model, name, value);
                matches(&mut table, &model);
            }
        }
    }
}

#[test]
fn apply_matches_model() {
    const NAMES: [&[u8]; 4] = [b"", b"a", b"bb", b"ccc"];
    const VALUES: [&[u8]; 4] = [b"", b"1", b"22", b"a-value-wider-than-one-entry-overhead"];
    for capacity in [32, 64, 68, 96, 102, 128, 255, 512] {
        let mut table = direct(capacity);
        let mut model = Rows::new();
        let mut random = Random::new(capacity as u64 + 1);
        for _ in 0..512 {
            match random.advance() % 8 {
                0 => {
                    let limit = random.advance() % (capacity + 1);
                    table.edit().set_limit(limit);
                    model.trim(limit, 0);
                    matches(&mut table, &model);
                }
                1 => {
                    let name = NAMES[random.advance() % NAMES.len()];
                    let value = VALUES[random.advance() % VALUES.len()];
                    insert(&mut table, &mut model, name, value);
                    matches(&mut table, &model);
                }
                turn => {
                    let mut block = Vec::<(&[u8], &[u8])>::new();
                    for _ in 0..random.advance() % 5 {
                        block.push((
                            NAMES[random.advance() % NAMES.len()],
                            VALUES[random.advance() % VALUES.len()],
                        ));
                    }
                    stage(&mut table, &mut model, &block, turn != 2);
                }
            }
        }
    }
}

#[test]
fn reserved_ring_is_stable() {
    let result = plan::Plan::<mode::Direct>::new(4096);
    let plan = result.expect("test operation must succeed");
    let mut table = (plan.try_table(plan.capacity(), Seed::try_acquire().expect("test entropy")))
        .expect("test operation must succeed");
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    assert!(table.insert(&mut pending, b"x-steady", b"value") == Ok(()));
    Tracker::no_alloc(|| {
        for turn in 0u64..1024 {
            let value = turn.to_le_bytes();
            assert!(table.insert(&mut pending, b"x-churn", &value) == Ok(()));
            assert_eq!(table.find(&mut pending, b"x-churn", &value).exact, Some(0));
        }
    });
}
