pub mod common;

use std::{iter, num::NonZero};

use common::field::{
    Random,
    dynamics::{Direct as _, Insert as _, Model as _},
};
use dope_test::alloc::Tracker;
use o3::depot::map::ledger::Failure;
use sark_http::{
    field::{
        head,
        metadata::{
            block,
            hpack::decode::{Blocks, Decoder},
            map::record::Entry,
            section::rules::RetainRaw,
        },
    },
    payload::compress::dynamic::{
        ENTRY_OVERHEAD,
        hash::Seed,
        mode, plan,
        table::{
            Table,
            delta::{Draft, buffer::Storage},
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plan_has_exact_bounds() {
    let plan = plan::Plan::<mode::Staged>::new(4096).expect("staged plan");
    assert_eq!(plan.capacity(), 4096);
    let staged = plan.footprint();
    assert_eq!(staged.arena_bytes(), 8_128);
    assert_eq!(staged.index_bytes(), 0);
    assert_eq!(staged.ledger_bytes(), 1_024);
    assert_eq!(staged.tail_bytes(), 9_152);
    assert_eq!(staged.resident(), 9_216);
    assert_eq!(staged.allocations(), 1);

    let empty = plan::Plan::<mode::Staged>::new(0).expect("empty plan");
    assert_eq!(empty.footprint().tail_bytes(), 0);
    assert_eq!(empty.footprint().resident(), 64);
    let mut table = empty.try_table(0).expect("empty table");
    let error = table
        .try_begin()
        .err()
        .expect("empty dynamic table must reject an insertion");
    assert_eq!(error.required, ENTRY_OVERHEAD);
    assert_eq!(error.limit, 0);

    let plan = plan::Plan::<mode::Direct>::new(4096).expect("direct plan");
    let direct = plan.footprint();
    assert_eq!(direct.arena_bytes(), 4_064);
    assert_eq!(direct.index_bytes(), 4_096);
    assert_eq!(direct.ledger_bytes(), 3_072);
    assert_eq!(direct.tail_bytes(), 11_232);
    assert_eq!(direct.resident(), 11_312);
    assert_eq!(direct.allocations(), 1);

    let seed = Seed::try_acquire().expect("seed");
    let sample = Tracker::begin();
    let table = plan.try_table(plan.capacity(), seed).expect("table");
    let usage = sample.finish();
    assert_eq!(table.capacity(), 4096);
    assert_eq!(usage.allocations, direct.allocations());
    assert_eq!(usage.allocated_bytes, direct.resident());
}

#[test]
fn inspects_discard_table() {
    let plan = plan::Plan::<mode::Staged>::new(64).expect("plan");
    let decoder = Decoder::try_from(plan, 64).expect("decoder");
    let mut blocks = Blocks::<RetainRaw, block::Plan, ()>::new(decoder);
    blocks
        .idle()
        .expect("idle")
        .discard((b"@\x01x\x01y", None::<iter::Empty<&[u8]>>))
        .expect("indexed literal");
    let decoder = blocks.into_decoder().expect("completed block");
    assert_eq!((decoder.dyn_len(), decoder.dyn_size()), (1, 34));
    let (name, value) = decoder.dyn_get(0).expect("newest");
    assert!(name.is_equal(b"x") && value.is_equal(b"y"));

    let decoder = decoder.discard(&[0x20]).expect("resize");
    assert_eq!(decoder.dyn_max(), 0);
    assert!(decoder.dyn_get(0).is_none());
}

#[test]
fn index_keeps_load_limit() {
    for (rows, bytes) in [(64, 2_048), (65, 4_096)] {
        let plan = plan::Plan::<mode::Direct>::new(rows * ENTRY_OVERHEAD).expect("direct plan");
        assert_eq!(plan.footprint().index_bytes(), bytes);
    }
}

#[test]
fn ring_keeps_wrapping() {
    let mut table = Table::try_direct(128).expect("table");
    let value = b"0123456789ab";
    let mut pending = Storage::try_new(128, 4).expect("journal storage");
    for _ in 0..6 {
        table.insert(&mut pending, b"x-rings", value).expect("wrap");
    }

    let field = table.field(0).expect("newest");
    assert!(!field.name().span().parts().1.is_empty());
    assert!(field.name().span().is_equal(b"x-rings"));
    assert!(field.value().is_equal(value));
    assert_eq!(table.find(&mut pending, b"x-rings", value).exact, Some(0));
}

#[test]
fn seed_keeps_table_hashes() {
    let plan = plan::Plan::<mode::Direct>::new(128).expect("plan");
    let seed = Seed::try_acquire().expect("test entropy");
    let mut first = plan
        .try_table(plan.capacity(), seed.clone())
        .expect("table");
    let field = Entry::new(b"x-segment", b"payload");
    let mut pending = Storage::try_new(128, 4).expect("journal storage");
    let probe = Draft::new(&mut first, &mut pending).probe(field);
    assert!(seed.probe(field).digest() == probe.digest());
    assert!(seed.needle(field.name) == probe.needle());

    first
        .insert(&mut pending, field.name, field.value)
        .expect("insert");
    assert_eq!(first.entry_count(), 1);
}

#[test]
fn staged_ring_commits() {
    let mut table = Table::try_staged(96).expect("table");
    let bytes = b"0123456789abcdefghijklm";
    let sample = Tracker::begin();
    for _ in 0..5 {
        table.try_insert(b"x-ring", bytes).expect("ring insert");
    }
    let usage = sample.finish();
    assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));

    let field = table.field(0).expect("newest");
    assert!(!field.value().parts().1.is_empty());
    assert!(field.name().span().is_equal(b"x-ring"));
    assert!(field.value().is_equal(bytes));
}

#[test]
fn insert_evict_share_owner() {
    let mut table = Table::try_staged(96).expect("table");

    table.try_insert(b":method", b"GET").expect("dynamic entry");
    table.try_insert(b"x-one", b"1").expect("dynamic entry");
    assert_eq!(table.entry_count(), 2);
    let newest = table.field(0).expect("newest");
    assert!(newest.name().span().is_equal(b"x-one"));
    assert!(newest.value().is_equal(b"1"));
    assert_eq!(newest.name().proof(), block::Name::REGULAR);

    table
        .try_insert(b":path", b"/bounded")
        .expect("dynamic entry");
    assert!(table.current_size() <= table.max_size());
    let newest = table.field(0).expect("newest");
    assert!(newest.name().span().is_equal(b":path"));
    assert_eq!(newest.name().proof().head(), head::Name::Path);
    let kept = table.field(1).expect("retained");
    assert!(kept.name().span().is_equal(b"x-one"));
    assert!(kept.value().is_equal(b"1"));
}

#[test]
fn refs_stay_in_arena() {
    let mut table = Table::try_staged(128).expect("table");
    table
        .try_insert(b"content-type", b"application/json")
        .expect("dynamic entry");

    let name = table.try_begin().expect("name");
    let mut value = name.copy(0).ok().expect("copy");
    value.push(b"text/plain").expect("replacement");
    value.commit();
    for copies in [0, 8] {
        for _ in 0..copies {
            table.edit().duplicate(0).expect("duplicate");
        }
        let field = table.field(0).expect("newest");
        assert!(field.name().span().is_equal(b"content-type"));
        assert!(field.value().is_equal(b"text/plain"));
    }
}

#[test]
fn ring_matches_model() {
    for capacity in [0, 31, 32, 33, 63, 64, 95, 96, 127, 128, 255, 4096, 8192] {
        let mut table = Table::try_direct(capacity).expect("table");
        let mut model = Rows::new();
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
                let outcome = table.insert(&mut pending, &name, &value);
                record(&mut model, limit, name, value, outcome);
            }
            assert_eq!(table.max_size(), limit);
            verify(&mut table, &mut pending, &model);
        }
    }
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;
type Block<'a> = &'a [(&'a [u8], &'a [u8])];

fn verify(table: &mut Table<mode::Direct>, pending: &mut Storage, model: &Rows) {
    assert_eq!(table.entry_count(), model.len());
    let mut newest = 0;
    assert_eq!(table.newest_size(0), newest);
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
        assert_eq!(table.find(pending, name, value).exact, exact);
        assert_eq!(table.find(pending, name, b"absent").name, named);
    }
    assert_eq!(table.current_size(), newest);
    assert_eq!(table.newest_size(usize::MAX), newest);
}

fn matches(table: &mut Table<mode::Direct>, model: &Rows) {
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    verify(table, &mut pending, model);
    assert!(table.field(model.len()).is_none());
    assert_eq!(table.find(&mut pending, b"absent", b"").name, None);
}

fn record<T: AsRef<[u8]> + Into<Vec<u8>>>(
    rows: &mut Rows,
    limit: usize,
    name: T,
    value: T,
    result: Result<(), Failure>,
) {
    let required = ENTRY_OVERHEAD + name.as_ref().len() + value.as_ref().len();
    if required > limit {
        assert_eq!(result, Err(Failure::Capacity { required, limit }));
        return;
    }
    assert_eq!(result, Ok(()));
    rows.trim(limit, required);
    rows.insert(0, (name.into(), value.into()));
}

fn insert(table: &mut Table<mode::Direct>, model: &mut Rows, name: &[u8], value: &[u8]) {
    let limit = table.max_size();
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    let outcome = table.insert(&mut pending, name, value);
    record(model, limit, name, value, outcome);
}

fn stage(table: &mut Table<mode::Direct>, model: &mut Rows, block: Block<'_>, keep: bool) {
    let limit = table.max_size();
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    let mut next = model.clone();
    let mut staged = 0;
    let mut draft = Draft::new(table, &mut pending);
    for &(name, value) in block {
        let outcome = draft.query(Entry::new(name, value)).try_insert::<true>();
        record(&mut next, limit, name, value, outcome);
        if outcome.is_ok() {
            staged = (staged + 1).min(next.len());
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
            &[
                &[(b"z", b"3")],
                &[(b"z", b"4")],
                &[(b"x", b"1")],
                &[(b"w", b"5")],
            ],
        ),
        (
            64,
            &[(b"", &wide)],
            &[
                &[(b"a", b"1")],
                &[(b"", &wide)],
                &[(b"", b"")],
                &[(b"", b"")],
            ],
        ),
    ];
    for (capacity, base, blocks) in cases {
        for keep in [true, false] {
            let mut table = Table::try_direct(capacity).expect("table");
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
        let mut table = Table::try_direct(capacity).expect("table");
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
    let mut table = Table::try_direct(4096).expect("table");
    let mut pending = Storage::try_new(4096, 16).expect("journal storage");
    assert!(table.insert(&mut pending, b"x-steady", b"value") == Ok(()));
    let sample = Tracker::begin();
    for turn in 0u64..1024 {
        let value = turn.to_le_bytes();
        assert!(table.insert(&mut pending, b"x-churn", &value) == Ok(()));
        assert_eq!(table.find(&mut pending, b"x-churn", &value).exact, Some(0));
    }
    let usage = sample.finish();
    assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
}
