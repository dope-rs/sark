use std::{iter, mem, num::NonZero};

use crate::common::http::field::{
    Random,
    dynamics::{Direct, Insert as _},
};
use dope_test::alloc::Tracker;
use o3::{
    buffer::pool,
    depot::map::ledger::{self, Failure},
};
use sark_core::http::{
    field::{
        head,
        metadata::{
            block,
            hpack::decode::{Admission, Blocks, Decoder},
            map::record::Entry,
            section::{
                rules::{RejectPush, RetainRaw},
                state::decode::Final,
            },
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

#[test]
fn plan_has_exact_bounds() {
    let staged = ledger::Plan::<mode::Staged>::try_new(4096).expect("staged plan");
    assert_eq!(staged.capacity(), 4096);
    assert_eq!(staged.arena_bytes(), 8_128);
    assert_eq!(staged.index_bytes(), 0);
    assert_eq!(staged.tail_bytes(), 9_152);
    assert_eq!(staged.size(), 9_216);

    let direct = ledger::Plan::<mode::Direct>::try_new(4096).expect("direct plan");
    assert_eq!(direct.arena_bytes(), 4_064);
    assert_eq!(direct.index_bytes(), 4_096);
    assert_eq!(direct.tail_bytes(), 11_232);
    assert_eq!(direct.size(), 11_312);

    let plans = plan::Plans::new(4096, 0).expect("table plans");
    let seed = Seed::try_acquire().expect("seed");
    let sample = Tracker::begin();
    let encoder = plans.encoder.try_table(4096, seed).expect("encoder");
    let mut table = plans.decoder.try_table(0).expect("empty table");
    let usage = sample.finish();
    assert_eq!(encoder.capacity(), 4096);
    assert_eq!((usage.allocations, usage.allocated_bytes), (2, 11_376));
    let error = table
        .try_begin()
        .err()
        .expect("empty dynamic table must reject an insertion");
    assert_eq!(error.required, ENTRY_OVERHEAD);
    assert_eq!(error.limit, 0);
}

#[test]
fn inspects_discard_table() {
    let plan = plan::Plan::<mode::Staged>::new(64).expect("plan");
    let decoder = Decoder::try_from(plan, 64).expect("decoder");
    type Reader = Blocks<RetainRaw, block::Plan, ()>;
    const END: Option<iter::Empty<&[u8]>> = None;
    let mut blocks = Reader::new(decoder);
    blocks
        .idle()
        .expect("idle")
        .discard((b"@\x01x\x01y", END))
        .expect("indexed literal");
    let (head, admit) = blocks
        .idle()
        .expect("idle")
        .decode::<RejectPush>(
            pool::Span::try_new(64).expect("storage"),
            block::Kind::Trailers,
            block::Connect::Disabled,
            (&[0xbe], END),
        )
        .expect("newest");
    assert_eq!(admit, Admission::Admitted);
    assert!(
        matches!(head, Final::Other(head, _) if head.fields().iter().eq([Entry::new(b"x", b"y")]))
    );
    let decoder = blocks.into_decoder().expect("completed block");
    assert_eq!((decoder.dyn_len(), decoder.dyn_size()), (1, 34));

    let mut blocks = Reader::new(decoder);
    blocks
        .idle()
        .expect("idle")
        .discard((b"\x20@\x01x\x01y", END))
        .expect("resize");
    let decoder = blocks.into_decoder().expect("empty table");
    assert_eq!((decoder.dyn_len(), decoder.dyn_size()), (0, 0));
}

#[test]
fn index_keeps_load_limit() {
    for (rows, bytes) in [(64, 2_048), (65, 4_096)] {
        let plan =
            ledger::Plan::<mode::Direct>::try_new(rows * ENTRY_OVERHEAD).expect("direct plan");
        assert_eq!(plan.index_bytes(), bytes);
    }
}

#[test]
fn ring_keeps_wrapping() {
    let mut base = Direct::try_new(128, 128, 4).expect("base");
    let value = b"0123456789ab";
    for _ in 0..6 {
        base.insert(b"x-rings", value).expect("wrap");
    }

    let field = base.table.field(0).expect("newest");
    assert!(!field.name().span().parts().1.is_empty());
    assert!(field.name().span().is_equal(b"x-rings"));
    assert!(field.value().is_equal(value));
    assert_eq!(base.find(b"x-rings", value).exact, Some(0));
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
    let mut draft = Draft::new(&mut first, &mut pending);
    let probe = draft.probe(field);
    assert!(seed.probe(field).digest() == probe.digest());
    assert!(seed.needle(field.name) == probe.needle());

    draft.query(field).try_insert::<true>().expect("insert");
    draft.finish().apply();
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
        let mut base = Direct::try_new(capacity, 4096, 16).expect("base");
        let mut model = Rows::new();
        for _ in 0..capacity / ENTRY_OVERHEAD {
            assert_eq!(base.insert(b"", b""), Ok(()));
            model.push((Vec::new(), Vec::new()));
        }
        assert_eq!(
            base.find(b"", b"").exact,
            (capacity >= ENTRY_OVERHEAD).then_some(0)
        );
        let mut limit = capacity;
        let mut random = Random::new(capacity as u64 + 1);
        for turn in 0..512 {
            if turn % 17 == 0 {
                limit = random.advance() % (capacity + 1);
                base.table.edit().set_limit(limit);
                trim(&mut model, limit);
            } else {
                let name = random.bytes(NonZero::new(23).expect("name width"));
                let value = random.bytes(NonZero::new(47).expect("value width"));
                let outcome = base.insert(&name, &value);
                record(&mut model, limit, name, value, outcome);
            }
            assert_eq!(base.table.max_size(), limit);
            verify(&mut base, &model);
        }
    }
}

type Rows<T> = Vec<(T, T)>;
type Block<'a> = &'a [(&'a [u8], &'a [u8])];

fn verify<T: AsRef<[u8]> + Eq>(base: &mut Direct, model: &[(T, T)]) {
    let table = &base.table;
    assert_eq!(table.entry_count(), model.len());
    let mut newest = 0;
    assert_eq!(table.newest_size(0), newest);
    for (index, (name, value)) in model.iter().enumerate() {
        let (name, value) = (name.as_ref(), value.as_ref());
        newest += ENTRY_OVERHEAD + name.len() + value.len();
        assert_eq!(table.newest_size(index + 1), newest);
        let field = table.field(index).expect("live entry");
        assert!(field.name().span().is_equal(name));
        assert!(field.value().is_equal(value));
    }
    assert_eq!(table.current_size(), newest);
    assert_eq!(table.newest_size(usize::MAX), newest);
    let mut draft = base.draft();
    for row in model {
        let name = row.0.as_ref();
        let hit = draft.query(Entry::new(name, row.1.as_ref())).both_index();
        let miss = draft.query(Entry::new(name, b"absent")).both_index();
        assert_eq!(hit.exact, model.iter().position(|item| item == row));
        assert_eq!(miss.name, model.iter().position(|item| item.0 == row.0));
    }
    draft.rollback();
}

fn matches(base: &mut Direct, model: Block<'_>) {
    verify(base, model);
    assert!(base.table.field(model.len()).is_none());
    assert_eq!(base.find(b"absent", b"").name, None);
}

fn trim<T: AsRef<[u8]>>(rows: &mut Rows<T>, mut limit: usize) {
    for (index, (name, value)) in rows.iter().enumerate() {
        let size = ENTRY_OVERHEAD + name.as_ref().len() + value.as_ref().len();
        let Some(room) = limit.checked_sub(size) else {
            rows.truncate(index);
            break;
        };
        limit = room;
    }
}

fn record<T: AsRef<[u8]>>(
    rows: &mut Rows<T>,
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
    trim(rows, limit - required);
    rows.insert(0, (name, value));
}

fn insert<'a>(base: &mut Direct, model: &mut Rows<&'a [u8]>, name: &'a [u8], value: &'a [u8]) {
    let limit = base.table.max_size();
    let outcome = base.insert(name, value);
    record(model, limit, name, value, outcome);
}

fn stage<'a>(
    source: &mut Direct,
    model: &mut Rows<&'a [u8]>,
    block: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    keep: bool,
) {
    let limit = source.table.max_size();
    let mut next = if keep {
        mem::take(model)
    } else {
        model.clone()
    };
    let mut staged = 0;
    let mut draft = source.draft();
    for (name, value) in block {
        let outcome = draft.query(Entry::new(name, value)).try_insert::<true>();
        record(&mut next, limit, name, value, outcome);
        if outcome.is_ok() {
            staged = (staged + 1).min(next.len());
        }
        let base = &next[staged..];
        for row in &next {
            let query = draft.query(Entry::new(row.0, row.1));
            assert_eq!(
                query.exact_index(),
                next.iter().position(|item| item == row)
            );
            let (mut exact, mut named) = (None, None);
            for first in (0..=base.len()).rev() {
                if let Some(&(key, bytes)) = base.get(first)
                    && key == row.0
                {
                    named = Some(first);
                    if bytes == row.1 {
                        exact = named;
                    }
                }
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
            let mut table = Direct::try_new(capacity, 4096, 16).expect("base");
            let mut model = Rows::new();
            for (name, value) in base {
                insert(&mut table, &mut model, name, value);
            }
            matches(&mut table, &model);
            for block in blocks {
                stage(&mut table, &mut model, block.iter().copied(), keep);
                matches(&mut table, &model);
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
        let mut base = Direct::try_new(capacity, 4096, 16).expect("base");
        let mut model = Rows::new();
        let mut random = Random::new(capacity as u64 + 1);
        for _ in 0..512 {
            match random.advance() % 8 {
                0 => {
                    let limit = random.advance() % (capacity + 1);
                    base.table.edit().set_limit(limit);
                    trim(&mut model, limit);
                }
                1 => {
                    let name = NAMES[random.advance() % NAMES.len()];
                    let value = VALUES[random.advance() % VALUES.len()];
                    insert(&mut base, &mut model, name, value);
                }
                turn => {
                    let block = (0..random.advance() % 5).map(|_| {
                        (
                            NAMES[random.advance() % NAMES.len()],
                            VALUES[random.advance() % VALUES.len()],
                        )
                    });
                    stage(&mut base, &mut model, block, turn != 2);
                }
            }
            matches(&mut base, &model);
        }
    }
}

#[test]
fn reserved_ring_is_stable() {
    let mut base = Direct::try_new(4096, 4096, 16).expect("base");
    assert_eq!(base.insert(b"x-steady", b"value"), Ok(()));
    let sample = Tracker::begin();
    for turn in 0u64..1024 {
        let value = turn.to_le_bytes();
        assert_eq!(base.insert(b"x-churn", &value), Ok(()));
        assert_eq!(base.find(b"x-churn", &value).exact, Some(0));
    }
    let usage = sample.finish();
    assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
}
