pub mod common;

use common::field::dynamics::{Direct as _, INVALID, Insert as _, NAME, SPACE, VALID};
use o3::{buffer::write::Sink, depot::map::ledger};
use sark_http::{
    field::{
        head,
        metadata::{
            block::{
                self, Validation,
                Validation::{Malformed, Valid},
            },
            map::record::Entry,
        },
    },
    payload::compress::dynamic::{
        hash::Seed,
        insert::stages,
        mode, plan,
        table::{
            Table,
            delta::{self, buffer::Storage},
        },
    },
};

#[test]
fn delta_searches_future() {
    let mut base = Table::try_direct(68).expect("base");
    let mut storage = Storage::try_new(68, 2).expect("journal");
    base.insert(&mut storage, b"a", b"1").expect("first");
    base.insert(&mut storage, b"b", b"2").expect("second");
    let mut draft = delta::Draft::new(&mut base, &mut storage);
    assert_eq!(draft.newest(Entry::new(b"b", b"2")), Some(true));
    assert_eq!(draft.newest(Entry::new(b"b", b"1")), Some(false));

    for entry in [Entry::new(b"c", b"3"), Entry::new(b"d", b"4")] {
        draft.query(entry).try_insert::<true>().expect("stage");
    }
    for (name, value, relative) in [(b"d", b"4", 0), (b"c", b"3", 1)] {
        let field = Entry::new(name, value);
        assert_eq!(draft.newest(field), Some(relative == 0));
        let query = draft.query(field);
        assert_eq!(query.exact_index(), Some(relative));
    }
    assert_eq!(draft.needle_index(b"c"), Some(1));
    assert_eq!(draft.query(Entry::new(b"b", b"2")).exact_index(), None);
    let mut query = draft.query(Entry::new(b"e", b"55"));
    let oldest = ledger::Position::Staged(1);
    assert_eq!(
        query.try_admit(oldest),
        Err(ledger::Error::Eviction(oldest))
    );
    assert_eq!(
        query.try_insert::<true>(),
        Err(ledger::Failure::Entries { len: 2, limit: 2 })
    );
    assert_eq!(draft.query(Entry::new(b"c", b"3")).exact_index(), Some(1));

    draft.finish().apply();
    for (index, name) in [b"d", b"c"].into_iter().enumerate() {
        let field = base.field(index).expect("retained");
        assert!(field.name().span().is_equal(name));
    }
}

#[test]
fn journal_applies_once() {
    let plan = plan::Plan::<mode::Direct>::new(102).expect("table plan");
    let seed = Seed::try_acquire().expect("test entropy");
    let mut origin = plan.try_table(102, seed.clone()).expect("origin");
    let mut pending = Storage::try_new(2, 1).expect("journal");
    let mut draft = delta::Draft::new(&mut origin, &mut pending);
    let old = Entry::new(b"x", b"0");
    draft.query(old).try_insert::<true>().expect("origin field");
    draft.finish();

    let table = plan.try_table(102, seed).expect("table");
    let mut journal = delta::Journal::new(table, pending);
    journal.apply();
    let mut draft = journal.draft();
    assert_eq!(draft.newest(old), None);
    let kept = Entry::new(b"a", b"1");
    draft.query(kept).try_insert::<true>().expect("field");
    draft.finish();
    journal.apply();
    journal.apply();
    let mut draft = journal.draft();
    assert_eq!(draft.base(draft.needle(b"a"), 1), None);
    draft.query(old).try_insert::<true>().expect("unpublished");
    draft.finish();
    let mut draft = journal.draft();
    draft.query(old).try_insert::<true>().expect("abandoned");
    journal.apply();
    let mut draft = journal.draft();
    assert_eq!(draft.newest(kept), Some(true));
    draft
        .query(old)
        .try_insert::<true>()
        .expect("before resize");
    draft.finish();
    journal.set_limit(34);
    journal.apply();
    assert_eq!(journal.draft().newest(kept), Some(true));
}

#[test]
fn commits_retained_suffix() {
    let mut table = Table::try_direct(68).expect("table");
    let mut pending = Storage::try_new(6, 3).expect("journal storage");
    for name in [b"a", b"b"] {
        table.insert(&mut pending, name, b"1").expect("insert");
    }
    let mut draft = delta::Draft::new(&mut table, &mut pending);
    let names = [b"c", b"d", b"e"];
    for name in names {
        draft
            .query(Entry::new(name, b"1"))
            .try_insert::<true>()
            .expect("insert");
    }
    let commit = draft.finish();
    assert_eq!(commit.fields().count(), names.len());
    for (field, name) in commit.fields().zip(names) {
        assert!(field.name().span().is_equal(name));
    }
    commit.apply();
    assert_eq!(table.current_size(), 68);
    for (name, expected) in [
        (b"a", None),
        (b"b", None),
        (b"c", None),
        (b"d", Some(1)),
        (b"e", Some(0)),
    ] {
        assert_eq!(table.find(&mut pending, name, b"1").exact, expected);
    }
}

#[test]
fn reuses_rollback_indices() {
    let mut table = Table::try_direct(128).expect("table");
    let mut pending = Storage::try_new(128, 2).expect("journal storage");
    let mut draft = delta::Draft::new(&mut table, &mut pending);
    let old = Entry::new(b"x-old", b"one");
    assert!(draft.query(old).try_insert::<true>().is_ok());
    draft.rollback();

    delta::Draft::new(&mut table, &mut pending).rollback();
    let mut draft = delta::Draft::new(&mut table, &mut pending);
    assert_eq!(draft.newest(old), None);
    assert_eq!(draft.query(old).exact_index(), None);
    let new = Entry::new(b"x-new", b"two");
    draft.query(new).try_insert::<true>().expect("reuse slot");
    draft.finish().apply();

    let mut draft = delta::Draft::new(&mut table, &mut pending);
    assert_eq!(draft.query(new).exact_index(), Some(0));
    draft.rollback();
}

#[test]
fn rejects_before_publish() {
    let mut table = Table::try_direct(128).expect("table");
    let mut pending = Storage::try_new(2, 2).expect("journal");
    let mut draft = delta::Draft::new(&mut table, &mut pending);
    assert_eq!(
        draft.query(Entry::new(b"a", &[0; 97])).try_insert::<true>(),
        Err(ledger::Failure::Capacity {
            required: 130,
            limit: 128
        })
    );
    let mut query = draft.query(Entry::new(b"a", b"bc"));
    assert_eq!(
        query.try_insert::<true>(),
        Err(ledger::Failure::Bytes {
            required: 3,
            limit: 2
        })
    );
    assert_eq!(query.exact_index(), None);
    draft
        .query(Entry::new(b"a", b"b"))
        .try_insert::<true>()
        .expect("fits journal");
    draft.finish().apply();
    assert_eq!(table.entry_count(), 1);
    let field = table.field(0).expect("committed field");
    assert!(field.value().is_equal(b"b"));
}

fn verdicts<M: mode::Kind>(table: &Table<M>, expected: &[Validation]) {
    for (index, &verdict) in expected.iter().enumerate() {
        let field = table.field(index).expect("entry");
        assert_eq!(field.valued().validation(), verdict);
    }
}

#[test]
fn preserves_validation() {
    let mut table = Table::try_direct(128).expect("table");
    let mut pending = Storage::try_new(128, 2).expect("journal");
    table.insert(&mut pending, NAME, INVALID).expect("insert");
    verdicts(&table, &[Malformed]);

    let mut draft = delta::Draft::new(&mut table, &mut pending);
    for bytes in [VALID, INVALID] {
        draft
            .query(Entry::new(NAME, bytes))
            .try_insert::<true>()
            .expect("stage");
    }
    draft.finish().apply();
    verdicts(&table, &[Malformed, Valid]);
}

#[test]
fn revalidates_retained() -> Result<(), &'static str> {
    let ready = stages::Ready::new(Table::try_staged(128).expect("table"));
    let stages::Begin::Name(mut name) = ready.begin() else {
        return Err("table must admit an insertion name");
    };
    assert!(name.push(NAME).is_ok());
    let mut value = name.finish().ok().expect("value");
    value.push(INVALID).expect("malformed");
    assert_eq!(value.validation(), Malformed);
    assert!(value.truncate(NAME.len() + VALID.len()).is_ok());
    assert_eq!(value.validation(), Valid);
    for (bytes, expected) in [(SPACE, Malformed), (VALID, Valid)] {
        value.push(bytes).expect("extend");
        assert_eq!(value.validation(), expected);
    }
    let mut ready = value.commit();
    verdicts(&ready, &[Valid]);
    assert!(ready.edit().duplicate(0).is_ok());
    verdicts(&ready, &[Valid]);
    Ok(())
}

#[test]
fn validates_copied_name() {
    let mut table = Table::try_staged(128).expect("table");
    table.try_insert(NAME, INVALID).expect("dynamic entry");
    assert!(table.edit().duplicate(0).is_ok());
    verdicts(&table, &[Malformed]);
    let name = table.try_begin().expect("name");
    let mut value = name.copy(0).ok().expect("copy");
    assert!(value.push(VALID).is_ok());
    value.commit();
    verdicts(&table, &[Valid]);
}

#[test]
fn preserves_name_classes() {
    let mut table = Table::try_staged(128).expect("table");
    for head in [
        head::Name::Invalid,
        head::Name::Method,
        head::Name::Scheme,
        head::Name::Path,
        head::Name::Status,
        head::Name::Authority,
        head::Name::Protocol,
        head::Name::Host,
        head::Name::Connection,
        head::Name::ContentLength,
        head::Name::TransferEncoding,
        head::Name::Expect,
        head::Name::AcceptEncoding,
        head::Name::Te,
        head::Name::KeepAlive,
        head::Name::ProxyConnection,
        head::Name::Upgrade,
        head::Name::Regular,
    ] {
        let proof = block::Name::from_head(head);
        let wire = if proof == block::Name::REGULAR {
            NAME
        } else {
            head.wire()
        };
        let proof = block::Name::classify(wire);
        for bytes in [VALID, INVALID] {
            table.try_insert(wire, bytes).expect("dynamic entry");
            let field = table.field(0).expect("entry");
            assert!(field.name().proof() == proof);
            let expected = if bytes == INVALID || proof.is_forbidden() {
                Malformed
            } else {
                Valid
            };
            assert_eq!(field.valued().validation(), expected);
        }
    }
}

#[test]
fn rollback_keeps_name_scan() {
    let mut table = Table::try_staged(128).expect("table");
    let mut name = table.try_begin().expect("name");
    name.push(b"con").expect("prefix");
    let mut writer = name.writer();
    writer.write_slice(b"-other").expect("discarded bytes");
    writer.rollback();
    name.push(b"nection").expect("suffix");
    name.finish().ok().expect("value").commit();
    let field = table.field(0).expect("entry");
    assert!(field.name().span().is_equal(b"connection"));
    assert_eq!(field.valued().validation(), Malformed);
}
