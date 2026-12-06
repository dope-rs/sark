pub mod common;

use std::num::NonZero;

use common::field::{
    blocks::Decode as _,
    indexing::{self, Invalid as _},
};
use dope_test::alloc::Tracker;
use o3::buffer::{pool, write::Sink as _};
use sark_http::{
    field::{
        self, Source as _,
        metadata::{
            map::{
                self,
                record::{Entry, Span},
            },
            packed::{
                self,
                prefix::{self, Prefix},
            },
            section::storage,
        },
        storage::Lower,
    },
    payload::response::headers::Error,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn generated_is_atomic() -> Result<(), map::Error> {
    let mut fields = map::Fields::new();
    fields.push(b"x-stable", b"retained")?;
    let stable = fields.as_bytes().to_vec();

    for written in 0..=1 {
        let mut writer = fields.try_entry(b"x-generated", 4, field::Indexing::Allowed)?;
        writer
            .write_slice(&b"short"[..written])
            .map_err(map::Error::Write)?;
        assert_eq!(
            writer
                .write_slice(&b"short"[written..])
                .map_err(|error| error.into_parts()),
            Err((
                NonZero::new(5 - written).expect("nonempty write"),
                4 - written
            )),
        );
        assert_eq!(fields.as_bytes(), stable);
    }

    let mut writer = fields.try_entry(b"x-generated", 6, field::Indexing::Allowed)?;
    writer.write_slice(b"short").map_err(map::Error::Write)?;
    assert_eq!(
        writer.commit(),
        Err(map::Error::ValueLengthMismatch {
            expected: 6,
            actual: 5
        }),
    );
    assert_eq!(fields.as_bytes(), stable);

    let mut writer = fields.try_entry(b"x-generated", 5, field::Indexing::Allowed)?;
    assert_eq!(
        writer
            .write_slice(b"longer")
            .map_err(|error| error.into_parts()),
        Err((NonZero::new(6).expect("nonempty"), 5)),
    );
    writer.write_slice(b"exact").map_err(map::Error::Write)?;
    writer.commit()?;
    assert_eq!(fields.get(b"x-generated"), Some(b"exact".as_slice()));
    Ok(())
}

#[test]
fn nested_keep_owners() -> Result<(), map::Error> {
    let mut first = map::Fields::new();
    first.push(b"x-stable", b"retained")?;
    let mut second = map::Fields::new();
    let mut left = first.try_entry(b"a", 1, field::Indexing::Allowed)?;
    let mut right = second.try_entry(b"other", 2, field::Indexing::Allowed)?;
    left.write_slice(b"A").map_err(map::Error::Write)?;
    right.write_slice(b"BC").map_err(map::Error::Write)?;
    right.commit()?;
    left.commit()?;
    assert!(
        first
            .iter()
            .eq([Entry::new(b"x-stable", b"retained"), Entry::new(b"a", b"A"),])
    );
    assert!(second.iter().eq([Entry::new(b"other", b"BC")]));
    Ok(())
}

#[test]
fn owners_share_format() {
    let source = [
        Entry::new(b"x-request-id", b"42"),
        Entry::new(b"trace-bin", &[0, 1, 2, 255]),
    ];
    let mut built = map::Fields::new();
    for field in source {
        (built.push(field.name, field.value))
            .as_ref()
            .expect("test operation must succeed");
    }
    let decoded = packed::Decoded::try_decode(&source).expect("metadata fixture");

    assert_eq!(built.as_bytes(), decoded.as_bytes());
    assert!(decoded.iter().collect::<Vec<_>>() == source);
    assert!(decoded == packed::Decoded::try_decode(&source).expect("same fields"));
    for (field, range) in decoded.ranges() {
        assert!(core::ptr::eq(field.value, &decoded.as_bytes()[range]));
    }
}

#[test]
fn span_projections() {
    let bytes = indexing::FIELDS[0].name;
    for split in 0..=bytes.len() {
        let span = Span::new(&bytes[..split], &bytes[split..]);
        for start in 0..=bytes.len() + 1 {
            for end in 0..=bytes.len() + 1 {
                let expected = bytes.get(start..end);
                let actual = span.slice(start..end);
                assert_eq!(
                    actual.map(|value| value.iter().copied().collect::<Vec<_>>()),
                    expected.map(<[u8]>::to_vec)
                );
                if let Some(value) = expected {
                    assert_eq!(span.is_equal(value), bytes == value);
                    assert_eq!(span.starts_with(value), bytes.starts_with(value));
                    assert_eq!(span.ends_with(value), bytes.ends_with(value));
                }
            }
        }
        assert!(span.slice(0..usize::MAX).is_none());
        assert!(span.slice(usize::MAX..usize::MAX).is_none());
    }
}

#[test]
fn rejects_unknown_indexing() {
    let raw = pool::Span::try_invalid(NonZero::new(Prefix::LEN).expect("nonempty packed prefix"))
        .expect("metadata fixture");
    assert!(matches!(
        packed::Decoded::try_from(raw),
        Err(storage::Fault::Packed {
            offset: 0,
            cause: prefix::Error::Indexing { value: 2 },
        })
    ));
    let tagged = pool::Span::try_invalid(
        NonZero::new(storage::Tag::PREFIX_LEN).expect("nonempty tagged prefix"),
    )
    .expect("metadata fixture");
    assert!(matches!(
        storage::Finished::<storage::Fields>::try_from(tagged),
        Err(storage::Fault::Indexing {
            offset: 0,
            value: 2
        })
    ));
}

#[test]
fn retains_never_index() {
    let [entry, encoded] = indexing::FIELDS;
    let mut fields = map::Fields::new();
    fields.push_entry(entry).expect("entry");
    let mut writer = fields
        .try_entry(encoded.name, encoded.value.len(), encoded.indexing)
        .expect("value capacity");
    writer.write_slice(encoded.value).expect("encoded value");
    writer.commit().expect("complete value");
    let entries = fields.iter().collect::<Vec<_>>();
    let decoded = packed::Decoded::try_decode(&entries).expect("metadata fixture");
    let owned = decoded.try_to_owned().expect("owned metadata fixture");
    let entries = owned
        .iter()
        .map(|owned| {
            let entry = owned.as_ref();
            field::Entry::new(
                Lower::try_header(entry.name).expect("field name"),
                field::Value::try_bytes(entry.value).expect("field value"),
            )
            .with_index(entry.indexing)
        })
        .collect::<Vec<_>>();
    let mut output = map::Fields::new();
    let mut store = indexing::Store {
        fields: &mut output,
    };
    entries.emit(&mut store).expect("stored fields");
    assert!(output.iter().eq(indexing::FIELDS));
}

#[test]
fn failed_copy_keeps_source() {
    let decoded = packed::Decoded::try_decode(&indexing::FIELDS).expect("packed fields");
    for allowed in [1, 4] {
        let (result, usage) =
            Tracker::activity(|| Tracker::fail_after(allowed, || decoded.try_to_owned()));
        assert!(matches!(result, Err(o3::alloc::Error::Exhausted)));
        assert_eq!(usage.allocations, allowed);
        assert_eq!(usage.deallocations, allowed);
        assert_eq!(usage.allocated_bytes, usage.deallocated_bytes);
        assert!(usage.allocated_bytes >= std::mem::size_of::<map::Owned>());
        assert!(decoded.iter().eq(indexing::FIELDS));
    }
}

#[test]
fn group_admission() {
    for (result, error) in indexing::MISMATCHES {
        assert_eq!(result, Err(error));
    }
    assert_eq!(Lower::try_header(b"date"), Err(Error::Managed));
    assert_eq!(
        Lower::try_header(b":status"),
        Err(Error::Syntax(field::Error::InvalidByte {
            index: 0,
            byte: b':',
        }))
    );
}

#[test]
fn group_keeps_indexing() {
    let mut output = map::Fields::new();
    let mut store = indexing::Store {
        fields: &mut output,
    };
    indexing::EMPTY
        .emit(&mut store)
        .expect("stored group fields");
    indexing::GROUP
        .emit(&mut store)
        .expect("stored group fields");
    assert!(output.iter().eq(indexing::FIELDS));
}
