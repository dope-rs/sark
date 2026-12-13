use std::ptr;

use dope_test::alloc::Tracker;
use o3::buffer::{pool, write::Sink as _};
use sark_core::request::binding::Head;
use sark_http::{
    field::metadata::{map::record::Entry, packed, packed::prefix::Prefix, section::storage},
    request::{Form, Layout, Target, span::Span},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn borrows_owner() {
    let entries = [
        Entry::new(b":path", b"/items"),
        Entry::new(b":authority", b"example.test"),
    ];
    let capacity = entries
        .iter()
        .map(|entry| Prefix::LEN + entry.name.len() + entry.value.len())
        .sum();
    let lease = pool::Span::try_new(capacity).expect("packed owner");
    let mut writer = storage::Writer::<packed::Decoded>::try_new(lease).expect("prefix");
    for entry in entries {
        let mut field = writer.try_field().expect("record");
        field
            .write_slices([entry.name, entry.value])
            .expect("packed fields");
        field
            .finish(entry.name.len(), entry.indexing)
            .expect("complete field");
    }
    let source = <packed::Decoded as storage::Block>::from(writer.finish());
    let mut ranges = source.ranges();
    let path = Span::from_range(ranges.next().expect("path range").1).expect("path span");
    let peer = Span::from_range(ranges.next().expect("peer range").1).expect("peer span");
    let start = path.start();
    let target = Target::from_span(Form::Path, path).expect("path target");
    let layout = Layout::new(target, Some(peer), Some(path));
    let head = Head::<_>::bind(source, layout).expect("retained head");
    let head: Head<packed::Decoded<storage::Bytes>> = head.into();

    let ((path, peer, mut fields), activity) = Tracker::measure(|| {
        assert!(head.form() == Form::Path);
        (head.path(), head.authority(), head.owner().iter())
    });
    assert_eq!(activity, [0; 4]);
    assert_eq!(path, b"/items");
    assert!(ptr::eq(path.as_ptr(), head.as_ref()[start..].as_ptr()));
    assert_eq!(peer, Some(b"example.test".as_slice()));
    for entry in entries {
        assert_eq!(
            fields.next(),
            Some(pool::packed::Record {
                name: entry.name,
                value: entry.value,
                flag: false,
                tag: false,
            })
        );
    }
    assert!(fields.next().is_none());
}
