use std::ptr;

use dope_test::alloc::Tracker;
use o3::buffer::pool::{self, packed};
use sark_core::request::binding::Head;
use sark_core::{
    http::field::metadata::{packed::Decoded, section::storage::Bytes},
    request::{Form, Layout, Target, span::Span},
};

#[test]
fn borrows_owner() {
    let fields: [(&[u8], &[u8]); 2] = [(b":path", b"/items"), (b":authority", b"example.test")];
    let entries = fields.map(|(name, value)| packed::Record {
        name,
        value,
        flag: false,
        tag: false,
    });
    let capacity = entries
        .iter()
        .map(|entry| packed::LEN + entry.name.len() + entry.value.len())
        .sum();
    let lease = pool::Span::try_new(capacity).expect("packed owner");
    let mut records = packed::Records::<_>::try_new(lease).expect("prefix");
    for entry in entries {
        records
            .try_append([entry.name, b""], [entry.value, b""], entry.flag)
            .expect("complete field")
            .commit();
    }
    let source = Decoded::from_packed(records);
    let mut ranges = source.ranges();
    let path = Span::from_range(ranges.next().expect("path range").1).expect("path span");
    let peer = Span::from_range(ranges.next().expect("peer range").1).expect("peer span");
    let start = path.start();
    let target = Target::from_span(Form::Path, path).expect("path target");
    let layout = Layout::new(target, Some(peer), Some(path));
    let head = Head::<_>::bind(source, layout).expect("retained head");
    let head: Head<Decoded<Bytes>> = head.into();

    let ((path, peer, fields), activity) = Tracker::measure(|| {
        assert!(head.form() == Form::Path);
        (head.path(), head.authority(), head.owner().iter())
    });
    assert_eq!(activity, [0; 4]);
    assert_eq!(path, entries[0].value);
    assert!(ptr::eq(path.as_ptr(), head.as_ref()[start..].as_ptr()));
    assert_eq!(peer, Some(entries[1].value));
    assert!(fields.eq(entries));
}
