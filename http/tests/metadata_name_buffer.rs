use std::mem;

use o3::buffer::write::Sink;
use sark_http::field::metadata::{
    block::{Name, Named, Scan, buffer::Buffer},
    map::record::Span,
};

#[test]
fn rollback_retains_owner() {
    let mut first = Buffer::<Scan>::new();
    let mut second = Buffer::<Scan>::new();
    first.writer(usize::MAX).write_slice(b"ho").expect("name prefix");
    second.writer(usize::MAX).write_slice(b"te").expect("name prefix");
    let mut left = first.writer(usize::MAX);
    let mut right = second.writer(usize::MAX);
    left.write_slice(b"st").expect("name suffix");
    right.write_slice(b"x").expect("name suffix");
    mem::swap(&mut left, &mut right);
    left.rollback();
    right.rollback();
    assert_eq!(first.as_slice(), b"ho");
    assert_eq!(Named::from(&second).proof(), Name::classify(b"te"));
    first.writer(usize::MAX).write_slice(b"st").expect("name suffix");
    assert_eq!(Named::from(&first).proof(), Name::classify(b"host"));
}

#[test]
fn bounded_retains_proof() {
    let mut buffer = Buffer::<Scan>::new();
    buffer
        .copy_from(Named::from(Span::new(b"h", b"o")))
        .expect("cached name");
    let mut writer = buffer.writer(2);
    writer
        .write_slice(b"x")
        .expect("count over the retention limit");
    assert!(!writer.is_retained());
    writer.rollback();
    assert_eq!(Named::from(&buffer).proof(), Name::classify(b"ho"));
    buffer
        .writer(usize::MAX)
        .write_slices([b"s", b"t"])
        .expect("extend cached name");
    assert_eq!(buffer.as_slice(), b"host");
    assert_eq!(Named::from(&buffer).proof(), Name::classify(b"host"));
}
