use dope_test::alloc::Tracker;
use o3::{alloc, buffer::write::Sink};
use sark_http::field::metadata::block::{Validation, Value, Valued, buffer::Buffer};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rollback_restores_proof() {
    let mut buffer = Buffer::<Value>::new();
    buffer
        .writer(usize::MAX)
        .write_slice(b"text")
        .expect("value prefix");
    let mut writer = buffer.writer(usize::MAX);
    writer
        .write_slice(b"\r\n")
        .expect("retained malformed bytes");
    writer.rollback();
    assert_eq!(buffer.as_slice(), b"text");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Valid);
    buffer
        .writer(usize::MAX)
        .write_slice(b"\n")
        .expect("retained malformed bytes");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Malformed);
}

#[test]
fn final_fragment_validates() {
    let mut buffer = Buffer::<Value>::new();
    buffer
        .writer(usize::MAX)
        .write_slice(b"a ")
        .expect("value prefix");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Malformed);
    buffer
        .writer(usize::MAX)
        .write_slice(b"b")
        .expect("value suffix");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Valid);
}

#[test]
fn append_failure() {
    let mut buffer = Buffer::<Value>::new();
    buffer
        .writer(usize::MAX)
        .write_slices([b"\r", b"x"])
        .expect("malformed value");
    buffer
        .writer(usize::MAX)
        .write_slices([])
        .expect("empty append");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Malformed);
    {
        let mut writer = buffer.writer(usize::MAX);
        assert_eq!(
            Tracker::fail_after(0, || writer.write_slices([b"long-", b"value"])),
            Err(alloc::Error::Exhausted)
        );
        assert!(writer.is_retained());
    }
    assert_eq!(buffer.as_slice(), b"\rx");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Malformed);
    buffer
        .writer(usize::MAX)
        .write_slice(b"y")
        .expect("resume append");
    assert_eq!(buffer.as_slice(), b"\rxy");
    assert_eq!(Valued::from(&buffer).validation(), Validation::Malformed);
}
