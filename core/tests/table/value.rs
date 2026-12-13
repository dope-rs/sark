use dope_test::alloc::Tracker;
use o3::{alloc, buffer::write::Sink};
use sark_core::http::field::metadata::block::{
    Validation::{Malformed, Valid},
    Value, Valued,
    buffer::Buffer,
};

#[test]
fn final_fragment_validates() {
    for (prefix, rollback, suffix, before, after) in [
        (b"text".as_slice(), Some(b"\r\n"), b"\n", Valid, Malformed),
        (b"a ", None, b"b", Malformed, Valid),
    ] {
        let mut buffer = Buffer::<Value>::new();
        buffer
            .writer(usize::MAX)
            .write_slice(prefix)
            .expect("value prefix");
        if let Some(bytes) = rollback {
            let mut writer = buffer.writer(usize::MAX);
            writer.write_slice(bytes).expect("retained malformed bytes");
            writer.rollback();
            assert!(Valued::from(&buffer).span().is_equal(prefix));
        }
        assert_eq!(Valued::from(&buffer).validation(), before);
        buffer
            .writer(usize::MAX)
            .write_slice(suffix)
            .expect("value suffix");
        assert_eq!(Valued::from(&buffer).validation(), after);
    }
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
    assert_eq!(Valued::from(&buffer).validation(), Malformed);
    {
        let mut writer = buffer.writer(usize::MAX);
        let refusal = Tracker::refuse(0);
        let result = writer.write_slices([b"long-", b"value"]);
        drop(refusal);
        assert_eq!(result, Err(alloc::Error::Exhausted));
        assert!(writer.is_retained());
    }
    let value = Valued::from(&buffer);
    assert!(value.span().is_equal(b"\rx"));
    assert_eq!(value.validation(), Malformed);
    buffer
        .writer(usize::MAX)
        .write_slice(b"y")
        .expect("resume append");
    let value = Valued::from(&buffer);
    assert!(value.span().is_equal(b"\rxy"));
    assert_eq!(value.validation(), Malformed);
}
