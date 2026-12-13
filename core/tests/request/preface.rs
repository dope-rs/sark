use sark_core::http::preface::{CLIENT, Prefix, Read};

#[test]
fn retains_prefix() -> Result<(), Read> {
    let mut wire = [0; CLIENT.len() + 1];
    wire[..CLIENT.len()].copy_from_slice(CLIENT);
    for split in 0..CLIENT.len() {
        let (count, read) = Prefix::default().read([&wire[..split]]).expect("prefix");
        let Read::Pending(prefix) = read else {
            return Err(read);
        };
        assert_eq!(count, split);
        assert_eq!(prefix.as_ref(), &CLIENT[..split]);
        assert!(matches!(
            prefix.read([&wire[split..]]),
            Ok((count, Read::Complete(_))) if count == CLIENT.len() - split
        ));
    }
    Ok(())
}

#[test]
fn retains_mismatch() -> Result<(), Read> {
    let (_, read) = Prefix::default().read([b"P".as_slice()]).expect("prefix");
    let Read::Pending(prefix) = read else {
        return Err(read);
    };
    let failure = match prefix.read([b"RX".as_slice()]) {
        Ok((_, read)) => return Err(read),
        Err(error) => error,
    };
    let (mut prefix, offset, expected, actual) = failure.into_parts();
    assert_eq!(
        prefix.take().expect("matched prefix").as_ref(),
        b"P",
        "the current input remains with its caller"
    );
    assert!(prefix.take().is_none());
    assert_eq!((offset, expected, actual), (2, b'I', b'X'));
    Ok(())
}
