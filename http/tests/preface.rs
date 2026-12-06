use sark_http::preface::{CLIENT, Prefix, Read};

#[test]
fn retains_prefix() {
    for split in 0..CLIENT.len() {
        let (count, Read::Pending(prefix)) =
            Prefix::default().read([&CLIENT[..split]]).expect("prefix")
        else {
            panic!("incomplete prefix");
        };
        assert_eq!(count, split);
        assert_eq!(prefix.as_ref(), &CLIENT[..split]);
        let mut suffix = CLIENT[split..].to_vec();
        suffix.push(0);
        let (count, Read::Complete(_)) = prefix.read([suffix.as_slice()]).expect("complete") else {
            panic!("complete preface");
        };
        assert_eq!(
            count,
            suffix.len() - 1,
            "next protocol input stays unconsumed"
        );
    }
}

#[test]
fn retains_mismatch() {
    let (_, Read::Pending(prefix)) = Prefix::default().read([b"P".as_slice()]).expect("prefix")
    else {
        panic!("partial preface");
    };
    let (prefix, offset, expected, actual) = prefix
        .read([b"RX".as_slice()])
        .expect_err("mismatch")
        .into_parts();
    assert_eq!(
        prefix.as_ref(),
        b"P",
        "the current input remains with its caller"
    );
    assert_eq!((offset, expected, actual), (2, b'I', b'X'));
}
