use crate::common::field::Text;
use dope_test::alloc::Tracker;
use o3::base::time;
use sark_core::http::{
    field::{Entry, date::Stamp},
    payload::response::status::Source,
};
use sark_h3::qpack::encoder::Encoder;
use std::marker::PhantomData;

#[test]
fn one_grant() {
    let mut encoder = Encoder::new();
    let epoch = Stamp::from_unix(time::Unix::ZERO).expect("epoch");
    let dated = b"\xd9\xf5\x56\x1dThu, 01 Jan 1970 00:00:00 GMT";
    for (stamp, bytes) in [(Some(epoch), dated.as_slice()), (None, &dated[..2])] {
        let (_, fields) = <()>::fields((), PhantomData::<Text>, stamp);
        let (result, usage) = Tracker::usage(|| encoder.encode_for(0, fields));
        assert_eq!(result.expect("response").lines(), bytes);
        assert_eq!(usage, (1, bytes.len()));
    }
}

#[test]
fn skips_static_journal() {
    let encoder = Tracker::no_alloc(Encoder::new);
    for mut encoder in [
        encoder,
        Encoder::try_bounded(0, 1).expect("bounded encoder"),
    ] {
        let mut output = Vec::with_capacity(2);
        let (result, allocs) =
            Tracker::usage(|| encoder.encode(0, [] as [Entry<'_>; 0], &mut output));
        result.expect("static section");
        assert_eq!(allocs, (0, 0));
        assert_eq!(output, [0, 0]);
    }
}
