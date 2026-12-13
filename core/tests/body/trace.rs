use crate::common::Trace;
use sark_core::body::credit;
use std::mem;

#[test]
fn constructs_by_policy() {
    assert_eq!(mem::size_of_val(&credit::Disabled::new()), 0);
    let mut trace = Trace::default();
    let empty = credit::Amount::default();
    credit::Mutation::Head.record(&mut trace);
    empty.reserved(&mut trace);
    empty.released(&mut trace, credit::Disposition::Discarded);
    credit::Mutation::BuildReady.record(&mut trace);
    assert!(trace.changes == [credit::Mutation::Head, credit::Mutation::BuildReady]);
}
