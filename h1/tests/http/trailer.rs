use o3::{
    base::cell::region,
    buffer::{resident, storage::Owned},
};
use sark_h1::http::{chunk, codec::decode::chunks};

#[test]
fn growth_keeps_admission() {
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain.try_budget(16, seed).expect("budget").any();
        let decoder = chunks::Decoder::with_limit(0);
        let pending = decoder
            .decode(b"0\r\nX: a")
            .expect("chunk prefix")
            .into_trailer()
            .ok()
            .expect("partial trailer");
        assert_eq!(pending.consumed().get(), 7);
        let state = pending
            .try_store(Owned::try_allocate(budget, 4).expect("owner"))
            .ok()
            .expect("store");
        let (plan, consumed) = state
            .prepare(b"\r\n\r\nNEXT")
            .ok()
            .expect("admitted suffix")
            .break_value()
            .expect("complete trailer");
        let (mut plan, error) = plan.try_append().err().expect("capacity").into_parts();
        let (required, room) = error.into_parts();
        assert_eq!((required.get(), room), (4, 0));
        assert_eq!(plan.prefix_len(), 4);
        plan.try_grow(Owned::try_allocate(budget, 8).expect("larger owner"))
            .expect("same prefix");
        let plan = plan.try_append().ok().expect("capacity").cancel();
        assert_eq!(plan.prefix_len(), 4);
        let owner = plan.try_append().ok().expect("retained admission").commit();
        assert_eq!(consumed.get(), 4);
        assert_eq!(owner.as_ref(), b"X: a\r\n");
    });
}

#[test]
fn split_forbidden_name() {
    let mut domain = resident::Domain::new();
    region::Seed::scope(&mut domain, |seed, domain| {
        let budget = domain.try_budget(32, seed).expect("budget").any();
        let pending = chunks::Decoder::with_limit(0)
            .decode(b"0\r\nContent-Len")
            .expect("chunk prefix")
            .into_trailer()
            .ok()
            .expect("partial name");
        let state = pending
            .try_store(Owned::try_allocate(budget, 32).expect("owner"))
            .ok()
            .expect("store");
        let (plan, consumed) = state
            .prepare(b"gth")
            .ok()
            .expect("admitted prefix")
            .continue_value()
            .expect("partial trailer");
        assert_eq!(consumed.map(usize::from), Some(3));
        let state = plan.try_append().ok().expect("capacity").commit();
        let (state, error) = state
            .prepare(b": 1\r\n\r\n")
            .err()
            .expect("forbidden")
            .into_parts();
        assert!(matches!(error, chunk::Error::Forbidden { .. }));
        assert_eq!(state.prefix_len(), 14);
        let error = state.prepare(&[b'x'; 16_384]).err().expect("trailer limit");
        assert!(matches!(
            error.discard(),
            chunk::Error::Limit {
                axis: chunk::Axis::Trailer,
                actual: 16_385,
                maximum: 16_384,
            }
        ));
    });
}
