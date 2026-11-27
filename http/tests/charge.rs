use dope_test::alloc::Tracker;
use o3::buffer::{Residency as _, hold, resident, segments::Source, storage};
use sark_http::{
    owner::handoff,
    payload::response::Body as _,
    request::body,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn charges_retained() {
    let result = storage::Shared::try_copy(b"abc");
    let first = result.expect("the retained fixture must allocate");
    let first = resident::Shared::from(first);
    let resident = first.resident();
    let pointer = first.as_slice().as_ptr();
    let result = first.try_clone();
    let second = result.expect("the second edge must retain the same backing");
    let borrowed = resident::Shared::from(b"tail".as_slice());
    let tail = borrowed.as_slice().as_ptr();
    let mut owner = Source::from(first);
    for part in [second, borrowed] {
        let result = owner.try_append(Source::from(part));
        result.expect("the mixed body must preserve every segment");
    }
    let expected = hold::Charge {
        logical_bytes: 6,
        resident_bytes: 2 * resident,
        owners: 2,
    };
    let (charge, activity) = Tracker::measure(|| {
        let request = body::Ref::from(&owner);
        let slot = handoff::Slot::new(request);
        let selected = request.try_resolve(&slot)
            .expect("the complete body must select its original owner");
        assert!(matches!(selected, handoff::Selection::Body(_)));
        body::Retained::Segments(&owner).charge()
    });
    assert_eq!(activity, [0; 4]);
    assert!(charge == expected);
    assert_eq!(owner.len(), 10);
    assert_eq!(owner.count().into_raw(), 3);
    assert!(owner.segments().map(|part| part.as_ptr()).eq([pointer, pointer, tail]));
    assert!(owner.segments().eq([b"abc".as_slice(), b"abc", b"tail"]));
}
