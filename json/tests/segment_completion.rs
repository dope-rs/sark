use std::{convert::Infallible, num::NonZero, ops::ControlFlow, task::Poll};
pub mod common;

use common::{Bytes as _, decode::Strings, members::OwnedItem, schema::Sequence, segment};
use dope_test::alloc::Tracker;
use o3::{
    base::cell::region::Seed,
    buffer::{resident, segments::raw::Data},
};
use sark_json::{
    Error, parsing,
    segment::{Decode, Decoder, PushError},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn scalar_release_budget() {
    let owners = segment::SCALARS.segments().map(|s| s.expect("input owner"));
    let mut decoder = Decoder::<segment::Scalars>::new(owners).expect("decoder");
    let mut released = 0;
    let mut ending = 0;
    let value = loop {
        if released == segment::SCALARS.len() {
            ending += 1;
        }
        let (progress, activity) =
            Tracker::activity(|| decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())));
        released += decoder.take_bytes();
        assert!(activity.deallocations <= 2, "{activity:?}");

        if let Poll::Ready(result) = progress {
            let ControlFlow::Break(((), value)) = result.expect("scalar decode");
            break value;
        }
    };
    assert!(ending >= segment::SCALARS.len() + 2 * 8);
    assert_eq!(value.a.as_slice(), b"[1]");
    assert_eq!(value.h.as_slice(), b"[1]");
}

#[test]
fn drops_partial_object() {
    let measure = Tracker::begin();
    let mut decoder =
        br#"{"name":"held","tags":["one"]}"#.try_split::<OwnedItem>(br#"{"name":"held""#.len()).expect("split");
    assert!(
        decoder
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
            .is_pending()
    );
    drop(decoder);
    let activity = measure.finish();
    assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
}

fn complete<T: Decode>(input: &[u8]) -> T {
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let resident = domain
            .try_budget(input.len(), seed)
            .expect("resident budget")
            .any();
        let owners = input.scoped(resident).map(|s| s.expect("owner"));
        let mut decoder = Decoder::<T>::new(owners).expect("sequence decoder");
        loop {
            let before = resident.resident();
            let progress = decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()));
            assert!(before - resident.resident() <= 1);
            if let Poll::Ready(result) = progress {
                let ControlFlow::Break(((), value)) = result.expect("sequence decode");
                assert_eq!(resident.resident(), 0);
                return value;
            }
        }
    })
}

#[test]
fn compound_release_budget() {
    assert_eq!(
        complete::<Sequence>(segment::COMPOUND).values,
        segment::VALUES
    );
    assert_eq!(
        complete::<Strings>(segment::COMPOUND).values,
        segment::VALUES
    );
    let value = complete::<segment::Rows>(segment::NESTED);
    assert!(value.rows.iter().map(|row| row.value).eq([1, 2]));
}

fn failed_bytes<T: Decode>(input: &[u8], missing: Option<&str>) -> usize {
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let resident = domain
            .try_budget(input.len(), seed)
            .expect("resident budget")
            .any();
        let measure = Tracker::begin();
        let owners = input.scoped(resident).map(|s| s.expect("owner"));
        let mut decoder = Decoder::<T>::new(owners).expect("decoder");
        let mut released = 0;
        let result = loop {
            let before = resident.resident();
            let (progress, activity) =
                Tracker::activity(|| decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())));
            assert!(before - resident.resident() <= 1);
            assert!(activity.deallocations <= 3, "{activity:?}");
            let chunks = decoder.take_chunks().into_raw() as usize;
            assert!(chunks <= 1);
            assert_eq!(decoder.take_bytes(), chunks);
            released += chunks;
            assert!(released <= input.len());
            if let Poll::Ready(result) = progress {
                break result;
            }
        };
        match result {
            Err(parsing::Error::Parse(Error::Invalid)) => assert!(missing.is_none()),
            Err(parsing::Error::Missing(name)) => assert_eq!(missing, Some(name)),
            _ => panic!("unexpected sequence result"),
        }
        assert_eq!(resident.resident(), 0);
        assert_eq!(decoder.take_bytes(), 0);
        assert_eq!(decoder.take_chunks().into_raw(), 0);
        drop(decoder);
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
        released
    })
}

#[test]
fn decode_error_budget() {
    for bytes in [segment::INVALID_FIRST, segment::INVALID_AFTER_VALUE] {
        assert_eq!(failed_bytes::<segment::Number>(bytes, None), bytes.len());
    }
    failed_bytes::<Sequence>(segment::INVALID_MATERIALIZE, None);
    failed_bytes::<Strings>(segment::INVALID_FRAMES, None);
    failed_bytes::<segment::RawRows>(segment::INVALID_NESTED, Some("values"));
}

#[test]
fn returns_rejected_owner() {
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let resident = domain
            .try_budget(segment::INVALID_FIRST.len() + segment::COPIED.len(), seed)
            .expect("resident budget")
            .any();
        let measure = Tracker::begin();
        let mut owners = segment::INVALID_FIRST
            .scoped(resident)
            .map(|s| s.expect("owner"))
            .peekable();
        let held = owners
            .peek()
            .expect("first")
            .try_clone()
            .expect("retained input owner");
        let mut decoder = Decoder::<segment::Number, (), Infallible, ()>::open(());
        for owner in owners {
            assert!(decoder.try_push(Data::<(), Infallible>::new(owner)).is_ok());
        }
        assert!(matches!(
            decoder.poll(NonZero::<usize>::MIN, ControlFlow::Continue(())),
            Poll::Pending
        ));
        assert_eq!(resident.resident(), segment::INVALID_FIRST.len());
        assert_eq!(decoder.take_bytes(), 0);
        assert_eq!(decoder.take_chunks().into_raw(), 0);
        let foreign = resident::Exact::try_slices(resident, [segment::COPIED])
            .expect("foreign owner")
            .into_shared();
        let pointer = foreign.as_ref().as_ptr();
        let Err(rejected) = decoder.try_push(Data::<(), Infallible>::new(foreign)) else {
            panic!("a failed scan rejects subsequent input");
        };
        let (foreign, error) = rejected.into_parts();
        assert!(matches!(error, PushError::Complete));
        let foreign = foreign.expect("the failed scan must return the new owner");
        assert_eq!(foreign.front().as_inner().as_ptr(), pointer);
        let result = loop {
            if let Poll::Ready(result) =
                decoder.poll(NonZero::<usize>::MIN, ControlFlow::Continue(()))
            {
                break result;
            }
        };
        assert!(matches!(result, Err(parsing::Error::Parse(Error::Invalid))));
        assert_eq!(decoder.take_bytes(), segment::INVALID_FIRST.len());
        assert_eq!(
            decoder.take_chunks().into_raw() as usize,
            segment::INVALID_FIRST.len()
        );
        drop(decoder);
        assert_eq!(resident.resident(), segment::COPIED.len() + 1);
        assert_eq!(held.as_ref(), &segment::INVALID_FIRST[..1]);
        assert_eq!(foreign.contiguous(), Some(segment::COPIED));
        drop(held);
        assert_eq!(resident.resident(), segment::COPIED.len());
        drop(foreign);
        assert_eq!(resident.resident(), 0);
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
    });
}

#[test]
fn drops_failed_scan() {
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let resident = domain
            .try_budget(segment::INVALID_FIRST.len(), seed)
            .expect("resident budget")
            .any();
        let measure = Tracker::begin();
        let owners = segment::INVALID_FIRST
            .scoped(resident)
            .map(|s| s.expect("owner"));
        let mut decoder = Decoder::<segment::Number>::new(owners).expect("decoder");
        let mut released = 0;
        while released == 0 {
            assert!(matches!(
                decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())),
                Poll::Pending
            ));
            let chunks = decoder.take_chunks().into_raw() as usize;
            assert_eq!(decoder.take_bytes(), chunks);
            released += chunks;
        }
        assert!(released < segment::INVALID_FIRST.len());
        assert_eq!(resident.resident(), segment::INVALID_FIRST.len() - released);
        drop(decoder);
        assert_eq!(resident.resident(), 0);
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
    });
}

fn cancel<T: Decode>(input: &[u8], resident: resident::Budget<'_>) {
    let owners = input.scoped(resident).map(|s| s.expect("owner"));
    let mut decoder = Decoder::<T>::new(owners).expect("sequence decoder");
    assert!(
        decoder
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
            .is_pending()
    );
    let held = resident.resident();
    assert!(held > 1);
    assert!(decoder.release(&mut 0).is_pending());
    let mut left = 1;
    assert!(decoder.release(&mut left).is_pending());
    assert_eq!(left, 0);
    assert_eq!(resident.resident(), held);
    drained(&mut decoder, resident, 3 * input.len());
}

fn drained<'d, T: Decode>(
    decoder: &mut Decoder<'d, T>,
    resident: resident::Budget<'d>,
    turns: usize,
) {
    for _ in 0..turns {
        let before = resident.resident();
        assert!(
            decoder
                .poll(NonZero::<usize>::MIN, ControlFlow::Break(()))
                .is_pending()
        );
        assert!(before - resident.resident() <= 1);
    }
    assert_eq!(resident.resident(), 0);
    assert!(decoder.release(&mut 0).is_ready());
}

#[test]
fn release_is_final() {
    let mut domain = resident::Domain::new();
    Seed::scope(&mut domain, |seed, domain| {
        let resident = domain
            .try_budget(
                segment::NESTED.len().max(segment::INVALID_FIRST.len()),
                seed,
            )
            .expect("resident budget")
            .any();

        cancel::<Strings>(segment::COMPOUND, resident);
        cancel::<segment::Rows>(segment::NESTED, resident);

        let owners = segment::INVALID_FIRST
            .scoped(resident)
            .map(|s| s.expect("owner"));
        let mut decoder = Decoder::<segment::Number>::new(owners).expect("decoder");
        assert!(decoder.release(&mut 0).is_pending());
        assert!(decoder.release(&mut 1).is_pending());
        assert!(decoder.release(&mut 1).is_pending());
        assert_eq!(resident.resident(), segment::INVALID_FIRST.len() - 1);
        drained(&mut decoder, resident, segment::INVALID_FIRST.len());
        drop(decoder);

        let owners = segment::PROJECT.scoped(resident).map(|s| s.expect("owner"));
        let mut project = Decoder::<segment::Projected<true>>::new(owners).expect("projection");
        drained(&mut project, resident, 8 * segment::PROJECT.len());
        drop(project);

        let owners = segment::COMPOUND
            .scoped(resident)
            .map(|s| s.expect("owner"));
        let mut sequence = Decoder::<segment::Cancel>::new(owners).expect("materializer");
        drained(&mut sequence, resident, 8 * segment::COMPOUND.len());
    });
}
