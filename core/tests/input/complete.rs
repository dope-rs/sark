use crate::common::json::{
    Bytes as _, decode::Strings, members::OwnedItem, schema::Sequence, segment,
};
use dope_test::alloc::Tracker;
use o3::{
    base::cell::region::Seed,
    buffer::{resident, segments::raw::Data},
};
use sark_core::json::{
    Error, parsing,
    segment::{Decode, Decoder, PushError},
};
use std::{convert::Infallible, num::NonZero, ops::ControlFlow, task::Poll};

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

enum Stop<'a> {
    FirstCredit,
    Invalid,
    Missing(&'a str),
}

fn failed_bytes<T: Decode>(input: &[u8], stop: Stop<'_>) -> usize {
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
        let mut held = resident.resident();
        loop {
            let before = held;
            let (progress, activity) =
                Tracker::activity(|| decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())));
            held = resident.resident();
            assert!(before - held <= 1);
            assert!(activity.deallocations <= 3, "{activity:?}");
            let chunks = decoder.take_chunks().into_raw() as usize;
            assert!(chunks <= 1);
            assert_eq!(decoder.take_bytes(), chunks);
            released += chunks;
            assert!(released <= input.len());
            match (&stop, progress) {
                (Stop::FirstCredit, Poll::Pending) if released > 0 => {
                    assert!(released < input.len());
                    assert_eq!(held, input.len() - released);
                    drop(decoder);
                    assert_eq!(resident.resident(), 0);
                    break;
                }
                (_, Poll::Pending) => continue,
                (Stop::Invalid, Poll::Ready(Err(parsing::Error::Parse(Error::Invalid)))) => {}
                (Stop::Missing(expected), Poll::Ready(Err(parsing::Error::Missing(name)))) => {
                    assert_eq!(name, *expected);
                }
                _ => panic!("unexpected sequence result"),
            }
            assert_eq!(held, 0);
            assert_eq!(decoder.take_bytes(), 0);
            assert_eq!(decoder.take_chunks().into_raw(), 0);
            drop(decoder);
            break;
        }
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
        released
    })
}

#[test]
fn decode_error_budget() {
    failed_bytes::<segment::Number>(segment::INVALID_FIRST, Stop::FirstCredit);
    for bytes in [segment::INVALID_FIRST, segment::INVALID_AFTER_VALUE] {
        assert_eq!(
            failed_bytes::<segment::Number>(bytes, Stop::Invalid),
            bytes.len()
        );
    }
    failed_bytes::<Sequence>(segment::INVALID_MATERIALIZE, Stop::Invalid);
    failed_bytes::<Strings>(segment::INVALID_FRAMES, Stop::Invalid);
    failed_bytes::<segment::RawRows>(segment::INVALID_NESTED, Stop::Missing("values"));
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

enum CancelAt {
    BeforePoll,
    AfterPoll,
    Materialization,
}

fn cancel<T: Decode>(input: &[u8], resident: resident::Budget<'_>, at: CancelAt) {
    let owners = input.scoped(resident).map(|s| s.expect("owner"));
    let mut decoder = Decoder::<T>::new(owners).expect("decoder");
    let turns = match at {
        CancelAt::BeforePoll => {
            assert!(decoder.release(&mut 0).is_pending());
            assert!(decoder.release(&mut 1).is_pending());
            assert!(decoder.release(&mut 1).is_pending());
            assert_eq!(resident.resident(), input.len() - 1);
            input.len()
        }
        CancelAt::AfterPoll => {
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
            3 * input.len()
        }
        CancelAt::Materialization => 8 * input.len(),
    };
    let mut held = resident.resident();
    for _ in 0..turns {
        let before = held;
        assert!(
            decoder
                .poll(NonZero::<usize>::MIN, ControlFlow::Break(()))
                .is_pending()
        );
        held = resident.resident();
        assert!(before - held <= 1);
    }
    assert_eq!(held, 0);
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

        cancel::<Strings>(segment::COMPOUND, resident, CancelAt::AfterPoll);
        cancel::<segment::Rows>(segment::NESTED, resident, CancelAt::AfterPoll);
        cancel::<segment::Number>(segment::INVALID_FIRST, resident, CancelAt::BeforePoll);
        cancel::<segment::Projected<true>>(segment::PROJECT, resident, CancelAt::Materialization);
        cancel::<segment::Cancel>(segment::COMPOUND, resident, CancelAt::Materialization);
    });
}
