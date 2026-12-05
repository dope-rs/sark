use o3::buffer::segments::raw::Data;
use o3::mem::{Rejected, slot::raw::Vacant};
use sark_json::segment::raw::Materialize;
use std::{convert::Infallible, mem::MaybeUninit};
use std::{ops::ControlFlow, task::Poll};

pub mod common;

use std::{num::NonZero, pin::Pin};

use common::{
    Bytes as _,
    decode::Number,
    members::OwnedItem,
    schema::{RawSequence, Sequence},
    segment,
};
use dope_test::alloc::Tracker;
use o3::{base::cell::region::Token, buffer::resident};
use sark_json::{
    Error, parsing,
    segment::{Decode, Decoder, Nested, Outcome, PushError, frames::Frames},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

/// One copied field or final pair of tables owns at most two allocations.
#[test]
fn scalar_release_budget() {
    let owners = segment::SCALARS.try_segments().expect("scalar owners");
    let mut decoder = Decoder::<segment::Scalars>::new(owners).expect("scalar decoder");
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

        match progress {
            Poll::Pending => {}
            Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
            Poll::Ready(Ok(ControlFlow::Break(((), value)))) => break Ok(value),
            Poll::Ready(Err(error)) => break Err(error),
        }
    }
    .expect("scalar decode");
    assert!(ending >= segment::SCALARS.len() + 2 * 8);
    assert_eq!(value.a.as_bytes(), b"[1]");
    assert_eq!(value.h.as_bytes(), b"[1]");
}

#[test]
fn drops_partial_object() {
    let measure = Tracker::begin();
    let input = br#"{"name":"held","tags":["one"]}"#
        .try_split(br#"{"name":"held""#.len())
        .expect("independent field owners");
    let mut decoder = Decoder::<OwnedItem>::new(input).expect("item decoder");
    assert!(
        decoder
            .poll(NonZero::<usize>::MAX, ControlFlow::Break(()))
            .is_pending()
    );
    drop(decoder);
    let activity = measure.finish();
    assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
}

#[test]
fn compound_release_budget() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::COMPOUND.len(), token.proof())
            .expect("resident budget");
        let owners = segment::COMPOUND
            .try_scoped(&resident)
            .expect("compound owners");
        let mut decoder = Decoder::<Sequence>::new(owners).expect("compound decoder");
        let value = loop {
            let before = resident.resident();
            let progress = decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(()));
            assert!(before - resident.resident() <= 1);

            match progress {
                Poll::Pending => {}
                Poll::Ready(Ok(ControlFlow::Continue(never))) => match never {},
                Poll::Ready(Ok(ControlFlow::Break(((), value)))) => break Ok(value),
                Poll::Ready(Err(error)) => break Err(error),
            }
        }
        .expect("compound decode");
        assert_eq!(resident.resident(), 0);
        assert_eq!(value.values.len(), segment::VALUES.len());
        for (value, expected) in value.values.iter().zip(segment::VALUES) {
            assert_eq!(value.as_slice(), expected);
        }
    });
}

#[test]
fn frames_release_budget() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::FRAMES.len(), token.proof())
            .expect("resident budget");
        let owners = segment::FRAMES.try_scoped(&resident).expect("frame owners");
        let mut place = MaybeUninit::uninit();
        let mut frames =
            Vacant::new(&mut place).insert(Frames::from_scoped(owners).expect("frames"));
        let values = loop {
            let before = resident.resident();
            let outcome = Materialize::step(frames, NonZero::<usize>::MIN);
            assert!(before - resident.resident() <= 1);
            match outcome {
                Outcome::Pending(next) => frames = next,
                Outcome::Ready(values) => break Ok(values),
                Outcome::Failed(error) => break Err(error),
            }
        }
        .expect("frames decode");
        assert_eq!(resident.resident(), 0);
        assert_eq!(values.len(), segment::VALUES.len());
        for (value, expected) in values.iter().zip(segment::VALUES) {
            assert_eq!(value.as_slice(), expected);
        }
    });
}

#[test]
fn nested_release_budget() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::NESTED.len(), token.proof())
            .expect("resident budget");
        let owners = segment::NESTED
            .try_scoped(&resident)
            .expect("nested owners");
        let mut place = MaybeUninit::uninit();
        let mut sequence =
            Vacant::new(&mut place).insert(Nested::<Number>::new(owners).expect("nested sequence"));
        let values = loop {
            let before = resident.resident();
            let outcome = Materialize::step(sequence, NonZero::<usize>::MIN);
            assert!(before - resident.resident() <= 1);
            match outcome {
                Outcome::Pending(next) => sequence = next,
                Outcome::Ready(values) => break Ok(values),
                Outcome::Failed(error) => break Err(error),
            }
        }
        .expect("nested decode");
        assert_eq!(resident.resident(), 0);
        assert_eq!(
            values
                .into_iter()
                .map(|value| value.value)
                .collect::<Vec<_>>(),
            [1, 2],
        );
    });
}

fn failed_bytes<T: Decode>(input: &[u8]) -> usize {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(input.len(), token.proof())
            .expect("resident budget");
        let measure = Tracker::begin();
        let owners = input.try_scoped(&resident).expect("input owners");
        let mut decoder = Decoder::<T>::new(owners).expect("decoder");
        let mut released = 0;
        let error = loop {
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
            match progress {
                Poll::Pending => {}
                Poll::Ready(Err(error)) => break error,
                _ => panic!("invalid input must fail after bounded cleanup"),
            }
        };
        assert!(matches!(error, parsing::Error::Parse(Error::Invalid)));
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
fn scan_error_budget() {
    for bytes in [segment::INVALID_FIRST, segment::INVALID_AFTER_VALUE] {
        assert_eq!(failed_bytes::<segment::Number>(bytes), bytes.len());
    }
}

#[test]
fn returns_rejected_owner() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(
                segment::INVALID_FIRST.len() + segment::COPIED.len(),
                token.proof(),
            )
            .expect("resident budget");
        let measure = Tracker::begin();
        let owners = segment::INVALID_FIRST
            .try_scoped(&resident)
            .expect("input owners");
        let held = owners[0].try_clone().expect("retained input owner");
        let mut output = MaybeUninit::uninit();
        let mut decoder =
            Decoder::<segment::Number>::try_feed((), Vacant::new(&mut output)).expect("decoder");
        for owner in owners {
            assert!(
                decoder
                    .get_mut()
                    .try_push(Data::<(), Infallible>::new(owner))
                    .is_ok()
            );
        }
        assert!(matches!(
            decoder
                .get_mut()
                .poll(NonZero::<usize>::MIN, ControlFlow::Continue(())),
            Poll::Pending
        ));
        assert_eq!(resident.resident(), segment::INVALID_FIRST.len());
        assert_eq!(decoder.get_mut().take_bytes(), 0);
        assert_eq!(decoder.get_mut().take_chunks().into_raw(), 0);
        let foreign = resident::Exact::try_copy(&resident, segment::COPIED)
            .expect("foreign owner")
            .into_shared();
        let pointer = foreign.as_ref().as_ptr();
        let foreign = match decoder
            .get_mut()
            .try_push(Data::<(), Infallible>::new(foreign))
            .map_err(Rejected::into_parts)
        {
            Err((Some(owner), PushError::Complete)) => owner,
            _ => panic!("failed scan must return the new owner"),
        };
        assert_eq!(foreign.front().as_inner().as_ptr(), pointer);
        let error = loop {
            match decoder
                .get_mut()
                .poll(NonZero::<usize>::MIN, ControlFlow::Continue(()))
            {
                Poll::Pending => {}
                Poll::Ready(Err(error)) => break error,
                _ => panic!("failed scan must preserve its original error"),
            }
        };
        assert!(matches!(error, parsing::Error::Parse(Error::Invalid)));
        assert_eq!(decoder.get_mut().take_bytes(), segment::INVALID_FIRST.len());
        assert_eq!(
            decoder.get_mut().take_chunks().into_raw() as usize,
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
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::INVALID_FIRST.len(), token.proof())
            .expect("resident budget");
        let measure = Tracker::begin();
        let owners = segment::INVALID_FIRST
            .try_scoped(&resident)
            .expect("input owners");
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

#[test]
fn decode_error_budget() {
    failed_bytes::<Sequence>(segment::INVALID_MATERIALIZE);
}

#[test]
fn frames_error_budget() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::INVALID_FRAMES.len(), token.proof())
            .expect("resident budget");
        let measure = Tracker::begin();
        let owners = segment::INVALID_FRAMES
            .try_scoped(&resident)
            .expect("input owners");
        let mut place = MaybeUninit::uninit();
        let mut frames =
            Vacant::new(&mut place).insert(Frames::from_scoped(owners).expect("frames"));
        let error = loop {
            let before = resident.resident();
            let (outcome, activity) =
                Tracker::activity(|| Materialize::step(frames, NonZero::<usize>::MIN));
            assert!(before - resident.resident() <= 1);
            assert!(activity.deallocations <= 3, "{activity:?}");
            match outcome {
                Outcome::Pending(next) => frames = next,
                Outcome::Failed(error) => break error,
                Outcome::Ready(_) => panic!("invalid array must fail"),
            }
        };
        assert!(matches!(error, parsing::Error::Parse(Error::Invalid)));
        assert_eq!(resident.resident(), 0);
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
    });
}

#[test]
fn nested_error_budget() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(segment::INVALID_NESTED.len(), token.proof())
            .expect("resident budget");
        let measure = Tracker::begin();
        let owners = segment::INVALID_NESTED
            .try_scoped(&resident)
            .expect("input owners");
        let mut place = MaybeUninit::uninit();
        let mut nested = Vacant::new(&mut place)
            .insert(Nested::<RawSequence>::new(owners).expect("nested sequence"));
        let error = loop {
            let before = resident.resident();
            let (outcome, activity) =
                Tracker::activity(|| Materialize::step(nested, NonZero::<usize>::MIN));
            assert!(before - resident.resident() <= 1);
            let limit = if matches!(&outcome, Outcome::Failed(_)) {
                4
            } else {
                3
            };
            assert!(activity.deallocations <= limit, "{activity:?}");
            match outcome {
                Outcome::Pending(next) => nested = next,
                Outcome::Failed(error) => break error,
                Outcome::Ready(_) => panic!("missing nested field must fail"),
            }
        };
        assert!(
            matches!(error, parsing::Error::Missing("values")),
            "{error:?}"
        );
        assert_eq!(resident.resident(), 0);
        let activity = measure.finish();
        assert_eq!(activity.allocations, activity.deallocations, "{activity:?}");
    });
}

#[test]
fn release_is_final() {
    let mut domain = resident::Domain::new();
    Token::scope_pinned(Pin::new(&mut domain), |token, domain| {
        let resident = domain
            .get_mut()
            .try_budget(
                segment::COMPOUND.len().max(segment::INVALID_FIRST.len()),
                token.proof(),
            )
            .expect("resident budget");

        let owners = segment::FRAMES.try_scoped(&resident).expect("frame owners");
        let mut place = MaybeUninit::uninit();
        let mut frames =
            Vacant::new(&mut place).insert(Frames::from_scoped(owners).expect("frames"));
        assert!(Materialize::release(frames.get_mut(), &mut 0).is_pending());
        assert!(Materialize::release(frames.get_mut(), &mut 1).is_pending());
        assert_eq!(resident.resident(), segment::FRAMES.len() - 1);
        for _ in 0..segment::FRAMES.len() {
            frames = match Materialize::step(frames, NonZero::<usize>::MIN) {
                Outcome::Pending(next) => next,
                _ => panic!("released frames must not resume parsing"),
            };
        }
        assert!(Materialize::release(frames.get_mut(), &mut 0).is_ready());
        assert_eq!(resident.resident(), 0);
        drop(frames);

        let owners = segment::NESTED
            .try_scoped(&resident)
            .expect("nested owners");
        let mut place = MaybeUninit::uninit();
        let mut nested =
            Vacant::new(&mut place).insert(Nested::<Number>::new(owners).expect("nested sequence"));
        assert!(Materialize::release(nested.get_mut(), &mut 0).is_pending());
        assert!(Materialize::release(nested.get_mut(), &mut 1).is_pending());
        assert_eq!(resident.resident(), segment::NESTED.len() - 1);
        for _ in 0..segment::NESTED.len() {
            nested = match Materialize::step(nested, NonZero::<usize>::MIN) {
                Outcome::Pending(next) => next,
                _ => panic!("released nested input must not resume parsing"),
            };
        }
        assert!(Materialize::release(nested.get_mut(), &mut 0).is_ready());
        assert_eq!(resident.resident(), 0);
        drop(nested);

        let owners = segment::INVALID_FIRST
            .try_scoped(&resident)
            .expect("decoder owners");
        let mut decoder = Decoder::<segment::Number>::new(owners).expect("decoder");
        assert!(decoder.release(&mut 0).is_pending());
        assert!(decoder.release(&mut 1).is_pending());
        assert!(decoder.release(&mut 1).is_pending());
        assert_eq!(resident.resident(), segment::INVALID_FIRST.len() - 1);
        for _ in 0..segment::INVALID_FIRST.len() {
            assert!(matches!(
                decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())),
                Poll::Pending
            ));
        }
        assert!(decoder.release(&mut 0).is_ready());
        assert_eq!(resident.resident(), 0);
        drop(decoder);

        let owners = segment::PROJECT
            .try_scoped(&resident)
            .expect("projection owners");
        let mut decoder = Decoder::<segment::Projected<true>>::new(owners).expect("decoder");
        for _ in 0..8 * segment::PROJECT.len() {
            assert!(matches!(
                decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())),
                Poll::Pending
            ));
        }
        assert_eq!(resident.resident(), 0);
        assert!(decoder.release(&mut 0).is_ready());
        drop(decoder);

        let owners = segment::COMPOUND
            .try_scoped(&resident)
            .expect("materializer owners");
        let mut decoder = Decoder::<segment::Cancel>::new(owners).expect("decoder");
        for _ in 0..8 * segment::COMPOUND.len() {
            assert!(matches!(
                decoder.poll(NonZero::<usize>::MIN, ControlFlow::Break(())),
                Poll::Pending
            ));
        }
        assert_eq!(resident.resident(), 0);
        assert!(decoder.release(&mut 0).is_ready());
    });
}
