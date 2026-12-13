use sark_core::manifold::lane::limits::Bound;
use sark_grpc::{
    message,
    server::config::{Input, Limits, Output, error::Field},
};

#[test]
fn limit_precedence() {
    let max = u32::MAX as usize;
    let input = Input::try_new(0, max, 0, 0).expect("maximum segment count");
    assert_eq!((input.messages().get(), input.segments()), (0, max));

    for (field, error) in [
        (
            Field::Calls,
            Limits::try_new(0, 0, input, Output::default()).err(),
        ),
        (Field::OutputMessages, Output::try_new(0, 0).err()),
        (
            Field::InputSegments,
            Input::try_new(usize::MAX, 0, usize::MAX, usize::MAX).err(),
        ),
    ] {
        std::assert_matches!(error, Some(Bound::Zero(actual)) if actual == field);
    }
    std::assert_matches!(
        Output::try_new(usize::MAX, message::HEADER_LEN - 1).err(),
        Some(Bound::Below { resource: Field::OutputWireBytes, actual, minimum })
            if actual == message::HEADER_LEN - 1 && minimum == message::HEADER_LEN
    );
    let demand = max.checked_add(1);
    if let Some(count) = demand {
        for (field, error) in [
            (
                Field::MessageBytes,
                Limits::try_new(1, count, input, Output::default()).err(),
            ),
            (Field::InputSegments, Input::try_new(1, count, 0, 0).err()),
            (
                Field::InputMessages,
                Input::try_new(count, count, usize::MAX, usize::MAX).err(),
            ),
        ] {
            std::assert_matches!(
                error, Some(Bound::Count { resource, maximum, error })
                    if resource == field && maximum == max && error.requested() == count
            );
        }
    }
    let segments = demand.unwrap_or(max);
    for (stream, field) in [
        (usize::MAX, Field::StreamWireBytes),
        (0, Field::ConnectionWireBytes),
    ] {
        std::assert_matches!(
            Input::try_new(1, segments, stream, usize::MAX).err(),
            Some(Bound::Add { resource, left: usize::MAX, right })
                if resource == field && right == message::HEADER_LEN
        );
    }
}
