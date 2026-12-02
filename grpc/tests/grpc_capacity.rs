pub mod common;

use sark_grpc::client::config::{Error, Field, Input, Limits, Output};

#[test]
fn invalid() {
    let result = Limits::default().try_calls(0);
    std::assert_matches!(
        result.err().expect("zero call capacity"),
        Error::ZeroCapacity(Field::Calls)
    );

    let defaults = Input::default();
    let result = Input::try_new(
        defaults.completed(),
        defaults.events(),
        defaults.messages(),
        0,
        defaults.bytes(),
    );
    std::assert_matches!(
        result.err().expect("zero segment capacity"),
        Error::ZeroCapacity(Field::InputSegments)
    );

    for (field, done, events, messages) in [
        (Field::CompletedResponses, 0, 1, 1),
        (Field::ResponseEvents, 1, 0, 1),
        (Field::InputMessages, 1, 1, 0),
    ] {
        std::assert_matches!(
            Input::try_new(done, events, messages, 1, 1)
                .err()
                .expect("zero input capacity"),
            Error::ZeroCapacity(actual) if actual == field
        );
    }
}

#[test]
fn input_segment_capacity() {
    let maximum = u32::MAX as usize;
    let admitted = Input::try_new(1, 1, 1, maximum, 1).expect("maximum segment count");
    assert_eq!(admitted.segments(), maximum);
    let demand = maximum + 1;
    let error = Input::try_new(1, 1, 1, demand, 1)
        .err()
        .expect("segment count exceeds its index range");
    std::assert_matches!(error, Error::MaximumCapacity {
        field: Field::InputSegments,
        maximum: actual,
        error,
    } if actual == maximum && error.requested() == demand);
}

#[test]
fn completion_capacity() {
    let max = u32::MAX as usize;
    let input = Input::try_new(1, 1, 1, 1, 0).expect("minimal input");
    let limits = Limits::try_new(
        max / 2,
        0,
        input,
        Output::try_new(1).expect("minimal output"),
    )
    .expect("maximum completion domain");
    let input = Input::try_new(2, 1, 1, 1, 0).expect("one extra completion");
    let error = limits
        .try_input(input)
        .err()
        .expect("completion domain exceeds its index range");
    let demand = max + 1;
    assert!(matches!(error, Error::MaximumCapacity {
        field: Field::CompletionSlots,
        maximum,
        error,
    } if maximum == max && error.requested() == demand));
}

#[test]
fn layout() {
    std::assert_matches!(
        Limits::default()
            .try_calls(u32::MAX as usize + 1)
            .err()
            .expect("call capacity exceeds its index range"),
        Error::MaximumCapacity {
            field: Field::Calls,
            maximum,
            error,
        } if maximum == u32::MAX as usize && error.requested() == u32::MAX as usize + 1
    );
}
