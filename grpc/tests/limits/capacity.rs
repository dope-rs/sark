use sark_core::manifold::lane::limits::Bound;
use sark_grpc::client::config::{Error, Field, Input, Limits, Output};

#[test]
fn zero_limits() {
    for (field, error) in [
        (
            Field::Calls,
            Limits::try_new(0, 0, Input::default(), Output::default()).err(),
        ),
        (Field::InputSegments, Input::try_new(0, 0, 0, 0, 0).err()),
        (
            Field::CompletedResponses,
            Input::try_new(0, 1, 1, 1, 1).err(),
        ),
        (Field::ResponseEvents, Input::try_new(1, 0, 1, 1, 1).err()),
        (Field::InputMessages, Input::try_new(1, 1, 0, 1, 1).err()),
    ] {
        std::assert_matches!(error, Some(Error::Limit(Bound::Zero(actual))) if actual == field);
    }
}

#[test]
fn capacity_domains() {
    use sark_grpc::client::manifold::settings;
    use sark_h2::conn::config::Validated;

    let max = u32::MAX as usize;
    let input = Input::try_new(1, 1, 1, max, 1).expect("maximum segment count");
    assert_eq!(input.segments(), max);

    let input = Input::try_new(1, 1, 1, 1, 0).expect("minimal input");
    let output = Output::try_new(1).expect("minimal output");
    let limits = Limits::try_new(max / 2, 0, input, output).expect("maximum completion domain");
    let carrier = Validated::new(Default::default()).expect("default H2 capacity");
    let result: Result<settings::Settings, _> = settings::Settings::try_new(carrier, limits, 1);
    assert!(
        matches!(result, Err(settings::Error::CallDomain(cause)) if cause.requested() == max / 2)
    );

    if let Some(demand) = max.checked_add(1) {
        let extra = Input::try_new(2, 1, 1, 1, 0).expect("one extra completion");
        for (field, error) in [
            (
                Field::InputSegments,
                Input::try_new(1, 1, 1, demand, 1).err(),
            ),
            (
                Field::Calls,
                Limits::try_new(demand, 0, input, output).err(),
            ),
            (
                Field::CompletionSlots,
                Limits::try_new(max / 2, 0, extra, output).err(),
            ),
        ] {
            std::assert_matches!(
                error, Some(Error::Limit(Bound::Count { resource, maximum, error }))
                    if resource == field && maximum == max && error.requested() == demand
            );
        }
    }

    let input = Input::try_new(1, 1, 1, 1, usize::MAX).expect("valid input budget");
    std::assert_matches!(
        Limits::try_new(1, 1, input, Output::default()).err(),
        Some(Error::Limit(Bound::Add {
            resource: Field::InputBytes,
            left: usize::MAX,
            right: 1
        }))
    );
}
