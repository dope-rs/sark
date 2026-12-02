pub mod chunks;
pub mod client;
pub mod decimal;
pub mod full;
pub mod h1;
pub mod h2;
pub mod retained;
pub mod route;
pub mod server;
pub mod stacks;
pub mod support;

pub const DATE: &[u8; 29] = b"Mon, 01 Jan 2026 00:00:00 GMT";

pub struct StagingFailure;

pub fn staging_failure(
    outcome: Result<
        sark_client::reply::Scoped<'_, '_>,
        sark_client::Failure<
            std::convert::Infallible,
            dope::manifold::client::attempt::queue::mailbox::Error<'_>,
        >,
    >,
    checked: &mut bool,
) -> StagingFailure {
    let error = outcome
        .err()
        .expect("an incomplete head cannot grow beyond the staging ceiling");
    assert!(
        matches!(
            error.cause(),
            sark_client::Error::Capacity(sark_client::capacity::Error::ResponseStaging)
        ) && error.safety() == sark_client::Safety::PossiblyCommitted,
        "{error:?}",
    );
    *checked = true;
    StagingFailure
}

impl<'d> dope::core::executor::task::Fiber<'d> for StagingFailure {
    type Output = ();

    fn poll(_: dope::core::executor::task::PollCall<'_, '_, 'd, Self>) -> std::task::Poll<()> {
        std::task::Poll::Pending
    }
}
