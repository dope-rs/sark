use sark_http::method::Method;
use std::{num::NonZero, time::Duration};

pub mod common;

use common::retry::{AGGRESSIVE, STALE};
use dope::core::Errno;
use dope::manifold::client::attempt::ConnectFault;
use dope::manifold::client::close::LocalOrigin;
use dope::manifold::client::conn::open::Exhaustion;
use dope::manifold::network::conn::event;
use dope_fiber::task::time::budget;
use dope_test::alloc::Tracker;
use sark_client::channel::dynamic;
use sark_client::{
    Error, Failure, RequestError, Safety, conn,
    conn::connect,
    exchange::{capacity, timeout},
    protocol::{
        self,
        retry::{Backoff, Policy, State},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn admitted(state: State, failure: &Failure, millis: u64) -> Backoff {
    let backoff = state.retry_after(failure).ok().expect("retry admitted");
    assert_eq!(backoff.delay(), Duration::from_millis(millis));
    backoff
}

fn denied<E, M>(state: State, failure: Failure<E, M>) -> Failure<E, M> {
    let retry = state.retry_after(&failure).err().expect("terminal failure");
    retry.finish(failure)
}

#[test]
fn attempt_failures_final() {
    use o3::depot::arena::slab::key;

    let observed = key::Observation::Generation {
        actual: key::Generation::MIN,
    };
    for cause in [
        ConnectFault::RuntimeShutdown,
        ConnectFault::Attempt(observed),
        ConnectFault::Cleanup {
            cause: event::ConnectError::Connect(Errno::NO_BUFFER_SPACE),
            error: observed,
        },
    ] {
        let (failure, counts) = Tracker::measure(|| {
            let failure: Failure = Failure::new(
                Error::Connect(connect::Error::Attempt(cause)),
                Safety::BeforeSubmit,
            );
            denied(State::new(AGGRESSIVE, &Method::GET), failure)
        });
        assert_eq!(counts, [0; 4]);
        let Error::Connect(connect::Error::Attempt(actual)) = failure.cause() else {
            unreachable!("attempt")
        };
        match (cause, *actual) {
            (ConnectFault::RuntimeShutdown, ConnectFault::RuntimeShutdown) => {}
            (ConnectFault::Attempt(_), ConnectFault::Attempt(error)) => assert!(error == observed),
            (
                ConnectFault::Cleanup { .. },
                ConnectFault::Cleanup {
                    cause: event::ConnectError::Connect(errno),
                    error,
                },
            ) => {
                assert_eq!(errno, Errno::NO_BUFFER_SPACE);
                assert!(error == observed);
            }
            _ => unreachable!("cause"),
        }
    }
}

#[test]
fn timeouts_are_final() {
    let head = Tracker::no_alloc(|| -> Failure {
        Failure::new(
            Error::Timeout(timeout::Phase::Head.expire(budget::Elapsed::Budget)),
            Safety::PossiblyCommitted,
        )
    });
    let Error::Timeout(cause) = *head.cause() else {
        unreachable!("timeout")
    };
    assert!(cause.phase() == timeout::Phase::Head);
    assert!(cause.elapsed() == budget::Elapsed::Budget);
    assert_eq!(head.safety(), Safety::PossiblyCommitted);
    let failed = denied(State::new(AGGRESSIVE, &Method::GET), head);
    assert!(matches!(failed.cause(), Error::Timeout(error) if *error == cause));
    assert_eq!(
        (failed.attempt(), failed.safety()),
        (1, Safety::PossiblyCommitted)
    );
    let dispatch = timeout::Phase::Dispatch.expire(budget::Elapsed::Limit);
    for method in [Method::GET, Method::POST] {
        for prior in [Safety::BeforeSubmit, Safety::PossiblyCommitted] {
            let retry = admitted(State::new(AGGRESSIVE, &method), &STALE, 25)
                .start()
                .with_prior(prior);
            let failure: Failure = Failure::new(Error::Timeout(dispatch), Safety::BeforeSubmit);
            let failure = denied(retry, failure);
            assert!(matches!(failure.cause(), Error::Timeout(error) if *error == dispatch));
            assert_eq!((failure.attempt(), failure.safety()), (2, prior));
        }
    }
}

#[test]
fn connect_ids_are_final() {
    use dope::manifold::client::attempt::queue::mailbox;
    use dope::manifold::client::port::error::Open;
    use dope_fiber::reply::store;
    use o3::depot::arena::slab::Vacancy;

    let lane = store::Error::Lane {
        index: store::LaneIndex::new::<1>(),
        capacity: NonZero::<u32>::MIN,
    };
    let cause: mailbox::Error<'_> = mailbox::Error::Queue(Vacancy::NoIdentity);
    for method in [Method::GET, Method::POST] {
        let check = |error| -> Failure<Errno> {
            let failure = Failure::new(Error::Connect(error), Safety::BeforeSubmit);
            denied(State::new(AGGRESSIVE, &method), failure).generalize()
        };
        let reply = check(connect::Error::Reply(lane));
        assert!(matches!(reply.cause(),
            Error::Connect(connect::Error::Reply(observed)) if *observed == lane
        ));
        let id = dynamic::Failure::Exhausted(Exhaustion::Identity);
        assert!(matches!(
            check(id.into()).cause(),
            Error::Connect(connect::Error::IdentityExhausted)
        ));
        let open = dynamic::Failure::Activation(connect::Open::Transport(Open::Exhausted));
        assert!(matches!(
            check(open.into()).cause(),
            Error::Connect(connect::Error::Activation(Open::Exhausted))
        ));
        let failure = Tracker::no_alloc(|| {
            Failure::<Errno, _>::new(
                Error::Connect(connect::Error::Mailbox(cause)),
                Safety::BeforeSubmit,
            )
        });
        let (error, safety) = denied(State::new(AGGRESSIVE, &method), failure).into_parts();
        assert_eq!(safety, Safety::BeforeSubmit);
        assert!(matches!(
            error,
            Error::Connect(connect::Error::Mailbox(observed)) if observed == cause
        ));
    }
}

#[test]
fn connect_before_only() {
    for cause in [
        ConnectFault::Transport(event::ConnectError::Connect(Errno::NO_BUFFER_SPACE)),
        ConnectFault::ConnectTimeout,
    ] {
        let failure: Failure = Failure::new(
            Error::Connect(connect::Error::Attempt(cause)),
            Safety::BeforeSubmit,
        );
        for method in [Method::GET, Method::POST] {
            let retry = State::new(Policy::default(), &method);
            admitted(retry, &failure, 25);
        }
        let after = Failure::new(failure.into_parts().0, Safety::PossiblyCommitted);
        let after = denied(State::new(AGGRESSIVE, &Method::POST), after);
        assert_eq!(after.safety(), Safety::PossiblyCommitted);
        assert!(matches!(after.cause(), Error::Connect(_)));
    }
}

#[test]
fn idempotent_obeys_limit() {
    let failure: Failure = Failure::new(
        Error::Transport(conn::Error::Classified(conn::Kind::RemoteEof)),
        Safety::PossiblyCommitted,
    );
    for method in [
        Method::GET,
        Method::HEAD,
        Method::OPTIONS,
        Method::TRACE,
        Method::PUT,
        Method::DELETE,
    ] {
        let retry = State::new(Policy::default(), &method);
        let retry = admitted(retry, &failure, 25).start();
        let backoff = admitted(retry, &failure, 50);
        assert!(backoff.start().retry_after(&failure).is_err());
    }
    for method in [
        Method::POST,
        Method::PATCH,
        Method::from_bytes(b"CUSTOM-EXTENSION-METHOD").expect("extension method"),
    ] {
        assert!(
            State::new(AGGRESSIVE, &method)
                .retry_after(&failure)
                .is_err()
        );
    }
}

#[test]
fn last_attempt_is_terminal() {
    let policy = Policy {
        idempotent_attempts: NonZero::<u8>::MAX,
        ..Policy::default()
    };
    let mut retry = State::new(policy, &Method::GET);
    for attempt in 1..u8::MAX {
        assert_eq!(retry.finish(STALE).attempt(), attempt);
        retry = retry
            .retry_after(&STALE)
            .ok()
            .expect("remaining attempt")
            .start();
    }
    assert_eq!(denied(retry, STALE).attempt(), u8::MAX);
}

#[test]
fn backoff_keeps_attempt() {
    assert_eq!(STALE.safety(), Safety::BeforeSubmit);
    let [get, post] = [Method::GET, Method::POST]
        .map(|method| admitted(State::new(Policy::default(), &method), &STALE, 25));
    assert!(post.start().retry_after(&STALE).is_err());
    let expired: Failure = Failure::new(
        Error::Timeout(timeout::Phase::Backoff.expire(budget::Elapsed::Budget)),
        Safety::BeforeSubmit,
    );
    assert_eq!(get.finish(expired).attempt(), 1);
    assert_eq!(get.start().finish(STALE).attempt(), 2);
}

#[test]
fn permanent_is_not_retried() {
    let safety = Safety::PossiblyCommitted;
    let request: Failure = Failure::new(Error::Request(RequestError::CrossOrigin), safety);
    assert!(matches!(
        denied(State::new(AGGRESSIVE, &Method::GET), request).cause(),
        Error::Request(RequestError::CrossOrigin)
    ));
    let capacity = Failure::new(Error::Capacity(capacity::Error::IdentityExhausted), safety);
    let failure: Failure<Errno> =
        denied(State::new(AGGRESSIVE, &Method::GET), capacity).generalize();
    assert!(matches!(
        failure.cause(),
        Error::Capacity(capacity::Error::IdentityExhausted)
    ));
}

#[test]
fn submit_cause_is_kept() {
    use dope::core::driver::result::{SubmitCause, SubmitError};
    use dope::manifold::client::conn::Transmit;
    use o3::depot::arena::slab::Vacancy;

    for vacancy in [Vacancy::Full, Vacancy::NoIdentity] {
        let error = SubmitError::from(vacancy);
        let cause = error.cause();
        for error in [
            Error::Transport(conn::Error::Park(event::ParkError::Submit(error))),
            Error::Transport(conn::Error::transmit(Transmit::Rejected(
                event::SendFailure::Queued(error),
            ))),
            Error::Connect(dynamic::Failure::Exhausted(Exhaustion::Submission(error)).into()),
        ] {
            let failure: Failure = Failure::new(error, Safety::BeforeSubmit);
            let retry = State::new(AGGRESSIVE, &Method::GET);
            let result = retry.retry_after(&failure);
            assert_eq!(result.is_ok(), cause == SubmitCause::Full);
            let failure: Failure<Errno> = match result {
                Ok(backoff) => backoff.finish(failure),
                Err(retry) => retry.finish(failure),
            }
            .generalize();
            let actual = match failure.cause() {
                Error::Transport(conn::Error::Park(event::ParkError::Submit(error)))
                | Error::Transport(conn::Error::Transmit {
                    error: Transmit::Rejected(event::SendFailure::Queued(error)),
                    ..
                })
                | Error::Connect(connect::Error::Attempt(ConnectFault::Transport(
                    event::ConnectError::Admission(error),
                ))) => Some(error.cause()),
                _ => None,
            };
            assert_eq!(actual, Some(cause));
        }
    }
}

#[test]
fn local_stop_is_not_stale() {
    for local in [
        LocalOrigin::OperationCancelled,
        LocalOrigin::RuntimeShutdown,
        LocalOrigin::ApiRequest,
    ] {
        let failure: Failure = Failure::new(
            Error::Transport(conn::Error::Classified(conn::Kind::Local(local))),
            Safety::PossiblyCommitted,
        );
        let retry = State::new(AGGRESSIVE, &Method::GET);
        assert!(retry.retry_after(&failure).is_err());
    }
}

#[test]
fn failure_preserves_facts() {
    let protocol: Failure = Failure::new(
        Error::Protocol(protocol::Error::IncompleteHead),
        Safety::PossiblyCommitted,
    );
    let (cause, safety) = protocol.into_parts();
    assert!(matches!(
        cause,
        Error::Protocol(protocol::Error::IncompleteHead)
    ));
    assert_eq!(safety, Safety::PossiblyCommitted);
    assert_eq!(
        size_of::<Failure>(),
        size_of::<Error>() + align_of::<Error>()
    );
}

#[test]
fn state_accumulates_safety() {
    assert_eq!(
        size_of::<State>(),
        4,
        "reconnect policy, mode, attempt, and selected limit must remain byte-packed",
    );
    let retry = State::new(Policy::default(), &Method::GET);
    let after: Failure = Failure::new(
        Error::Timeout(timeout::Phase::Head.expire(budget::Elapsed::Limit)),
        Safety::PossiblyCommitted,
    );
    let backoff = admitted(retry, &after, 25);

    let terminal = backoff.finish(STALE);
    assert!(terminal.safety() == Safety::PossiblyCommitted);
    assert!(matches!(terminal.cause(), Error::NotConnected));
}
