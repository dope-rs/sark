use sark_core::{
    body::{Body, Policy, buffered, credit, receive::raw::Receive},
    decode::{exec, request, state::{self, open}},
};
use o3::buffer::{resident, segments::Shape};

pub(in crate::manifold) type Receiving<'d> = open::Receiving<'d, Shape<resident::Shared<'d>>, buffered::State<Shape<resident::Shared<'d>>>>;
pub(in crate::manifold) type Buffered<'d, P> =
    open::Buffered<'d, P, Shape<resident::Shared<'d>>, buffered::State<Shape<resident::Shared<'d>>>>;

pub(in crate::manifold) enum Finished<'d, P: request::Prepared<'d>> {
    Sync(state::Ready<'d, P>),
    Task(request::Admitted<exec::Task, P, Body<Shape<resident::Shared<'d>>>>),
}

pub(in crate::manifold::requests) fn release<'d>(body: impl state::body::Flow<Receiving<'d>>) -> credit::Release<credit::raw::Stored> {
    state::body::Flow::fold(body, Release)
}

struct Release;

impl<'d> state::body::Fold<Receiving<'d>> for Release {
    type Output = credit::Release<credit::raw::Stored>;
    fn apply<P: Policy>(self, value: state::body::Value<Receiving<'d>, P>) -> Self::Output {
        use state::body::Value;
        match value {
            Value::SyncOpen(body) => <P::Receiving<'d, Shape<resident::Shared<'d>>> as Receive<'d, Shape<resident::Shared<'d>>>>::into_release(body),
            Value::TaskOpen(body) => body.into_release(),
            Value::SyncFinished(never) | Value::TaskFinished(never)
            | Value::DuplexOpen(never) | Value::DuplexFinished(never)
            | Value::UnsupportedOpen(never) | Value::UnsupportedFinished(never) => match never {},
        }
    }
}
