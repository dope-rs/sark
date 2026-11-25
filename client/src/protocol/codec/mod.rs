use dope::manifold::client::session::codec::{self, staging::Buffered, storage::Edit};
use o3::buffer::{self, resident, resident::staging};
use sark_http::h1::head::response;

mod chunks;
mod limits;
pub mod output;
mod pending;
mod raw;
mod retain;
mod state;

pub use limits::Limits;
pub use state::State;

#[derive(Clone, Copy)]
pub struct Codec {
    limits: Limits,
}

pub struct Storage<S> {
    source: S,
    head: Option<response::raw::State>,
}

impl Default for Codec {
    fn default() -> Self {
        Self::new(Limits::DEFAULT)
    }
}

impl Codec {
    pub const fn new(limits: Limits) -> Self {
        Self { limits }
    }

    pub const fn limits(&self) -> Limits {
        self.limits
    }

    pub const fn output_bound(&self) -> output::Bound {
        output::Bound::new(self.limits.body_bytes())
    }
}

impl<S: buffer::raw::Source> Storage<S> {
    pub fn source(&self) -> &S {
        &self.source
    }
}

impl codec::Codec for Codec {
    type Head<'input, 'd, R: buffer::Cursor> = ()
    where
        R: 'input,
        'd: 'input;
    type Error = crate::protocol::Error;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(
            output::DATA_LIMIT,
            self.limits.head_bytes().max(output::DATA_LIMIT),
        )
    }
}

impl codec::Stateful for Codec {
    type State<'d> = State<'d>;
    type Storage<S> = Storage<S>;

    fn state<'d>(&self, budget: resident::Budget<'d>) -> State<'d> {
        State::new(budget)
    }

    fn storage<'d, S>(&self, source: S, _: &State<'d>) -> Storage<S> {
        Storage {
            source,
            head: None,
        }
    }

    fn restart<'a, 'd, S>(&self, storage: &'a mut Storage<S>, _: &State<'d>) -> Edit<'a, S> {
        storage.head = None;
        Self::edit(storage)
    }

    fn source<S: buffer::raw::Source>(storage: &Storage<S>) -> &S {
        &storage.source
    }

    fn edit<S>(storage: &mut Storage<S>) -> Edit<'_, S> {
        Edit::new(&mut storage.source)
    }
}
