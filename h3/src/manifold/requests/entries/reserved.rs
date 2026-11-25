use o3::{buffer::{resident, segments::Shape}, mem::Rejected};
use sark_core::manifold::task::app;
use sark_core::{
    body::{self, admit},
    decode::{exec, request},
};
use sark_http::payload::{
    response::{Method, status::Code},
};

use crate::manifold::requests::{Id, duplex, entries};

type Failure<'d, K, P> = request::Failure<
    K,
    P,
    Rejected<(admit::Track<admit::Finished>, Shape<resident::Shared<'d>>), body::Error>,
>;

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<'a, 'd, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> {
    pub(super) entry: entries::Detached<'a, 'd, A, M>,
}

impl<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Reserved<'_, 'd, A, M> {
    pub(in crate::manifold::requests) fn id(&self) -> Id {
        let entry = &self.entry.owner.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold::requests) fn admit(&mut self, method: Method) {
        self.entry.owner.entry.get_mut().method = method;
    }

    pub(in crate::manifold::requests) fn method(&self) -> Method {
        self.entry.owner.entry.get().method
    }

    pub(in crate::manifold::requests) fn discard(self) {
        self.entry.owner.entry.discard();
    }

    pub(in crate::manifold::requests) fn respond(mut self, code: Code) {
        self.entry.owner.entry.get_mut().entry = entries::Entry::Responding(code);
        self.entry.push::<false>();
    }

    pub(in crate::manifold) fn entry_mut(&mut self) -> &mut entries::Entry<'d, A, M> {
        &mut self.entry.owner.entry.get_mut().entry
    }

    pub(in crate::manifold) fn ready(self) {
        self.entry.push::<false>();
    }

    pub(in crate::manifold::requests) fn connect(mut self, state: duplex::State<'d, A::Duplex>) {
        self.entry.owner.entry.get_mut().entry = entries::Entry::Duplex(state);
        self.entry.push::<false>();
    }

    pub(in crate::manifold) fn buffer(mut self, request: entries::Buffered<'d, A::Prepared>) {
        self.entry.owner.entry.get_mut().entry = entries::Entry::Pending(request);
    }

    pub(in crate::manifold) fn build(mut self, build: A::Build) {
        self.entry.owner.entry.get_mut().entry = entries::Entry::Building(build);
        self.entry.push::<false>();
    }

    pub(in crate::manifold) fn task(
        mut self,
        request: request::Admitted<exec::Task, A::Prepared, admit::Track<admit::Finished>>,
    ) -> Result<(), Failure<'d, exec::Task, A::Prepared>> {
        let request = self.finish(request)?;
        self.entry.owner.entry.get_mut().entry =
            entries::Entry::Deferred(request);
        self.entry.push::<false>();
        Ok(())
    }

    fn finish<K>(
        &mut self,
        request: request::Admitted<K, A::Prepared, admit::Track<admit::Finished>>,
    ) -> Result<
        request::Admitted<K, A::Prepared, body::Body<Shape<resident::Shared<'d>>>>,
        Failure<'d, K, A::Prepared>,
    > {
        let request =
            request.try_map_body(|done| body::Body::try_new(done, Shape::Empty));
        if request.is_err() {
            self.entry.owner.entry.get_mut().entry = entries::Entry::Stopped;
        }
        request
    }
}
