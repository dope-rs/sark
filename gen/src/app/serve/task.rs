use crate::app::{
    serve::{self, flat},
    spec::Spec,
};

#[derive(Clone, Copy)]
pub(in crate::app::serve) struct Task<'a, 'spec> {
    pub(super) route: &'a serve::RouteSpec<'spec, serve::Mode<'spec>>,
    spec: &'a serve::TaskSpec,
}

impl<'a, 'spec> Task<'a, 'spec> {
    pub(in crate::app::serve) const fn new(
        route: &'a serve::RouteSpec<'spec, serve::Mode<'spec>>,
        spec: &'a serve::TaskSpec,
    ) -> Self {
        Self { route, spec }
    }

    pub(in crate::app::serve) fn route(self) -> &'spec syn::TypePath {
        &self.route.entry.route
    }

    pub(in crate::app::serve) const fn quota(self) -> Option<usize> {
        self.spec.quota
    }

    pub(in crate::app::serve) fn future(self, spec: &Spec) -> (syn::Ident, usize) {
        let case = flat::case(&flat::name(spec, true), &self.phase("Future"));
        (case, usize::from(self.quota().is_some()))
    }

    pub(in crate::app::serve) fn phase(self, phase: &str) -> syn::Ident {
        quote::format_ident!("{phase}{}", self.spec.slot)
    }

    pub(in crate::app::serve) fn is_queued(self) -> bool {
        matches!(self.route.mode, serve::Mode::Fiber { .. }) || self.route.is_streaming()
    }

    pub(in crate::app::serve) fn is_stream(self) -> bool {
        matches!(&self.route.mode, serve::Mode::Fiber { fiber, .. } if fiber.stream)
    }
}
