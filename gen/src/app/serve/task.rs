use crate::app::serve;

#[derive(Clone, Copy)]
pub(in crate::app::serve) struct Task<'a, 'spec> {
    pub(super) route: &'a serve::RouteSpec<'spec, serve::Mode<'spec>>,
    spec: &'a serve::TaskSpec<'spec>,
}

impl<'a, 'spec> Task<'a, 'spec> {
    pub(in crate::app::serve) const fn new(
        route: &'a serve::RouteSpec<'spec, serve::Mode<'spec>>,
        spec: &'a serve::TaskSpec<'spec>,
    ) -> Self {
        Self { route, spec }
    }

    pub(in crate::app::serve) fn route(self) -> &'spec syn::TypePath {
        &self.route.entry.route
    }

    pub(in crate::app::serve) fn capacity(self) -> Option<&'spec syn::Expr> {
        self.spec.capacity.as_ref()
    }

    pub(in crate::app::serve) fn variant(self) -> syn::Ident {
        self.spec.variant()
    }

    pub(in crate::app::serve) const fn slot(self) -> usize {
        self.spec.slot
    }

    pub(in crate::app::serve) fn quota(self) -> Option<usize> {
        self.spec.quota
    }

    pub(in crate::app::serve) fn phase(self, phase: &str) -> syn::Ident {
        quote::format_ident!("{}{}", self.variant(), phase)
    }

    pub(in crate::app::serve) fn is_queued(self) -> bool {
        matches!(self.route.mode, serve::Mode::Fiber { .. })
            || (self.route.entry.method != crate::app::route::Method::Head
                && matches!(self.route.mode, serve::Mode::Stream { .. }))
    }

    pub(in crate::app::serve) fn is_stream(self) -> bool {
        matches!(&self.route.mode, serve::Mode::Fiber { fiber, .. } if fiber.stream)
    }
}
