use std::mem;

use crate::{macros::tokens::local, runtime::paths::Paths};

mod files;
pub(super) mod inputs;
pub(crate) mod route;
mod scope;
mod serve;
mod spec;

pub(super) struct App {
    spec: spec::Spec,
}

impl App {
    pub(super) fn new(paths: &Paths, input: inputs::Input) -> syn::Result<Self> {
        if input.state_ty.is_none() {
            return Err(syn::Error::new_spanned(
                &input.name,
                "fiber applications require an explicit state type",
            ));
        }
        Self::build(paths, input, spec::StateScope::Driver)
    }

    pub(super) fn new_router(paths: &Paths, input: inputs::Input) -> syn::Result<Self> {
        Self::build(paths, input, spec::StateScope::Router)
    }

    fn build(paths: &Paths, input: inputs::Input, scope: spec::StateScope) -> syn::Result<Self> {
        Ok(Self {
            spec: spec::Spec::new(paths, input, scope)?,
        })
    }

    pub(super) fn expand(
        mut self,
        paths: &Paths,
        h1: crate::runtime::H1<'_>,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let scope = scope::Scope::new(paths, &mut self.spec);
        let files = files::definitions(paths, &self.spec, h1)?;
        let tokens = serve::build(paths, &self.spec, h1, None)?;
        Ok(scope.finish(tokens, files))
    }

    pub(super) fn serving(
        paths: &Paths,
        mut input: inputs::Serving,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let decl = inputs::Input {
            grpc: false,
            vis: syn::Visibility::Inherited,
            name: local("__SarkValue"),
            generics: syn::Generics::default(),
            state_ty: None,
            entries: mem::take(&mut input.entries),
        };
        let mut spec = spec::Spec::new(paths, decl, spec::StateScope::Value)?;
        spec.name = spec.state_generics.ident("__SarkValue");
        spec.bounds(paths);
        serve::build(
            paths,
            &spec,
            crate::runtime::H1::Available(None),
            Some(&input),
        )
    }

    pub(super) fn router(mut self, paths: &Paths) -> syn::Result<proc_macro2::TokenStream> {
        use self::serve::handle::router;

        let scope = scope::Scope::new(paths, &mut self.spec);
        let handle = router::build(paths, &self.spec)?;
        Ok(scope.finish(handle, proc_macro2::TokenStream::new()))
    }
}
