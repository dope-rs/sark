use std::mem;

use crate::{
    macros::tokens::local,
    runtime::{H1, paths::Paths},
};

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
        h1: H1<'_>,
    ) -> syn::Result<proc_macro2::TokenStream> {
        if self.spec.dual.is_some() {
            match h1 {
                H1::Available(Some(_)) => {
                    return Err(syn::Error::new_spanned(
                        &self.spec.name,
                        "dual requires define_route or define_task_route",
                    ));
                }
                H1::Available(None) => {}
                H1::Missing => paths.h2.require()?,
            }
        }
        let scope = scope::Scope::new(&mut self.spec);
        let files = files::definitions(paths, scope.spec)?;
        let tokens = serve::build(paths, scope.spec, h1, None);
        Ok(scope.finish(tokens, files))
    }

    pub(super) fn serving(
        paths: &Paths,
        mut input: inputs::Serving,
    ) -> syn::Result<proc_macro2::TokenStream> {
        let decl = inputs::Input {
            grpc: false,
            dual: false,
            vis: syn::Visibility::Inherited,
            name: local("__SarkValue"),
            generics: syn::Generics::default(),
            state_ty: None,
            entries: mem::take(&mut input.entries),
        };
        let mut spec = spec::Spec::new(paths, decl, spec::StateScope::Value)?;
        spec.name = spec.state_generics.ident("__SarkValue");
        Ok(serve::build(
            paths,
            &spec,
            H1::Available(None),
            Some(&input),
        ))
    }

    pub(super) fn router(mut self, paths: &Paths) -> syn::Result<proc_macro2::TokenStream> {
        use self::serve::handle::router;

        let scope = scope::Scope::new(&mut self.spec);
        let handle = router::build(paths, scope.spec)?;
        Ok(scope.finish(handle, proc_macro2::TokenStream::new()))
    }
}
