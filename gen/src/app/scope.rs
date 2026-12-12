use std::cell::Cell;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{token::Pub, visit::Visit, visit_mut::VisitMut};

use crate::{app::spec, handler::names, types};

pub(super) struct Exports {
    outer: syn::Visibility,
    inner: Option<syn::Visibility>,
    names: Cell<Vec<syn::Ident>>,
}

impl Exports {
    pub(super) fn new(outer: syn::Visibility, scope: spec::StateScope) -> Self {
        let inner =
            (!matches!(scope, spec::StateScope::Value)).then(|| types::nested_visibility(&outer));
        Self {
            outer,
            inner,
            names: Cell::default(),
        }
    }

    pub(super) fn member(&self) -> Option<Pub> {
        self.inner.is_some().then(Pub::default)
    }

    pub(super) fn item<const N: usize>(&self, items: [&syn::Ident; N]) -> Option<&syn::Visibility> {
        let vis = self.inner.as_ref()?;
        let mut names = self.names.take();
        names.extend(items.into_iter().cloned());
        self.names.set(names);
        Some(vis)
    }
}

/// Imports caller paths without abstracting their concrete types or bounds.
pub(super) struct Scope<'a> {
    pub(super) spec: &'a spec::Spec,
    imports: types::Imports,
}

pub(in crate::app) fn module(name: &syn::Ident) -> syn::Ident {
    let name = format_ident!("{}Policy", name).to_string();
    let encoded = name
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format_ident!("__sark_head_{encoded}")
}

impl<'a> Scope<'a> {
    pub(super) fn new(spec: &'a mut spec::Spec) -> Self {
        spec.state_generics.reserve().visit_ident(&spec.name);
        let mut imports = types::Imports::new(
            spec.state_generics.clone(),
            names::encoded("__SarkApp", &spec.name).to_string(),
        );
        let generics = syn::Generics {
            params: match &spec.state {
                spec::State::Declared { generics, .. } => generics.parameters.as_slice(),
                _ => &[],
            }
            .iter()
            .chain(spec.state_generics.parameters.iter())
            .cloned()
            .collect(),
            ..syn::Generics::default()
        };
        imports.bind(&generics);
        match &mut spec.state {
            spec::State::Bound(state)
            | spec::State::Empty(state)
            | spec::State::Declared { ty: state, .. }
            | spec::State::Setup { ty: state, .. }
            | spec::State::Value(state) => {
                imports.visit_type_mut(state);
            }
        }
        for param in &mut spec.state_generics.parameters {
            imports.visit_generic_param_mut(param);
        }
        for bound in &mut spec.state_generics.predicates {
            imports.visit_where_predicate_mut(bound);
        }
        match &mut spec.state {
            spec::State::Declared {
                state,
                generics,
                constructors: ctors,
                ..
            } => {
                imports.visit_type_mut(state);
                for family in [generics, ctors] {
                    for param in &mut family.parameters {
                        imports.visit_generic_param_mut(param);
                    }
                    for bound in &mut family.predicates {
                        imports.visit_where_predicate_mut(bound);
                    }
                }
            }
            spec::State::Setup {
                source, generics, ..
            } => {
                imports.visit_type_mut(source);
                for param in &mut generics.parameters {
                    imports.visit_generic_param_mut(param);
                }
                for bound in &mut generics.predicates {
                    imports.visit_where_predicate_mut(bound);
                }
            }
            spec::State::Bound(_) | spec::State::Empty(_) | spec::State::Value(_) => {}
        }
        for (index, entry) in spec.route_specs.iter_mut().enumerate() {
            if let Some(inline) = &mut entry.inline {
                imports.visit_type_mut(&mut inline.request);
                imports.visit_expr_closure_mut(&mut inline.closure);
            } else if !spec.route_plan.is_mount(index) {
                imports.visit_type_path_mut(&mut entry.route);
            }
            for guard in &mut entry.guards {
                imports.visit_type_path_mut(guard);
            }
            match &mut entry.mode {
                spec::Mode::Fiber { capacity, .. } | spec::Mode::Stream { capacity } => {
                    if let Some(capacity) = capacity {
                        imports.constant(capacity);
                    }
                }
                spec::Mode::Sync | spec::Mode::Duplex { .. } => {}
            }
        }
        Self { spec, imports }
    }

    pub(super) fn finish(self, tokens: TokenStream, files: TokenStream) -> TokenStream {
        let Self { spec, imports } = self;
        let (outer, inner) = match imports.finish() {
            Ok(imports) => imports,
            Err(error) => return error.into_compile_error(),
        };
        let module = module(&spec.name);
        let vis = &spec.vis.outer;
        let exports = spec.vis.names.take();
        let scope = matches!(spec.state, spec::State::Setup { .. }).then(|| {
            quote!(
                use super::*;
            )
        });
        quote! {
            #outer
            #(#vis use #module::#exports;)*
            mod #module {
                #scope
                #inner
                #files
                #tokens
            }
        }
    }
}
