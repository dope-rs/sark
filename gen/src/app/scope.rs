use std::mem;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{visit::Visit, visit_mut::VisitMut};

use crate::{app::spec, handler::names, runtime::paths::Paths, types};

/// Imports caller paths without abstracting their concrete types or bounds.
pub(super) struct Scope {
    module: syn::Ident,
    visibility: syn::Visibility,
    imports: types::Imports,
    inline: bool,
    application: Option<syn::Ident>,
}

pub(in crate::app) fn module(name: &syn::Ident) -> syn::Ident {
    let name = format_ident!("{}Policy", name).to_string();
    let encoded = name
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format_ident!("__sark_head_{encoded}")
}

impl Scope {
    pub(super) fn new(paths: &Paths, spec: &mut spec::Spec) -> Self {
        let module = module(&spec.name);
        let vis = mem::replace(&mut spec.vis, syn::parse_quote!(pub));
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
        spec.bounds(paths);
        Self {
            module,
            visibility: vis,
            imports,
            inline: matches!(spec.state, spec::State::Setup { .. }),
            application: match &spec.state {
                spec::State::Declared {
                    application: app, ..
                } => Some(app.clone()),
                _ => None,
            },
        }
    }

    pub(super) fn finish(self, tokens: TokenStream, files: TokenStream) -> TokenStream {
        let Self {
            module,
            visibility: vis,
            imports,
            inline,
            application: app,
        } = self;
        let (outer, inner) = match imports.finish() {
            Ok(imports) => imports,
            Err(error) => return error.into_compile_error(),
        };
        let mut items = match syn::parse2::<syn::File>(tokens) {
            Ok(file) => file.items,
            Err(error) => return error.into_compile_error(),
        };
        let nested = types::nested_visibility(&vis);
        let exports = items
            .iter_mut()
            .filter_map(|item| {
                let (vis, ident) = match item {
                    syn::Item::Enum(item) => (&mut item.vis, &item.ident),
                    syn::Item::Struct(item) => (&mut item.vis, &item.ident),
                    syn::Item::Type(item) => (&mut item.vis, &item.ident),
                    syn::Item::Union(item) => (&mut item.vis, &item.ident),
                    _ => return None,
                };
                if app.as_ref() == Some(ident) {
                    return None;
                }
                if !matches!(vis, syn::Visibility::Public(_)) {
                    return None;
                }
                *vis = nested.clone();
                Some(ident.clone())
            })
            .collect::<Vec<_>>();
        let scope = inline.then(|| {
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
                #( #items )*
            }
        }
    }
}
