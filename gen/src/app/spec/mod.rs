use syn::{ext::IdentExt, visit::Visit};

use crate::{
    app::{files, inputs, route::plan::Plan, scope::Exports},
    runtime::paths::Paths,
    types,
};

mod entry;
use entry::build_route_entry;
pub(in crate::app) use entry::{Entry, Inline, Mode};

pub(super) enum State {
    Bound(syn::Type),
    Empty(syn::Type),
    Declared {
        ty: syn::Type,
        state: syn::Type,
        generics: types::Generics,
        constructors: types::Generics,
        application: syn::Ident,
    },
    Setup {
        ty: syn::Type,
        source: syn::Type,
        generics: types::Generics,
    },
    Value(syn::Type),
}

#[derive(Clone, Copy)]
pub(super) enum Driver {
    Absent,
    Present,
}

impl State {
    pub(super) const fn ty(&self) -> &syn::Type {
        match self {
            Self::Bound(ty)
            | Self::Empty(ty)
            | Self::Declared { ty, .. }
            | Self::Setup { ty, .. }
            | Self::Value(ty) => ty,
        }
    }
}

pub(super) struct Spec {
    pub(super) vis: Exports,
    pub(super) dual: bool,
    pub(super) name: proc_macro2::Ident,
    pub(super) state: State,
    pub(super) driver: Driver,
    pub(super) state_generics: types::Generics,
    pub(super) route_specs: Vec<Entry>,
    pub(super) route_plan: Plan,
}

#[derive(Clone, Copy)]
pub(super) enum StateScope {
    Driver,
    Router,
    Value,
}

impl Spec {
    pub(super) fn constructors(&self) -> &types::Generics {
        match &self.state {
            State::Declared {
                constructors: ctors,
                ..
            } => ctors,
            _ => &self.state_generics,
        }
    }

    pub(super) fn name(&self) -> &syn::Ident {
        match &self.state {
            State::Declared {
                application: app, ..
            } => app,
            _ => &self.name,
        }
    }

    pub(super) fn ty(&self) -> proc_macro2::TokenStream {
        use quote::quote;
        let name = self.name();
        if !matches!(self.state, State::Declared { .. }) {
            return quote!(#name);
        }
        let params = self.constructors();
        let lives = &params.lifetimes;
        let args = params.arguments();
        let driver = matches!(self.driver, Driver::Present).then(|| quote!('d,));
        quote!(#name<#driver #(#lives,)* #args>)
    }

    pub(super) fn is_inferred(&self) -> bool {
        matches!(self.state, State::Value(_) | State::Setup { .. })
    }

    pub(in crate::app) fn scope<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry> + Clone,
    ) -> types::Generics {
        let free = entries.clone().all(|entry| entry.inline.is_some())
            && !self.state_generics.is_used_by(
                entries
                    .clone()
                    .filter_map(|entry| entry.inline.as_ref().map(|inline| &inline.request)),
            );
        let mut scope = if free {
            types::Generics::new(syn::Generics::default())
        } else {
            self.state_generics.clone()
        };
        let driver = !free && matches!(self.driver, Driver::Present);
        let mut env = false;
        for entry in entries {
            let mut names = types::Lifetimes::collect_into(&mut scope.lifetimes);
            if let Some(inline) = &entry.inline {
                names.visit_type(&inline.request);
            } else {
                names.visit_type_path(&entry.route);
            }
            env |= matches!(entry.mode, Mode::Duplex { .. });
        }
        if driver {
            scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
        }
        if env {
            scope.include([self.state_generics.lifetime("env")]);
        }
        scope
    }

    pub(in crate::app) fn driver_scope<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry> + Clone,
    ) -> types::Generics {
        let mut scope = self.scope(entries);
        scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
        scope
    }

    pub(super) fn new(paths: &Paths, input: inputs::Input, scope: StateScope) -> syn::Result<Self> {
        let ns_core = &paths.core;
        let inputs::Input {
            grpc,
            dual,
            vis,
            name,
            mut generics,
            state_ty,
            entries,
        } = input;
        if grpc && matches!(scope, StateScope::Router) {
            return Err(syn::Error::new_spanned(
                &name,
                "grpc requires a task application",
            ));
        }
        if state_ty.is_none() && !generics.params.is_empty() {
            return Err(syn::Error::new_spanned(
                &generics,
                "state parameters require an application state type",
            ));
        }
        let bound = types::Generics::bind_driver(&mut generics);
        let (mut state, mut driver) = match state_ty {
            Some(state_ty) => {
                let lives = types::Lifetimes::new(&state_ty);
                if lives.driver()? && matches!(scope, StateScope::Driver | StateScope::Value) {
                    (State::Bound(lives.anonymous("d")), Driver::Present)
                } else {
                    let ty = match scope {
                        StateScope::Driver | StateScope::Value => state_ty,
                        StateScope::Router => lives.distinct("__state_data").0,
                    };
                    (State::Bound(ty), Driver::Absent)
                }
            }
            None => (
                State::Empty(syn::parse2(quote::quote!(#ns_core::manifold::EmptyState))?),
                Driver::Absent,
            ),
        };
        if bound.is_some() {
            match scope {
                StateScope::Driver | StateScope::Value => driver = Driver::Present,
                StateScope::Router => {
                    return Err(syn::Error::new_spanned(
                        generics,
                        "router state bounds cannot bind a driver lifetime",
                    ));
                }
            }
        }
        let state_ty = state.ty();
        let mut family = types::Generics::new(generics);
        types::Lifetimes::collect_into(&mut family.lifetimes).visit_type(state_ty);
        family
            .lifetimes
            .retain(|lifetime| lifetime.ident.unraw() != "d");
        family.reserve().visit_type(state_ty);
        let mut routes = Vec::new();
        let mut mounts = Vec::new();
        files::flatten("", &[], entries, &mut routes, &mut mounts, &family);
        if !mounts.is_empty()
            && !(matches!(scope, StateScope::Driver) && matches!(driver, Driver::Present))
        {
            return Err(syn::Error::new_spanned(
                &name,
                "FILES requires application state with the driver lifetime `'_`",
            ));
        }
        let mut inline = false;
        let mut names = types::Names::default();
        let mut limits = types::Names::default();
        for (service, guards) in &routes {
            match &service.route.target {
                inputs::Target::Named(path) => names.visit_type_path(path),
                inputs::Target::Inline(closure) => {
                    family.reserve().visit_expr_closure(closure);
                    inline = true;
                }
            }
            for guard in guards {
                names.visit_type_path(guard);
            }
            match &service.route.kind {
                inputs::Kind::Async {
                    capacity: Some(capacity),
                    ..
                }
                | inputs::Kind::Stream {
                    capacity: Some(capacity),
                } => {
                    limits.visit_expr(capacity);
                }
                inputs::Kind::Sync
                | inputs::Kind::Async { capacity: None, .. }
                | inputs::Kind::Stream { capacity: None } => {}
            }
        }
        family.reserve().extend(&names);
        family.reserve().extend(&limits);
        let setup = (!matches!(scope, StateScope::Value) && inline)
            .then(|| (state.ty().clone(), family.clone()));
        if matches!(scope, StateScope::Driver) && setup.is_none() {
            let old_ty = state.ty().clone();
            let mut original = family;
            let [inferred, app] =
                original.idents(["__State", &format!("__{}Application", name.unraw())]);
            let mut ctors;
            (family, ctors) = original.project(names, limits);
            for params in [&mut family, &mut ctors] {
                params.parameters.push(syn::parse_quote!(#inferred));
            }
            if matches!(driver, Driver::Present) {
                original.include([syn::parse_quote!('d)]);
            }
            state = State::Declared {
                ty: syn::parse_quote!(#inferred),
                state: old_ty,
                generics: original,
                constructors: ctors,
                application: app,
            };
        }
        if matches!(scope, StateScope::Value) || setup.is_some() {
            let inferred = family.ident("__State");
            family.parameters.push(syn::parse_quote!(#inferred));
            let ty = syn::parse_quote!(#inferred);
            state = match setup {
                Some((source, generics)) => State::Setup {
                    ty,
                    source,
                    generics,
                },
                None => State::Value(ty),
            };
            driver = Driver::Present;
        }
        let specs = routes
            .into_iter()
            .enumerate()
            .map(|(index, (service, guards))| {
                build_route_entry(service, guards, scope, &family, index)
            })
            .collect::<syn::Result<Vec<_>>>()?;
        if specs.is_empty() {
            return Err(syn::Error::new_spanned(
                &name,
                "an application requires at least one route",
            ));
        }
        if specs.len() > u32::MAX as usize {
            return Err(syn::Error::new_spanned(
                &name,
                "an application route count must fit in u32",
            ));
        }
        if dual {
            if !matches!(state, State::Declared { .. }) || matches!(driver, Driver::Present) {
                return Err(syn::Error::new_spanned(
                    &name,
                    "dual requires declared worker state without a driver lifetime",
                ));
            }
            paths.h3.require()?;
        }
        let plan = Plan::new(&specs, mounts)?;

        Ok(Self {
            vis: Exports::new(vis, scope),
            dual,
            name,
            state,
            driver,
            state_generics: family,
            route_specs: specs,
            route_plan: plan,
        })
    }
}
