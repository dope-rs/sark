use syn::{ext::IdentExt, visit::Visit};

use crate::{
    app::{inputs, route},
    handler::names,
    runtime::paths::Paths,
    types,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Sync,
    Fiber,
    Stream,
    Duplex,
}

pub(super) enum Mode {
    Sync,
    Fiber {
        capacity: Option<syn::Expr>,
        body: inputs::Body,
        stream: bool,
    },
    Stream {
        capacity: Option<syn::Expr>,
    },
    Duplex,
}

pub(super) struct Entry {
    pub(super) route: syn::TypePath,
    pub(super) path: syn::LitStr,
    pub(super) method: route::Method,
    pub(super) upgrade: bool,
    pub(super) protocol: Option<syn::LitStr>,
    pub(super) guards: Vec<syn::TypePath>,
    pub(super) request: inputs::Request,
    pub(super) mode: Mode,
}

impl Entry {
    pub(in crate::app) fn schema(
        &self,
        paths: &Paths,
        state: &syn::Type,
        environment: &syn::Lifetime,
    ) -> proc_macro2::TokenStream {
        let route = &self.route;
        let core = &paths.core;
        let fiber = &paths.fiber;
        match self.mode {
            Mode::Sync | Mode::Stream { .. } =>
                quote::quote!(<#route as #core::manifold::Route<#state>>::Request),
            Mode::Fiber { .. } =>
                quote::quote!(<#route as #fiber::manifold::runtime::TaskRoute<'d, #state>>::Request),
            Mode::Duplex =>
                quote::quote!(<#route as #core::duplex::Route<#environment, #state>>::Request),
        }
    }
}

pub(super) enum State {
    Bound(syn::Type),
    Empty(syn::Type),
}

#[derive(Clone, Copy)]
pub(super) enum Driver {
    Absent,
    Present,
}

impl State {
    pub(super) const fn ty(&self) -> &syn::Type {
        match self {
            Self::Bound(ty) | Self::Empty(ty) => ty,
        }
    }
}

pub(super) struct Spec {
    pub(super) vis: syn::Visibility,
    pub(super) name: proc_macro2::Ident,
    pub(super) state: State,
    pub(super) driver: Driver,
    pub(super) state_generics: types::Generics,
    pub(super) route_specs: Vec<Entry>,
    pub(super) route_bounds: Vec<proc_macro2::TokenStream>,
    pub(super) route_plan: route::Plan,
}

#[derive(Clone, Copy)]
pub(super) enum StateScope {
    Driver,
    Router,
}

impl Spec {
    pub(in crate::app) fn prepared<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry> + Clone,
    ) -> (syn::Ident, proc_macro2::TokenStream) {
        let name = if entries.clone().any(|entry|
            matches!(entry.mode, Mode::Fiber { .. } | Mode::Duplex))
        {
            quote::format_ident!("{}Prepared", self.name)
        } else {
            quote::format_ident!("{}Head", self.name)
        };
        let arguments = self.request_scope(entries).application();
        let ty = quote::quote!(#name #arguments);
        (name, ty)
    }

    pub(in crate::app) fn request_scope<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> types::Generics {
        let mut scope = self.state_generics.clone();
        let mut driver = matches!(self.driver, Driver::Present);
        let mut environment = false;
        for entry in entries {
            driver |= matches!(entry.mode, Mode::Fiber { .. });
            environment |= matches!(entry.mode, Mode::Duplex);
        }
        if driver {
            scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
        }
        if environment {
            scope.include([self.state_generics.lifetime("env")]);
        }
        scope
    }

    pub(in crate::app) fn driver_scope<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> types::Generics {
        let mut scope = self.request_scope(entries);
        scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
        scope
    }

    pub(in crate::app) fn request_bounds<'a>(
        &self,
        paths: &Paths,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let core = &paths.core;
        let fiber = &paths.fiber;
        let state = self.state.ty();
        let environment = self.state_generics.lifetime("env");
        let clauses = &self.state_generics.predicates;
        let routes = entries.map(|entry| {
            let route = &entry.route;
            match &entry.mode {
                Mode::Sync | Mode::Stream { .. } =>
                    quote!(#route: #core::manifold::Route<#state>,),
                Mode::Fiber { body, .. } => {
                    let request = entry.schema(paths, state, &environment);
                    let body = super::serve::body_bound(paths, body, &request);
                    quote!(#route: #fiber::manifold::runtime::TaskRoute<'d, #state>, #body)
                }
                Mode::Duplex =>
                    quote!(#route: #core::duplex::Route<#environment, #state>,),
            }
        });
        quote!(#( #clauses, )* #( #routes )*)
    }

    pub(super) fn bounds(&mut self, paths: &Paths) {
        self.route_bounds = self
            .route_specs
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let captures = self.route_plan.capture_type(paths, index);
                build_route_bound(paths, &self.state_generics, entry, self.state.ty(), captures)
            })
            .collect();
    }

    pub(super) fn new(paths: &Paths, input: inputs::Input, scope: StateScope) -> syn::Result<Self> {
        let ns_core = &paths.core;
        let inputs::Input {
            vis,
            name,
            mut generics,
            state_ty,
            entries,
        } = input;
        if state_ty.is_none() && !generics.params.is_empty() {
            return Err(syn::Error::new_spanned(
                &generics,
                "state parameters require an application state type",
            ));
        }
        let bound = types::Generics::bind_driver(&mut generics);
        let (state, mut driver) = match state_ty {
            Some(state_ty) => {
                let lives = types::Lifetimes::new(&state_ty);
                if lives.driver(matches!(scope, StateScope::Driver))? {
                    (State::Bound(lives.anonymous("d")), Driver::Present)
                } else {
                    let ty = match scope {
                        StateScope::Driver => state_ty,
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
                StateScope::Driver => driver = Driver::Present,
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
        family.include(types::Lifetimes::new(state_ty).named());
        family
            .lifetimes
            .retain(|lifetime| lifetime.ident.unraw() != "d");
        family.reserve().visit_type(state_ty);
        let mut routes = Vec::new();
        Self::flatten("", &[], entries, &mut routes);
        for (service, guards) in &routes {
            let mut names = family.reserve();
            names.visit_type_path(&service.route.ty);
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
                    names.visit_expr(capacity);
                }
                inputs::Kind::Sync
                | inputs::Kind::Async { capacity: None, .. }
                | inputs::Kind::Stream { capacity: None } => {}
            }
        }
        let specs = routes
            .into_iter()
            .map(|(service, guards)| build_route_entry(service, guards, scope))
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
        let plan = route::Plan::new(&specs)?;

        Ok(Self {
            vis,
            name,
            state,
            driver,
            state_generics: family,
            route_specs: specs,
            route_bounds: Vec::new(),
            route_plan: plan,
        })
    }

    fn flatten(
        prefix: &str,
        guards: &[syn::TypePath],
        entries: Vec<inputs::Entry>,
        out: &mut Vec<(inputs::Service, Vec<syn::TypePath>)>,
    ) {
        for entry in entries {
            match entry {
                inputs::Entry::Service(service) => {
                    let mut service = *service;
                    service.path = syn::LitStr::new(
                        &format!("{prefix}{}", service.path.value()),
                        service.path.span(),
                    );
                    out.push((service, guards.to_vec()));
                }
                inputs::Entry::Scope {
                    prefix: path,
                    guards: added,
                    children,
                } => {
                    let path = format!("{prefix}{}", path.value());
                    let mut guards = guards.to_vec();
                    guards.extend(added);
                    Self::flatten(&path, &guards, children, out);
                }
            }
        }
    }
}

fn build_route_bound(
    paths: &Paths,
    generics: &types::Generics,
    entry: &Entry,
    state_ty: &syn::Type,
    captures: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let [environment, stream] = generics.lives(["env", "stream"]);
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let route = &entry.route;
    let guards = &entry.guards;
    let schema = entry.schema(paths, state_ty, &environment);
    let request = (!entry.request.any()).then(|| quote! {
        #schema: #http::request::Fields<Error = ::core::convert::Infallible>,
    });
    let path = if entry.request.path {
        quote! {
            <#schema as #core::route::Schema>::RawParams: #core::route::Params<Captures = #captures>,
        }
    } else {
        quote! { #schema: #core::route::Schema<RawParams = ()>, }
    };
    let header = (!entry.request.header).then(|| quote! {
        #schema: #http::request::Fields<Header = #http::request::Discard>,
    });
    let query = (!entry.request.query).then(|| quote! {
        #schema: #core::route::Schema<Query = #core::route::field::query::Discard>,
    });
    let upgrade = entry.upgrade.then(|| quote! {
        <#route as #core::duplex::Route<#environment, #state_ty>>::Session:
            #h1::wire::head::websocket::Upgrade,
    });
    let invoke = match &entry.mode {
        Mode::Sync => quote! {
            for<#stream> #route: #core::manifold::Route<
                #state_ty,
                Kind = #http::payload::response::dispatch::Sync,
                Stream<#stream> = #http::payload::response::dispatch::Never,
            >,
        },
        Mode::Fiber { body, stream, .. } => {
            let invoke = fiber_bound(paths, route, state_ty, *stream);
            let body = super::serve::body_bound(paths, body, &schema);
            quote!(#invoke #body)
        },
        Mode::Stream { .. } => {
            let (_, source) = store_stream(paths, route, state_ty);
            quote! {
                #route: #core::manifold::Route<
                    #state_ty, Kind = #http::payload::response::dispatch::Polled,
                >,
                #source
            }
        },
        Mode::Duplex => quote! {
            #route: #core::duplex::Route<#environment, #state_ty>,
            <#route as #core::duplex::Route<#environment, #state_ty>>::Session:
                #core::duplex::Session<'d>,
        },
    };
    quote! {
        #invoke
        <#schema as #core::route::Schema>::Head: #core::request::raw::Read<#schema>,
        #request
        #path
        #header
        #query
        #( #guards: #core::route::guard::Guard<#state_ty>, )*
        #upgrade
    }
}

pub(super) fn store_stream(
    paths: &Paths,
    route: &syn::TypePath,
    state: &syn::Type,
) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let ns_http = &paths.http;
    let ty = quote::quote!(<#route as #ns_core::manifold::Route<#state>>::Stream<'d>);
    let bound = quote::quote! {
        #ty: #ns_fiber::dope_fiber::abi::Stream<
            'd,
            Item: ::core::convert::TryInto<
                #ns_http::payload::response::dispatch::chunk::Chunk<'d>,
                Error: ::core::fmt::Debug,
            >,
        >,
    };
    (ty, bound)
}

pub(super) fn fiber_bound(
    paths: &Paths,
    route: &syn::TypePath,
    state: &syn::Type,
    stream: bool,
) -> proc_macro2::TokenStream {
    let fiber = &paths.fiber;
    let http = &paths.http;
    let dispatch = quote::quote!(#http::payload::response::dispatch);
    if stream {
        quote::quote! {
            #route: #fiber::manifold::runtime::TaskRoute<'d, #state>,
            <<#route as #fiber::manifold::runtime::TaskRoute<'d, #state>>::Output
                as #dispatch::Response<'d, 'd, #route>>::Stream:
                #fiber::dope_fiber::abi::Stream<
                    'd,
                    Item: ::core::convert::TryInto<
                        #dispatch::chunk::Chunk<'d>,
                        Error: ::core::fmt::Debug,
                    >,
                >,
        }
    } else {
        quote::quote! {
            #route: #fiber::manifold::runtime::TaskRoute<'d, #state,
                Output: #dispatch::Response<
                    'd, 'd, #route, Kind = #dispatch::Sync, Stream = #dispatch::Never,
                >,
            >,
        }
    }
}

fn build_route_entry(
    entry: inputs::Service,
    guards: Vec<syn::TypePath>,
    scope: StateScope,
) -> syn::Result<Entry> {
    use crate::app::route::Method;
    let path = entry.path;
    let (method, upgrade) = Method::parse(&entry.method)?;
    if entry.protocol.is_some() && method != Method::Connect {
        return Err(syn::Error::new_spanned(
            entry.protocol,
            "only CONNECT routes can name an extended protocol",
        ));
    }
    let route = names::route(entry.route.ty);
    if method == Method::Connect {
        if entry.protocol.is_none() && path.value() != "*" {
            return Err(syn::Error::new_spanned(
                &path,
                "classic CONNECT routes use the authority-form wildcard `*`",
            ));
        }
        if entry.protocol.is_some() && !path.value().starts_with('/') {
            return Err(syn::Error::new_spanned(
                &path,
                "extended CONNECT routes use an origin-form path beginning with `/`",
            ));
        }
    }
    let mode = if method == Method::Connect || upgrade {
        match (scope, entry.route.kind) {
            (StateScope::Driver, inputs::Kind::Sync) => Mode::Duplex,
            (StateScope::Router, inputs::Kind::Sync) => {
                return Err(syn::Error::new_spanned(
                    &route,
                    "fiber-free routers support synchronous routes only",
                ));
            }
            (
                StateScope::Driver | StateScope::Router,
                inputs::Kind::Async { capacity, body, .. },
            ) => {
                return Err(syn::Error::new_spanned(
                    capacity,
                    format!(
                        "CONNECT session construction is synchronous; async `{}` bodies and task capacity are invalid",
                        body.as_str(),
                    ),
                ));
            }
            (StateScope::Driver | StateScope::Router, inputs::Kind::Stream { capacity }) => {
                return Err(syn::Error::new_spanned(
                    capacity,
                    "CONNECT session construction is synchronous; stream capacity is invalid",
                ));
            }
        }
    } else {
        match (scope, entry.route.kind) {
            (StateScope::Driver | StateScope::Router, inputs::Kind::Sync) => Mode::Sync,
            (
                StateScope::Driver,
                inputs::Kind::Async {
                    capacity,
                    body,
                    stream,
                },
            ) => Mode::Fiber {
                capacity,
                body,
                stream,
            },
            (StateScope::Driver, inputs::Kind::Stream { capacity }) => Mode::Stream { capacity },
            (StateScope::Router, inputs::Kind::Async { capacity, body, .. }) => {
                return Err(syn::Error::new_spanned(
                    capacity,
                    format!(
                        "fiber-free routers do not support async `{}` body routes",
                        body.as_str()
                    ),
                ));
            }
            (StateScope::Router, inputs::Kind::Stream { capacity }) => {
                return Err(syn::Error::new_spanned(
                    capacity,
                    "fiber-free routers do not support stream routes",
                ));
            }
        }
    };
    Ok(Entry {
        route,
        path,
        method,
        upgrade,
        protocol: entry.protocol,
        guards,
        request: entry.request,
        mode,
    })
}
