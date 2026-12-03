use std::iter;

use syn::{ext::IdentExt, punctuated::Punctuated, visit::Visit};

use crate::{
    app::{inputs, route},
    handler::configs::{self, Attrs},
    runtime::{H1, paths::Paths},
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
    Duplex {
        upgrade: bool,
    },
}

impl Mode {
    pub(super) const fn is_upgrade(&self) -> bool {
        matches!(self, Self::Duplex { upgrade: true })
    }
}

pub(super) struct Entry {
    pub(super) route: syn::TypePath,
    pub(super) inline: Option<Inline>,
    pub(super) path: syn::LitStr,
    pub(super) method: route::Method,
    pub(super) protocol: Option<syn::LitStr>,
    pub(super) guards: Vec<syn::TypePath>,
    pub(super) request: inputs::Request,
    pub(super) mode: Mode,
}

pub(super) struct Inline {
    pub(super) closure: syn::ExprClosure,
    pub(super) request: syn::Type,
    pub(super) marker: syn::Ident,
    pub(super) output: syn::Ident,
    pub(super) bound: syn::Ident,
    pub(super) attrs: Attrs,
}

impl Inline {
    pub(super) fn definition(&self, paths: &Paths, h1: H1) -> proc_macro2::TokenStream {
        use quote::quote;
        let core = &paths.core;
        let http = &paths.http;
        let marker = &self.marker;
        let bound = &self.bound;
        let request = &self.request;
        let target = quote!(#marker<#bound>);
        let metadata = configs::build(
            paths,
            &target,
            &quote!(<#bound>),
            None,
            false,
            &self.attrs,
            h1,
        );
        quote! {
            struct #marker<#bound>(::core::marker::PhantomData<#bound>);
            impl<__State, #bound: #core::o3::buffer::resident::bound::Bound + 'static>
                #core::manifold::Route<__State> for #target
            {
                type Request = #request;
                type Kind = #http::payload::response::dispatch::Sync;
                type Stream<'d> = #http::payload::response::dispatch::Never;
                type Bound<'d> = #bound;
            }
            #metadata
        }
    }

    pub(super) fn maker(
        &self,
        paths: &Paths,
        spec: &Spec,
        inline: &proc_macro2::TokenStream,
        ranges: &proc_macro2::TokenStream,
        driver: &syn::Lifetime,
        context: Option<&proc_macro2::TokenStream>,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let core = &paths.core;
        let fiber = &paths.fiber;
        let symbols = &spec.state_generics;
        let (state, env) = if spec.is_inferred() {
            (quote!(_), syn::parse_quote!('_))
        } else {
            let state = spec.state.ty();
            (quote!(#state), symbols.lifetime("env"))
        };
        let [admitted, state_v, timer_v] = symbols.locals(["__request", "__state", "__timer"]);
        let request = &self.request;
        let input = quote!(<#request as #core::route::Own<#driver, #inline, #ranges>>::Ready);
        let bindings = self
            .closure
            .inputs
            .iter()
            .zip([&admitted, &state_v, &timer_v])
            .map(|(pattern, value)| quote!(let #pattern = #value;));
        let body = &self.closure.body;
        let mut closure = self.closure.clone();
        closure.inputs = Punctuated::from_iter([syn::Pat::Type(syn::PatType {
            attrs: Vec::new(),
            pat: Box::new(syn::parse_quote!((#admitted, #state_v, #timer_v))),
            colon_token: Default::default(),
            ty: Box::new(syn::parse_quote!((
                #input, &#env #state,
                #fiber::dope::core::driver::schedule::clock::timer::Timer<#driver>,
            ))),
        })]);
        closure.body = Box::new(syn::parse_quote!({
            #(#bindings)*
            #body
        }));
        let business = match context {
            Some(context) => quote!((#context, #closure)),
            None => quote!(#closure),
        };
        quote!(#fiber::dope_gen::fiber!(#driver, crate = #fiber => #business))
    }
}

impl Entry {
    pub(in crate::app) fn schema(
        &self,
        paths: &Paths,
        state: &syn::Type,
        env: &syn::Lifetime,
    ) -> proc_macro2::TokenStream {
        if let Some(inline) = &self.inline {
            let request = &inline.request;
            return quote::quote!(#request);
        }
        let route = &self.route;
        let core = &paths.core;
        match self.mode {
            Mode::Sync | Mode::Stream { .. } | Mode::Fiber { .. } => {
                quote::quote!(<#route as #core::manifold::Route<#state>>::Request)
            }
            Mode::Duplex { .. } => {
                quote::quote!(<#route as #core::duplex::Route<#env, #state>>::Request)
            }
        }
    }
}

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
        let args = &params.arguments;
        let driver = matches!(self.driver, Driver::Present).then(|| quote!('d,));
        quote!(#name<#driver #(#lives,)* #(#args,)*>)
    }

    pub(super) fn is_inferred(&self) -> bool {
        matches!(self.state, State::Value(_) | State::Setup { .. })
    }

    pub(in crate::app) fn scope<'a>(
        &self,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> types::Generics {
        let entries = entries.collect::<Vec<_>>();
        let free = entries.iter().all(|entry| entry.inline.is_some())
            && !self.state_generics.referenced_by(
                entries
                    .iter()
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
            if let Some(inline) = &entry.inline {
                scope.include(types::Lifetimes::new(&inline.request).named());
            } else {
                scope.include(types::Lifetimes::new(&syn::Type::Path(entry.route.clone())).named());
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
        entries: impl Iterator<Item = &'a Entry>,
    ) -> types::Generics {
        let mut scope = self.scope(entries);
        scope.include([syn::Lifetime::new("'d", proc_macro2::Span::call_site())]);
        scope
    }

    pub(in crate::app) fn requests<'a>(
        &self,
        paths: &Paths,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> proc_macro2::TokenStream {
        self.scope_bounds(paths, &self.state_generics, entries)
    }

    pub(in crate::app) fn scope_bounds<'a>(
        &self,
        paths: &Paths,
        scope: &types::Generics,
        entries: impl Iterator<Item = &'a Entry>,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let core = &paths.core;
        let state = self.state.ty();
        let env = self.state_generics.lifetime("env");
        let clauses = &scope.predicates;
        let routes = entries.map(|entry| {
            if let Some(inline) = &entry.inline {
                let request = &inline.request;
                return quote!(#request: #core::route::Schema,);
            }
            let route = &entry.route;
            match &entry.mode {
                Mode::Sync | Mode::Stream { .. } | Mode::Fiber { .. } => {
                    quote!(#route: #core::manifold::Route<#state>,)
                }
                Mode::Duplex { .. } => quote!(#route: #core::duplex::Route<#env, #state>,),
            }
        });
        quote!(#( #clauses, )* #( #routes )*)
    }

    pub(in crate::app) fn invocations<'a>(
        &self,
        paths: &Paths,
        entries: impl Iterator<Item = &'a Entry>,
        inline: &proc_macro2::TokenStream,
        ranges: &proc_macro2::TokenStream,
        fresh: bool,
    ) -> proc_macro2::TokenStream {
        use quote::quote;
        let core = &paths.core;
        let state = self.state.ty();
        let env = self.state_generics.lifetime("env");
        let [value, frame, window] =
            self.state_generics
                .lives(["__input_value", "__input_frame", "__input_ranges"]);
        let bounds = entries.filter(|entry| !matches!(entry.mode, Mode::Fiber { .. })).map(|entry| {
            let route = &entry.route;
            let duplex = matches!(entry.mode, Mode::Duplex { .. });
            let request = entry.schema(paths, state, &env);
            let codec = quote!(<#request as #core::route::Schema>::Body);
            let bound = |lives: proc_macro2::TokenStream, input: proc_macro2::TokenStream| {
                let project = quote!(
                    for<#lives> #request: #core::route::Project<'d, #input, #ranges>,
                );
                if duplex {
                    project
                } else {
                    quote!(#project for<#lives> #route: #core::manifold::Invoke<'d, #state, #input, #ranges>,)
                }
            };
            let ready = if fresh || duplex {
                bound(quote!(#value, #frame), quote!(
                    &#value mut <#codec as #core::body::flow::raw::Buffer<'d>>::Ready<#frame>
                ))
            } else { proc_macro2::TokenStream::new() };
            let output = (!(duplex && (!fresh || entry.mode.is_upgrade()))).then(|| bound(
                quote!(#value), quote!(
                    &#value mut <#codec as #core::body::flow::raw::Buffer<'d>>::Output<#inline, #ranges>
                ),
            ));
            let ranged = (fresh && !entry.mode.is_upgrade()).then(|| bound(
                quote!(#value, #frame, #window), quote!(
                    &#value mut <#codec as #core::body::flow::raw::Buffer<'d>>::Ranged<#frame, #window, u32>
                ),
            ));
            quote! {
                #output
                #ready
                #ranged
            }
        });
        quote!(#(#bounds)*)
    }

    pub(in crate::app) fn decode(&self, paths: &Paths) -> proc_macro2::TokenStream {
        let requests = self.requests(paths, self.route_specs.iter());
        let heads = self.route_specs.iter().enumerate().map(|(index, entry)| {
            build_head_bound(
                paths,
                &self.state_generics,
                entry,
                self.state.ty(),
                self.route_plan.capture_type(paths, index),
            )
        });
        quote::quote!(#requests #( #heads )*)
    }

    pub(super) fn bounds(&mut self, paths: &Paths) {
        self.route_bounds = self
            .route_specs
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let captures = self.route_plan.capture_type(paths, index);
                build_route_bound(
                    paths,
                    &self.state_generics,
                    entry,
                    self.state.ty(),
                    captures,
                )
            })
            .collect();
    }

    pub(super) fn new(paths: &Paths, input: inputs::Input, scope: StateScope) -> syn::Result<Self> {
        let ns_core = &paths.core;
        let inputs::Input {
            grpc,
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
                if lives.driver(matches!(scope, StateScope::Driver | StateScope::Value))? {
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
        family.include(types::Lifetimes::new(state_ty).named());
        family
            .lifetimes
            .retain(|lifetime| lifetime.ident.unraw() != "d");
        family.reserve().visit_type(state_ty);
        let mut routes = Vec::new();
        Self::flatten("", &[], entries, &mut routes);
        for (service, guards) in &routes {
            let mut names = family.reserve();
            match &service.route.target {
                inputs::Target::Named(path) => names.visit_type_path(path),
                inputs::Target::Inline(closure) => names.visit_expr_closure(closure),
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
                    names.visit_expr(capacity);
                }
                inputs::Kind::Sync
                | inputs::Kind::Async { capacity: None, .. }
                | inputs::Kind::Stream { capacity: None } => {}
            }
        }
        let setup = (!matches!(scope, StateScope::Value)
            && routes
                .iter()
                .any(|(service, _)| matches!(service.route.target, inputs::Target::Inline(_))))
        .then(|| (state.ty().clone(), family.clone()));
        if matches!(scope, StateScope::Driver) && setup.is_none() {
            let old_ty = state.ty().clone();
            let mut original = family.clone();
            let inferred = family.ident("__State");
            let app = family.ident(&format!("__{}Application", name.unraw()));
            let types = routes
                .iter()
                .flat_map(|(service, guards)| {
                    let inputs::Target::Named(path) = &service.route.target else {
                        return Vec::new();
                    };
                    iter::once(syn::Type::Path(path.clone()))
                        .chain(guards.iter().cloned().map(syn::Type::Path))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            let limits = routes
                .iter()
                .filter_map(|(service, _)| match &service.route.kind {
                    inputs::Kind::Async { capacity, .. } | inputs::Kind::Stream { capacity } => {
                        capacity.as_ref()
                    }
                    inputs::Kind::Sync => None,
                })
                .collect::<Vec<_>>();
            let mut ctors = family.used_by(types.iter(), limits.iter().copied(), true);
            family = family.used_by(types.iter(), iter::empty(), false);
            for params in [&mut family, &mut ctors] {
                params.parameters.push(syn::parse_quote!(#inferred));
                params.arguments.push(syn::parse_quote!(#inferred));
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
            family.arguments.push(syn::parse_quote!(#inferred));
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
    let [env, stream] = generics.lives(["env", "stream"]);
    let core = &paths.core;
    let http = &paths.http;
    let h1 = &paths.h1;
    let route = &entry.route;
    let head = build_head_bound(paths, generics, entry, state_ty, captures);
    let upgrade = entry.mode.is_upgrade().then(|| {
        quote! {
            <#route as #core::duplex::Route<#env, #state_ty>>::Session:
                #h1::sark_ws::server::Upgrade,
        }
    });
    let invoke = if entry.inline.is_some() {
        proc_macro2::TokenStream::new()
    } else {
        match &entry.mode {
            Mode::Sync => quote! {
                for<#stream> #route: #core::manifold::Route<
                    #state_ty,
                    Kind = #http::payload::response::dispatch::Sync,
                    Stream<#stream> = #http::payload::response::dispatch::Never,
                >,
            },
            Mode::Fiber { .. } | Mode::Stream { .. } => task_bound(paths, entry, state_ty),
            Mode::Duplex { .. } => quote! {
                #route: #core::duplex::Route<#env, #state_ty>,
                <#route as #core::duplex::Route<#env, #state_ty>>::Session:
                    #core::duplex::Session<'d>,
            },
        }
    };
    quote! {
        #invoke
        #head
        #upgrade
    }
}

fn build_head_bound(
    paths: &Paths,
    generics: &types::Generics,
    entry: &Entry,
    state_ty: &syn::Type,
    captures: proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use quote::quote;
    let core = &paths.core;
    let http = &paths.http;
    let guards = &entry.guards;
    let schema = entry.schema(paths, state_ty, &generics.lifetime("env"));
    let request = (!entry.request.any()).then(|| {
        quote! {
            #schema: #http::request::Fields<Error = ::core::convert::Infallible>,
        }
    });
    let path = if entry.request.path {
        quote! {
            <#schema as #core::route::Schema>::RawParams: #core::route::Params<Captures = #captures>,
        }
    } else {
        quote! { #schema: #core::route::Schema<RawParams = ()>, }
    };
    let header = (!entry.request.header).then(|| {
        quote! {
            #schema: #http::request::Fields<Header = #http::request::Discard>,
        }
    });
    let query = (!entry.request.query).then(|| {
        quote! {
            #schema: #core::route::Schema<Query = #core::route::field::query::Discard>,
        }
    });
    quote! {
        <#schema as #core::route::Schema>::Head: #core::request::Read<#schema>,
        #request
        #path
        #header
        #query
        #( #guards: #core::route::guard::Guard<#state_ty>, )*
    }
}

pub(super) fn task_bound(
    paths: &Paths,
    entry: &Entry,
    state: &syn::Type,
) -> proc_macro2::TokenStream {
    let route = &entry.route;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let dispatch = quote::quote!(#http::payload::response::dispatch);
    if matches!(
        entry.mode,
        Mode::Stream { .. } | Mode::Fiber { stream: true, .. }
    ) {
        let kind = matches!(entry.mode, Mode::Stream { .. })
            .then(|| quote::quote!(, Kind = #dispatch::Polled));
        quote::quote! {
            #route: #core::manifold::Route<#state #kind>,
            <#route as #core::manifold::Route<#state>>::Stream<'d>:
                #fiber::dope::core::executor::task::Stream<
                    'd,
                    Item: ::core::convert::TryInto<
                        #dispatch::chunk::Chunk<'d>,
                        Error: ::core::fmt::Debug,
                    >,
                >,
        }
    } else {
        quote::quote! {
            #route: #core::manifold::Route<#state,
                Kind = #dispatch::Sync,
                Stream<'d> = #dispatch::Never,
            >,
        }
    }
}

fn build_route_entry(
    entry: inputs::Service,
    guards: Vec<syn::TypePath>,
    scope: StateScope,
    symbols: &types::Generics,
    index: usize,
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
    let (route, inline) = match entry.route.target {
        inputs::Target::Named(path) => (path, None),
        inputs::Target::Inline(mut closure) => {
            if closure.asyncness.is_none()
                || !matches!(entry.route.kind, inputs::Kind::Async { stream: false, .. })
            {
                return Err(syn::Error::new_spanned(
                    &closure,
                    "expected an async closure for a non-stream async route",
                ));
            }
            if !(2..=3).contains(&closure.inputs.len()) {
                return Err(syn::Error::new_spanned(
                    &closure.inputs,
                    "expected request, state, and optional timer inputs",
                ));
            }
            let Some(syn::Pat::Type(request)) = closure.inputs.first() else {
                return Err(syn::Error::new_spanned(
                    &closure.inputs,
                    "the request input needs its Rust request type",
                ));
            };
            let request = types::Lifetimes::new(&request.ty).anonymous("static");
            let attrs = Attrs::take(&mut closure.attrs)?;
            let marker = symbols.ident(&format!("__Route{index:04}"));
            let output = symbols.ident(&format!("__Output{index:04}"));
            let bound = symbols.ident(&format!("__Bound{index:04}"));
            let route = syn::parse_quote!(#marker<#bound>);
            (
                route,
                Some(Inline {
                    closure: *closure,
                    request,
                    marker,
                    output,
                    bound,
                    attrs,
                }),
            )
        }
    };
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
            (StateScope::Driver | StateScope::Value, inputs::Kind::Sync) => {
                Mode::Duplex { upgrade }
            }
            (StateScope::Router, inputs::Kind::Sync) => {
                return Err(syn::Error::new_spanned(
                    &route,
                    "fiber-free routers support synchronous routes only",
                ));
            }
            (
                StateScope::Driver | StateScope::Router | StateScope::Value,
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
            (
                StateScope::Driver | StateScope::Router | StateScope::Value,
                inputs::Kind::Stream { capacity },
            ) => {
                return Err(syn::Error::new_spanned(
                    capacity,
                    "CONNECT session construction is synchronous; stream capacity is invalid",
                ));
            }
        }
    } else {
        match (scope, entry.route.kind) {
            (StateScope::Driver | StateScope::Router | StateScope::Value, inputs::Kind::Sync) => {
                Mode::Sync
            }
            (
                StateScope::Driver | StateScope::Value,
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
            (StateScope::Driver | StateScope::Value, inputs::Kind::Stream { capacity }) => {
                Mode::Stream { capacity }
            }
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
        inline,
        path,
        method,
        protocol: entry.protocol,
        guards,
        request: entry.request,
        mode,
    })
}
