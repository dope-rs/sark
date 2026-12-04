use syn::punctuated::Punctuated;

use std::iter;
use crate::{
    app::{inputs, route, spec::{Spec, StateScope}},
    handler::configs::{self, Attrs},
    runtime::{H1, paths::Paths},
    types,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app) enum Kind {
    Sync,
    Fiber,
    Stream,
    Duplex,
}

pub(in crate::app) enum Mode {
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
    pub(in crate::app) const fn is_upgrade(&self) -> bool {
        matches!(self, Self::Duplex { upgrade: true })
    }
}

pub(in crate::app) struct Entry {
    pub(in crate::app) route: syn::TypePath,
    pub(in crate::app) inline: Option<Inline>,
    pub(in crate::app) paths: (syn::LitStr, Vec<syn::LitStr>),
    pub(in crate::app) method: route::Method,
    pub(in crate::app) protocol: Option<syn::LitStr>,
    pub(in crate::app) guards: Vec<syn::TypePath>,
    pub(in crate::app) request: inputs::Request,
    pub(in crate::app) mode: Mode,
}

pub(in crate::app) struct Inline {
    pub(in crate::app) closure: syn::ExprClosure,
    pub(in crate::app) request: syn::Type,
    pub(in crate::app) marker: syn::Ident,
    pub(in crate::app) output: syn::Ident,
    pub(in crate::app) bound: syn::Ident,
    pub(in crate::app) attrs: Attrs,
}

impl Inline {
    pub(in crate::app) fn definition(&self, paths: &Paths, h1: H1) -> proc_macro2::TokenStream {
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

    pub(in crate::app) fn maker(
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

pub(super) fn build_route_bound(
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

pub(super) fn build_head_bound(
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

fn task_bound(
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

pub(super) fn build_route_entry(
    entry: inputs::Service,
    guards: Vec<syn::TypePath>,
    scope: StateScope,
    symbols: &types::Generics,
    index: usize,
) -> syn::Result<Entry> {
    use crate::app::route::Method;
    let paths = entry.paths;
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
        for path in iter::once(&paths.0).chain(&paths.1) {
            let raw = path.value();
            if entry.protocol.is_none() && raw != "*" {
                return Err(syn::Error::new_spanned(
                    path,
                    "classic CONNECT routes use the authority-form wildcard `*`",
                ));
            }
            if entry.protocol.is_some() && !raw.starts_with('/') {
                return Err(syn::Error::new_spanned(
                    path,
                    "extended CONNECT routes use an origin-form path beginning with `/`",
                ));
            }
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
        paths,
        method,
        protocol: entry.protocol,
        guards,
        request: entry.request,
        mode,
    })
}
