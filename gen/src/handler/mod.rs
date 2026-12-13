use crate::{handler::inputs::Inputs, response::headers, runtime::paths::Paths};

pub(super) mod args;
pub(crate) mod configs;
mod inputs;
pub(crate) mod names;
mod task;

use proc_macro2::TokenStream;
use std::mem;
use syn::{ext::IdentExt, visit::Visit};

pub(super) enum Entry {
    Handler,
    Duplex,
}

#[derive(Clone, Copy)]
enum Mode {
    Native,
    Task,
    Duplex,
}

pub(super) struct Handler {
    fun: syn::ItemFn,
    entry: Entry,
    args: args::Args,
}

impl Handler {
    pub(super) fn new(args: args::Args, fun: syn::ItemFn, entry: Entry) -> syn::Result<Self> {
        if let (Entry::Duplex, args::Args::Request(request)) = (&entry, &args) {
            return Err(syn::Error::new_spanned(
                request,
                "duplex requires a request argument",
            ));
        }
        if let (args::Args::Request(request), Some(_)) = (&args, &fun.sig.asyncness) {
            return Err(syn::Error::new_spanned(
                request,
                "async request must be a function argument",
            ));
        }
        fun.modifiers.require_empty()?;
        Inputs::validate(&fun.sig)?;
        if let syn::Safety::Unsafe(token) = &fun.sig.safety {
            return Err(syn::Error::new_spanned(token, "expected a safe function"));
        }
        if !names::is_function_name(&fun.sig.ident) {
            return Err(syn::Error::new_spanned(
                &fun.sig.ident,
                "handler function names must use snake_case",
            ));
        }
        Ok(Self { fun, entry, args })
    }

    pub(super) fn expand(
        self,
        paths: &Paths,
        h1: crate::runtime::H1<'_>,
    ) -> syn::Result<TokenStream> {
        use crate::types::{Generics, Lifetimes};
        use inputs::{Body, Request, State};
        use syn::ReturnType;

        let ns_core = &paths.core;
        let Self {
            mut fun,
            entry,
            args,
        } = self;
        let (request, target) = match args {
            args::Args::Signature => (None, None),
            args::Args::Request(request) => (Some(request), None),
            args::Args::Target(target) => (None, Some(target)),
        };
        let body = Body::take(&mut fun.sig.generics)?;
        let marker = names::marker(&fun.sig.ident);
        let vis = fun.vis.clone();
        let mode = match (entry, fun.sig.asyncness.as_ref()) {
            (Entry::Handler, None) => Mode::Native,
            (Entry::Handler, Some(_)) => Mode::Task,
            (Entry::Duplex, None) => Mode::Duplex,
            (Entry::Duplex, Some(token)) => {
                return Err(syn::Error::new_spanned(
                    token,
                    "duplex session construction must be synchronous",
                ));
            }
        };
        if body.is_some() && !matches!(mode, Mode::Native) {
            return Err(syn::Error::new_spanned(
                &fun.sig.generics,
                "body type parameters require a synchronous handler",
            ));
        }
        if target.is_some() && !matches!(mode, Mode::Task) {
            return Err(syn::Error::new_spanned(
                &fun.sig,
                "impl target requires an async handler",
            ));
        }
        let attrs = if target.is_some() {
            if let Some(attr) = fun.attrs.iter().find(|attr| {
                [
                    "gzip",
                    "max_body",
                    "skip",
                    "status",
                    "header",
                    "header_static",
                ]
                .iter()
                .any(|name| attr.path().is_ident(name))
            }) {
                return Err(syn::Error::new_spanned(
                    attr,
                    "impl target cannot redefine route metadata",
                ));
            }
            None
        } else {
            Some(configs::Attrs::take(&mut fun.attrs)?)
        };
        if attrs.as_ref().is_some_and(|attrs| attrs.required_gzip) {
            if !matches!(mode, Mode::Native) {
                return Err(syn::Error::new_spanned(
                    &fun.sig,
                    "#[gzip(required)] requires a synchronous response handler",
                ));
            }
            if matches!(h1, crate::runtime::H1::Missing) {
                return Err(syn::Error::new_spanned(
                    &fun.sig,
                    "#[gzip(required)] requires sark-h1",
                ));
            }
        }
        let (arrow, output) = match &fun.sig.output {
            ReturnType::Type(arrow, ty) => (Some(*arrow), (**ty).clone()),
            ReturnType::Default => (None, syn::parse2(quote::quote!(()))?),
        };
        let output = match mode {
            Mode::Task => Lifetimes::new(&output).anonymous("d"),
            Mode::Native | Mode::Duplex => output,
        };
        let life = Lifetimes::new(&output);
        let mut args = mem::take(&mut fun.sig.inputs);
        let (mut input, extra) = Inputs::parse(args.iter_mut(), request, mode)?;
        if let [_, _, Some(timer)] = &mut input.typed {
            if !matches!(mode, Mode::Task) {
                return Err(syn::Error::new_spanned(
                    &args,
                    "timer argument is only valid on async handlers",
                ));
            }
            let fiber = &paths.fiber;
            *timer.ty = syn::parse_quote!(#fiber::driver::schedule::clock::timer::Timer<'d>);
        }
        if extra {
            return Err(syn::Error::new_spanned(
                &args,
                "handler accepts request, state, and timer at most once",
            ));
        }
        let state_lt = match (mode, &input.request, &input.state) {
            (Mode::Duplex, Request::Argument, State::Argument { lifetime, .. }) => {
                lifetime.as_ref()
            }
            (Mode::Native | Mode::Task, _, _) => None,
            (Mode::Duplex, _, _) => {
                return Err(syn::Error::new_spanned(
                    &args,
                    "duplex constructors require request and state arguments",
                ));
            }
        };
        let req = &input.schema;
        let declared = match &input.state {
            State::Generic(ty) | State::Argument { ty, .. } => ty,
        };
        if body.as_ref().is_some_and(|body| body.is_in_type(declared)) {
            return Err(syn::Error::new_spanned(
                declared,
                "body type parameter cannot appear in state",
            ));
        }
        if matches!(mode, Mode::Task) && !life.is_within(&Lifetimes::new(declared).named()) {
            let message = "async handler responses must retain driver or named state lifetimes";
            return Err(match arrow {
                Some(arrow) => syn::Error::new_spanned(arrow, message),
                None => syn::Error::new_spanned(&fun.sig.ident, message),
            });
        }
        if Generics::bind_driver(&mut fun.sig.generics).is_some() && !matches!(mode, Mode::Task) {
            return Err(syn::Error::new_spanned(
                &fun.sig.generics,
                "driver placeholders in state bounds require an async handler",
            ));
        }
        let state = match mode {
            Mode::Task => {
                let lives = Lifetimes::new(declared);
                if lives.driver()? {
                    lives.anonymous("d")
                } else {
                    declared.clone()
                }
            }
            Mode::Native | Mode::Duplex => Lifetimes::new(declared).distinct("__sark_state_data").0,
        };
        let mut generics = Generics::new(fun.sig.generics.clone());
        generics
            .lifetimes
            .retain(|lt| lt.ident.unraw() != "req" && lt.ident.unraw() != "d");
        let clauses = if let Some(body) = &body {
            generics.parameters.retain(|param| {
                !matches!(param, syn::GenericParam::Type(param) if param.ident == body.ident)
            });
            generics
                .predicates
                .extract_if(.., |bound| body.is_in_bound(bound))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let regions = Lifetimes::new(&state).named();
        generics.include(regions.iter().cloned());
        generics.reserve().visit_signature(&fun.sig);
        for arg in input.typed.iter().flatten() {
            generics.reserve().visit_pat_type(arg);
        }
        generics.reserve().visit_type(&output);
        generics.reserve().visit_type(req);
        generics.predicates.retain(|bound| {
            let syn::WherePredicate::Lifetime(bound) = bound else {
                return true;
            };
            let is_call = |lt: &syn::Lifetime| {
                lt.ident.unraw() == "req"
                    || (lt.ident.unraw() == "d" && !matches!(mode, Mode::Task))
            };
            !is_call(&bound.lifetime) && !bound.bounds.iter().any(is_call)
        });
        let retained = body.as_ref().filter(|body| body.is_in_type(&output));
        let lts = &generics.lifetimes;
        let params = &generics.parameters;
        let bounds = &generics.predicates;
        let state_ty = input.state_param();
        let success = if target.is_none() {
            headers::success(paths, &marker, &mut fun.attrs, &generics)?
        } else {
            None
        };
        let metadata = attrs.map(|attrs| {
            configs::build(
                paths,
                &marker,
                &TokenStream::new(),
                matches!(mode, Mode::Native).then_some(&output),
                retained.is_some(),
                &attrs,
            )
        });
        let callable = fun.sig.ident.clone();
        let item = target.is_none().then(|| {
            quote::quote! {
                #vis struct #marker {}
                #vis use self::#marker as #callable;
            }
        });
        let name = match target {
            Some(target) => quote::quote!(#target),
            None => quote::quote!(#marker),
        };
        let route = if matches!(mode, Mode::Duplex) {
            TokenStream::new()
        } else {
            let out_d = generics.lifetime("__d");
            let impl_lts = if lts.is_empty()
                && params.is_empty()
                && matches!(input.state, State::Argument { .. })
            {
                TokenStream::new()
            } else {
                quote::quote!(<#(#lts,)* #(#params,)* #state_ty>)
            };
            let driver = regions
                .iter()
                .find(|lifetime| matches!(mode, Mode::Task) && lifetime.ident.unraw() == "d")
                .unwrap_or(&out_d);
            let http = &paths.http;
            let dispatch = quote::quote!(#http::payload::response::dispatch);
            let drive = life.response(&out_d, Some(driver), &regions);
            let (kind, stream, bound) = if let Some(body) = retained {
                (
                    quote::quote!(#dispatch::Sync),
                    quote::quote!(#dispatch::Never),
                    body.bound(paths, &drive, &out_d, &quote::quote!(Self)),
                )
            } else {
                let owned = life.response(&syn::parse_quote!('static), None, &regions);
                (
                    quote::quote!(<#owned as #dispatch::Emit<'static, 'static, Self>>::Kind),
                    quote::quote!(<#drive as #dispatch::Emit<#driver, #driver, Self>>::Stream),
                    quote::quote!(<#drive as #dispatch::Emit<#driver, #driver, Self>>::Bound),
                )
            };
            quote::quote! {
                impl #impl_lts #ns_core::manifold::Route<#state> for #name
                where #(#bounds,)*
                {
                    type Request = #req;
                    type Kind = #kind;
                    type Stream<#out_d> = #stream;
                    type Bound<#out_d> = #bound;
                }
            }
        };
        let outer = if matches!(mode, Mode::Task) {
            task::expand(
                paths, &mut fun, &mut input, &generics, &name, &state, &output,
            )
        } else {
            let [v_state, v_rqst] = generics.idents(["__sark_state", "__sark_request"]);
            let source = generics.ident("__SarkSource");
            let ranges = generics.ident("__SarkRanges");
            let body_ty = body
                .as_ref()
                .map_or_else(|| generics.ident("__SarkBody"), |body| body.ident.clone());
            let task_lts = user_lifetimes(&generics);
            let http = &paths.http;
            let env = if matches!(mode, Mode::Native) {
                syn::parse_quote!('req)
            } else {
                generics.lifetime("env")
            };
            let [request, context, _] = input.typed;
            if let Some(arg) = request {
                *arg.ty = syn::parse_quote!(<#req as #ns_core::route::Schema>::View<
                    'req, 'd, #source, #body_ty
                >);
            }
            if let Some(arg) = context {
                *arg.ty = syn::parse_quote!(&#env #state);
            }
            if matches!(mode, Mode::Native) {
                let request = matches!(input.request, Request::Argument);
                let [borrow, out_req] = generics.lives(["a", "__req"]);
                let driver = syn::parse_quote!('d);
                let req_out = life.response(&out_req, Some(&driver), &regions);
                let raw = body.is_some().then(|| {
                    quote::quote! {
                        #body_ty: #ns_core::body::Policy<'d, #ranges>,
                    }
                });
                let binding = if matches!(input.request, Request::Implicit) {
                    quote::quote!(_)
                } else {
                    quote::quote!(#v_rqst)
                };
                let req_arg = request.then(|| quote::quote!(#v_rqst,));
                let env_arg =
                    matches!(input.state, State::Argument { .. }).then(|| quote::quote!(#v_state,));
                let discard = matches!(input.request, Request::Declared).then(|| {
                    let declared = generics.ident("__sark_declared_request");
                    quote::quote!({ let #declared = #v_rqst; })
                });
                let raw_args = (request || body.is_some())
                    .then(|| quote::quote!(#body_ty, #ranges: Copy + 'd,));
                let src_arg =
                    request.then(|| quote::quote!(#source: #http::request::Source + 'req,));
                let project = request
                    .then(|| quote::quote!(#req: #ns_core::route::Project<'d, #body_ty, #ranges>,));
                fun.sig.generics = syn::parse_quote!(
                    <'req, 'd, #(#task_lts,)* #(#params,)* #raw_args #src_arg>
                );
                fun.sig.generics.where_clause = Some(syn::parse_quote!(
                    where
                        'd: 'req,
                        #(#bounds,)*
                        #(#clauses,)*
                        #raw
                        #project
                ));
                let result = life.response(&syn::parse_quote!('req), Some(&driver), &regions);
                fun.sig.output = syn::parse_quote!(-> #result);
                let call = function(&fun);
                quote::quote! {
                    impl<'d, #(#lts,)* #(#params,)* #state_ty #body_ty,
                        #ranges: Copy + 'd>
                        #ns_core::manifold::Invoke<'d, #state, #body_ty, #ranges> for #name
                    where
                        #(#bounds,)*
                        #(#clauses,)*
                        #raw
                        #req: #ns_core::route::Project<'d, #body_ty, #ranges>,
                    {
                        type Response<#out_req> = #req_out
                        where 'd: #out_req, #state: #out_req;
                        fn invoke<'req, #borrow, #source: #http::request::Source + 'req>(
                            #binding: <Self::Request as #ns_core::route::Schema>::View<
                                'req, 'd, #source, #body_ty,
                            >,
                            #v_state: &#borrow #state,
                        ) -> Self::Response<'req>
                        where #borrow: 'req, 'd: 'req
                        {
                            #discard
                            #call(#req_arg #env_arg)
                        }
                    }
                }
            } else {
                let session = life.session(state_lt, &env.ident);
                fun.sig.generics = syn::parse_quote!(
                    <#env, 'req, 'd, #(#task_lts: #env,)* #(#params,)*
                        #source: #http::request::Source + 'req,
                        #body_ty, #ranges: Copy + 'd>
                );
                fun.sig.generics.where_clause = Some(syn::parse_quote!(
                    where
                        'd: 'req + #env,
                        #(#bounds,)*
                        #state: #env,
                        #session: #env,
                        #req: #ns_core::route::Project<'d, #body_ty, #ranges>,
                        #session: #ns_core::duplex::Session<'d>
                ));
                fun.sig.output = syn::parse_quote!(-> #session);
                let call = function(&fun);
                quote::quote! {
                    impl<#env, #(#lts: #env,)* #(#params,)*>
                        #ns_core::duplex::Route<#env, #state> for #name
                    where #(#bounds,)* #state: #env, #session: #env
                    {
                        type Request = #req;
                        type Session = #session;
                        fn open<'req, 'd, #source: #http::request::Source + 'req,
                            #body_ty, #ranges: Copy + 'd>(
                            #v_rqst: <Self::Request as #ns_core::route::Schema>::View<
                                'req, 'd, #source, #body_ty,
                            >,
                            #v_state: &#env #state,
                        ) -> Self::Session
                        where
                            'd: 'req + #env,
                            Self::Request: #ns_core::route::Project<'d, #body_ty, #ranges>,
                            Self::Session: #ns_core::duplex::Session<'d>
                        {
                            #call(#v_rqst, #v_state)
                        }
                    }
                }
            }
        };
        fun.sig.inputs = args;
        Ok(quote::quote! { #fun #item #metadata #success #route #outer })
    }
}

fn user_lifetimes(
    generics: &crate::types::Generics,
) -> impl Iterator<Item = &syn::Lifetime> + Clone {
    generics
        .lifetimes
        .iter()
        .filter(|lt| lt.ident.unraw() != "d")
}

fn function(fun: &syn::ItemFn) -> TokenStream {
    let name = &fun.sig.ident;
    let args = crate::types::arguments(&fun.sig.generics.params);
    if args.is_empty() {
        quote::quote!(self::#name)
    } else {
        quote::quote!(self::#name::<#args>)
    }
}
