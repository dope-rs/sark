use crate::{handler::inputs::Inputs, runtime::paths::Paths};

pub(super) mod args;
pub(crate) mod configs;
mod inputs;
pub(crate) mod names;

use proc_macro2::TokenStream;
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
        if let (Entry::Duplex, Some(request)) = (&entry, &args.request) {
            return Err(syn::Error::new_spanned(
                request,
                "duplex requires a request argument",
            ));
        }
        if let (Some(request), Some(_)) = (&args.request, &fun.sig.asyncness) {
            return Err(syn::Error::new_spanned(
                request,
                "async request must be a function argument",
            ));
        }
        fun.modifiers.require_empty()?;
        Inputs::validate(&fun.sig)?;
        if let syn::Safety::Unsafe(token) = &fun.sig.safety {
            return Err(syn::Error::new_spanned(
                token,
                "#[sark_gen::handler] does not support unsafe functions",
            ));
        }
        if !names::is_function_name(&fun.sig.ident) {
            return Err(syn::Error::new_spanned(
                &fun.sig.ident,
                "handler function names must use snake_case",
            ));
        }
        Ok(Self { fun, entry, args })
    }

    pub(super) fn expand(self, paths: &Paths, h1: crate::runtime::H1) -> syn::Result<TokenStream> {
        use crate::types::{Generics, Lifetimes};
        use inputs::{Body, Request, State, Timer};
        use syn::{FnArg, ReturnType};

        let ns_core = &paths.core;
        let ns_fiber = &paths.fiber;
        let Self {
            mut fun,
            entry,
            args: args::Args { request, target },
        } = self;
        let body_parameter = Body::take(&mut fun.sig.generics)?;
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
        if body_parameter.is_some() && !matches!(mode, Mode::Native) {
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
        let implicit = request.is_none()
            && !matches!(mode, Mode::Duplex)
            && fun.sig.inputs.first().is_none_or(|argument| {
                let FnArg::Typed(argument) = argument else {
                    return false;
                };
                match argument.ty.as_ref() {
                    syn::Type::Reference(_) => true,
                    syn::Type::Path(path) if matches!(mode, Mode::Task) => path
                        .path
                        .segments
                        .iter()
                        .any(|segment| !matches!(segment.arguments, syn::PathArguments::None)),
                    _ => false,
                }
            });
        let (arrow, output) = match &fun.sig.output {
            ReturnType::Type(arrow, ty) => (Some(*arrow), (**ty).clone()),
            ReturnType::Default => (None, syn::parse2(quote::quote!(()))?),
        };
        let output = match mode {
            Mode::Task => Lifetimes::new(&output).anonymous("d"),
            Mode::Native | Mode::Duplex => output,
        };
        let life = Lifetimes::new(&output);
        let input = Inputs::parse(&mut fun, request, implicit)?;
        let state_lt = match (mode, &input.request, &input.state) {
            (Mode::Duplex, Request::Argument { .. }, State::Argument { lifetime, .. }) => {
                lifetime.as_ref()
            }
            (Mode::Native | Mode::Task, _, _) => None,
            (Mode::Duplex, _, _) => {
                return Err(syn::Error::new_spanned(
                    &fun.sig.inputs,
                    "duplex constructors require request and state arguments",
                ));
            }
        };
        let req = match &input.request {
            Request::Declared(ty) | Request::Argument { ty, .. } => ty,
        };
        let source_state = match &input.state {
            State::Generic(ty) | State::Argument { ty, .. } => ty,
        };
        if body_parameter
            .as_ref()
            .is_some_and(|body| body.in_type(source_state))
        {
            return Err(syn::Error::new_spanned(
                source_state,
                "body type parameter cannot appear in state",
            ));
        }
        if matches!(mode, Mode::Task) && !life.is_within(&Lifetimes::new(source_state).named()) {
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
                let lives = Lifetimes::new(source_state);
                if lives.driver(true)? {
                    lives.anonymous("d")
                } else {
                    source_state.clone()
                }
            }
            Mode::Native | Mode::Duplex => {
                Lifetimes::new(source_state).distinct("__sark_state_data").0
            }
        };
        let mut generics = Generics::new(fun.sig.generics.clone());
        generics
            .lifetimes
            .retain(|lt| lt.ident.unraw() != "req" && lt.ident.unraw() != "d");
        if let Some(body) = &body_parameter {
            generics.parameters.retain(|parameter| {
                !matches!(parameter, syn::GenericParam::Type(parameter) if parameter.ident == body.ident)
            });
            generics.arguments.retain(
                |argument| !matches!(argument, syn::GenericArgument::Type(ty) if body.in_type(ty)),
            );
        }
        let mut body_bounds = Vec::new();
        generics.predicates.retain(|bound| {
            if body_parameter
                .as_ref()
                .is_some_and(|body| body.in_bound(bound))
            {
                body_bounds.push(bound.clone());
                false
            } else {
                true
            }
        });
        let state_lives = Lifetimes::new(&state).named();
        generics.include(state_lives.iter().cloned());
        generics.reserve().visit_signature(&fun.sig);
        generics.reserve().visit_type(&output);
        generics.reserve().visit_type(req);
        generics.predicates.retain(|bound| {
            let syn::WherePredicate::Lifetime(bound) = bound else {
                return true;
            };
            let invocation = |lt: &syn::Lifetime| {
                lt.ident.unraw() == "req"
                    || (lt.ident.unraw() == "d" && !matches!(mode, Mode::Task))
            };
            !invocation(&bound.lifetime) && !bound.bounds.iter().any(invocation)
        });
        let [borrow, env, out_req, out_d] = generics.lives(["a", "env", "__req", "__d"]);
        let [v_state, v_rqst] = generics.locals(["__sark_state", "__sark_request"]);
        let source_param = generics.ident("__SarkSource");
        let ranges_param = generics.ident("__SarkRanges");
        let body_param = body_parameter
            .as_ref()
            .map_or_else(|| generics.ident("__SarkBody"), |body| body.ident.clone());
        let retained_body = body_parameter
            .as_ref()
            .is_some_and(|body| body.in_type(&output));
        let lts = &generics.lifetimes;
        let params = &generics.parameters;
        let bounds = &generics.predicates;
        let task_lts = lts
            .iter()
            .filter(|lt| lt.ident.unraw() != "d")
            .collect::<Vec<_>>();
        let state_ty = match &input.state {
            State::Generic(_) => quote::quote!(__SarkState,),
            State::Argument { .. } => TokenStream::new(),
        };
        let impl_lts =
            if lts.is_empty() && params.is_empty() && matches!(input.state, State::Argument { .. })
            {
                TokenStream::new()
            } else {
                quote::quote!(<#(#lts,)* #(#params,)* #state_ty>)
            };
        let request = matches!(&input.request, Request::Argument { .. });
        let state_at = match &input.state {
            State::Argument { index, .. } => Some(*index),
            State::Generic(_) => None,
        };
        let success = if target.is_none() {
            crate::response::headers::success(paths, &marker, &mut fun.attrs, &generics)?
        } else {
            None
        };
        let metadata = attrs.map(|attrs| {
            configs::build(
                paths,
                &marker,
                &TokenStream::new(),
                matches!(mode, Mode::Native).then_some(&output),
                retained_body,
                &attrs,
                h1,
            )
        });
        let callable = fun.sig.ident.clone();
        let declaration = target.is_none().then(|| {
            quote::quote! {
                #vis struct #marker {}
                #vis use self::#marker as #callable;
            }
        });
        let name = match target {
            Some(target) => quote::quote!(#target),
            None => quote::quote!(#marker),
        };
        let definition;
        let outer = match mode {
            Mode::Native => {
                let driver = syn::Lifetime::new("'d", proc_macro2::Span::call_site());
                let req_out = life.response(&out_req, Some(&driver), &state_lives);
                let static_lifetime = syn::Lifetime::new("'static", proc_macro2::Span::call_site());
                let owned = life.response(&static_lifetime, None, &state_lives);
                let drive = life.response(&out_d, None, &state_lives);
                let http = &paths.http;
                let dispatch = quote::quote!(#http::payload::response::dispatch);
                let (kind, stream, bound) = if let Some(body) =
                    body_parameter.as_ref().filter(|_| retained_body)
                {
                    (
                        quote::quote!(#dispatch::Sync),
                        quote::quote!(#dispatch::Never),
                        body.response_bound(paths, &drive, &out_d, &quote::quote!(Self)),
                    )
                } else {
                    (
                        quote::quote!(<#owned as #dispatch::Response<'static, 'static, Self>>::Kind),
                        quote::quote!(<#drive as #dispatch::Response<#out_d, #out_d, Self>>::Stream),
                        quote::quote!(<#drive as #dispatch::Response<#out_d, #out_d, Self>>::Bound),
                    )
                };
                let raw = body_parameter.as_ref().map(|_| {
                    quote::quote! {
                        #body_param: #ns_core::body::Policy<'d, #ranges_param>,
                    }
                });
                let binding = if implicit {
                    quote::quote!(_)
                } else {
                    quote::quote!(#v_rqst)
                };
                let request_value = request.then(|| quote::quote!(#v_rqst,));
                let state_value = state_at.map(|_| quote::quote!(#v_state,));
                let discard =
                    (!implicit && !request).then(|| quote::quote!(::core::mem::drop(#v_rqst);));
                let call_body = (request || body_parameter.is_some())
                    .then(|| quote::quote!(#body_param, #ranges_param: Copy + 'd,));
                let call_source =
                    request.then(|| quote::quote!(#source_param: #http::request::Source + 'req,));
                let call_projection = request.then(|| {
                    quote::quote!(#req: #ns_core::route::Project<'d, #body_param, #ranges_param>,)
                });
                fun.sig.generics = syn::parse_quote!(
                    <'req, 'd, #(#task_lts,)* #(#params,)* #call_body #call_source>
                );
                fun.sig.generics.where_clause = Some(syn::parse_quote!(
                    where
                        'd: 'req,
                        #(#bounds,)*
                        #(#body_bounds,)*
                        #raw
                        #call_projection
                ));
                input.bind(
                    &mut fun,
                    syn::parse_quote!(<#req as #ns_core::route::Schema>::View<
                        'req, 'd, #source_param, #body_param
                    >),
                    syn::parse_quote!(&'req #state),
                    syn::parse_quote!(#ns_fiber::driver::schedule::clock::timer::Timer<'d>),
                );
                let call_output =
                    life.response(&syn::parse_quote!('req), Some(&driver), &state_lives);
                fun.sig.output = syn::parse_quote!(-> #call_output);
                let call = function(&fun);
                definition = quote::quote!(#fun);
                quote::quote! {
                    impl #impl_lts #ns_core::manifold::Route<#state> for #name
                    where #(#bounds,)*
                    {
                        type Request = #req;
                        type Kind = #kind;
                        type Stream<#out_d> = #stream;
                        type Bound<#out_d> = #bound;
                    }

                    impl<'d, #(#lts,)* #(#params,)* #state_ty #body_param,
                        #ranges_param: Copy + 'd>
                        #ns_core::manifold::Invoke<'d, #state, #body_param, #ranges_param> for #name
                    where
                        #(#bounds,)*
                        #(#body_bounds,)*
                        #raw
                        #req: #ns_core::route::Project<'d, #body_param, #ranges_param>,
                    {
                        type Response<#out_req> = #req_out
                        where 'd: #out_req, #state: #out_req;
                        #[inline(always)]
                        fn invoke<'req, #borrow, #source_param: #http::request::Source + 'req>(
                            #binding: <Self::Request as #ns_core::route::Schema>::View<
                                'req, 'd, #source_param, #body_param,
                            >,
                            #v_state: &#borrow #state,
                        ) -> Self::Response<'req>
                        where #borrow: 'req, 'd: 'req
                        {
                            #discard
                            #call(#request_value #state_value)
                        }
                    }
                }
            }
            Mode::Task => {
                let http = &paths.http;
                let dispatch = quote::quote!(#http::payload::response::dispatch);
                let normalization = quote::quote!(#ns_core::manifold::task::request);
                let static_lifetime = syn::Lifetime::new("'static", proc_macro2::Span::call_site());
                let owned = life.response(&static_lifetime, None, &state_lives);
                let driver = state_lives
                    .iter()
                    .find(|lifetime| lifetime.ident.unraw() == "d")
                    .unwrap_or(&out_d);
                let drive = life.response(&out_d, Some(driver), &state_lives);
                let inline_param = generics.ident("__SarkInline");
                let mode_param = generics.ident("__SarkNormalize");
                let helper = syn::Ident::new(
                    &names::encoded("__sark_body", &callable)
                        .to_string()
                        .to_lowercase(),
                    callable.span(),
                );
                let [raw, admitted, state_arg, timer_arg, value] =
                    generics.locals(["__input", "__request", "__state", "__timer", "__value"]);
                let patterns = fun
                    .sig
                    .inputs
                    .iter()
                    .map(|argument| match argument {
                        FnArg::Typed(argument) => Ok(argument.pat.clone()),
                        FnArg::Receiver(argument) => Err(syn::Error::new_spanned(
                            argument,
                            "handler arguments must be typed",
                        )),
                    })
                    .collect::<syn::Result<Vec<_>>>()?;
                let body = fun.block.stmts.clone();
                let state_value = state_at.map(|_| quote::quote!(#state_arg,));
                let state_parameter = state_at.map(|_| quote::quote!(#state_arg: &'req #state,));
                let has_timer = matches!(input.timer, Timer::Present);
                let timer_value = has_timer.then(|| quote::quote!(#timer_arg,));
                let timer_parameter = has_timer.then(|| {
                    quote::quote!(
                        #timer_arg: #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
                    )
                });
                let request_value = request.then(|| quote::quote!(#admitted,));
                let call_input = request.then(|| {
                    quote::quote!(
                        #inline_param: Copy + 'd, #ranges_param: Copy + 'd,
                    )
                });
                let call_args = params
                    .iter()
                    .map(|parameter| match parameter {
                        syn::GenericParam::Type(parameter) => {
                            let name = &parameter.ident;
                            quote::quote!(#name)
                        }
                        syn::GenericParam::Const(parameter) => {
                            let name = &parameter.ident;
                            quote::quote!({ #name })
                        }
                        syn::GenericParam::Lifetime(parameter) => quote::quote!(#parameter),
                    })
                    .collect::<Vec<_>>();
                let normal = quote::quote!(
                    #mode_param as #normalization::Normalize<'d, #req, #inline_param, #ranges_param>
                );
                let normalize = normalize(
                    paths,
                    &generics,
                    req,
                    &quote::quote!(#inline_param),
                    &quote::quote!(#ranges_param),
                    &syn::parse_quote!('d),
                    &quote::quote!(#mode_param),
                    &quote::quote!(#output),
                    &raw,
                    &admitted,
                );
                let reject = if implicit {
                    quote::quote!(::core::convert::Infallible)
                } else {
                    quote::quote!(#ns_core::route::Reject)
                };
                let source_mode = quote::quote!(
                    <#req as #ns_core::route::Own<'d, #inline_param, #ranges_param>>::Input
                );
                let conditional = fun
                    .attrs
                    .iter()
                    .filter(|attr| attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr"))
                    .cloned()
                    .collect::<Vec<_>>();
                let helper_definition = quote::quote! {
                    #(#conditional)*
                    fn #helper<'req, #(#task_lts,)* 'd, #(#params,)*
                        #inline_param: Copy + 'd, #ranges_param: Copy + 'd, #mode_param>(
                        #raw: <#normal>::Input, #state_parameter #timer_parameter
                    ) -> impl #ns_fiber::dope::core::executor::task::Fiber<
                        'd, Output = <#normal>::Output<#output>,
                    > + 'req
                    where
                        'd: 'req,
                        #(#bounds,)*
                        #mode_param: #normalization::Normalize<
                            'd, #req, #inline_param, #ranges_param,
                        > + 'req,
                        <#normal>::Input: 'req,
                        <#normal>::Fields: 'req,
                        <#normal>::Body: 'req,
                    {
                        #ns_fiber::dope_gen::fiber!('d, crate = #ns_fiber => async move {
                            #normalize
                            let #value: #output = async {
                                let (#(#patterns,)*) =
                                    (#request_value #state_value #timer_value);
                                #(#body)*
                            }.await;
                            <#normal>::success::<#output>(#value)
                        })
                    }
                };
                fun.sig.generics = syn::parse_quote!(
                    <'req, #(#task_lts,)* 'd, #(#params,)* #call_input>
                );
                fun.sig.generics.where_clause = Some(syn::parse_quote!(
                    where 'd: 'req, #(#bounds,)*
                ));
                input.bind(
                    &mut fun,
                    syn::parse_quote!(<#req as #ns_core::route::Own<
                        'd, #inline_param, #ranges_param
                    >>::Ready),
                    syn::parse_quote!(&'req #state),
                    syn::parse_quote!(#ns_fiber::driver::schedule::clock::timer::Timer<'d>),
                );
                for (index, argument) in fun.sig.inputs.iter_mut().enumerate() {
                    let FnArg::Typed(argument) = argument else {
                        continue;
                    };
                    let binding = if index == 0 && request {
                        &admitted
                    } else if state_at == Some(index) {
                        &state_arg
                    } else {
                        &timer_arg
                    };
                    argument.pat = Box::new(syn::parse_quote!(#binding));
                }
                let public_input = if request {
                    quote::quote!(#admitted)
                } else {
                    quote::quote!(())
                };
                let public_inline = if request {
                    quote::quote!(#inline_param)
                } else {
                    quote::quote!(())
                };
                let public_ranges = if request {
                    quote::quote!(#ranges_param)
                } else {
                    quote::quote!(())
                };
                fun.sig.asyncness = None;
                fun.sig.output = syn::parse_quote!(-> impl
                    #ns_fiber::dope::core::executor::task::Fiber<'d, Output = #output> + 'req
                );
                fun.block = Box::new(syn::parse_quote!({
                    self::#helper::<#(#call_args,)* #public_inline, #public_ranges, #normalization::Ready>(
                        #public_input, #state_value #timer_value
                    )
                }));
                definition = quote::quote!(#fun #helper_definition);
                quote::quote! {
                    impl #impl_lts #ns_core::manifold::Route<#state> for #name
                    where #(#bounds,)*
                    {
                        type Request = #req;
                        type Kind = <#owned as #dispatch::Response<'static, 'static, Self>>::Kind;
                        type Stream<#out_d> = <#drive as #dispatch::Response<#driver, #driver, Self>>::Stream;
                        type Bound<#out_d> = <#drive as #dispatch::Response<#driver, #driver, Self>>::Bound;
                    }
                    impl<#(#task_lts,)* 'd, #(#params,)* #state_ty
                        #inline_param: Copy + 'd, #ranges_param: Copy + 'd>
                        #ns_fiber::manifold::runtime::TaskRoute<'d, #state, #inline_param, #ranges_param>
                        for #name
                    where
                        #(#bounds,)*
                        Self: #ns_core::manifold::Route<#state, Request = #req>,
                        #output: #dispatch::Response<'d, 'd, Self, #ranges_param,
                            Kind = <Self as #ns_core::manifold::Route<#state>>::Kind,
                            Stream = <Self as #ns_core::manifold::Route<#state>>::Stream<'d>,
                            Bound = <Self as #ns_core::manifold::Route<#state>>::Bound<'d>>,
                    {
                        type Output = #output;
                        type Reject = #reject;

                        fn invoke_task<'req>(
                            (#raw, #state_arg, #timer_arg): (
                                #source_mode, &'req #state,
                                #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
                            ),
                        ) -> impl #ns_fiber::dope::core::executor::task::Fiber<
                            'd, Output = ::core::result::Result<Self::Output, Self::Reject>,
                        > + 'req
                        where 'd: 'req
                        {
                            self::#helper::<#(#call_args,)* #inline_param, #ranges_param, #source_mode>(
                                #raw, #state_value #timer_value
                            )
                        }

                        fn invoke_ready<'req>(
                            (#admitted, #state_arg, #timer_arg): (
                                <#req as #ns_core::route::Own<'d, #inline_param, #ranges_param>>::Ready,
                                &'req #state, #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
                            ),
                        ) -> impl #ns_fiber::dope::core::executor::task::Fiber<'d, Output = Self::Output> + 'req
                        where 'd: 'req
                        {
                            self::#helper::<#(#call_args,)* #inline_param, #ranges_param, #normalization::Ready>(
                                #admitted, #state_value #timer_value
                            )
                        }
                    }
                }
            }
            Mode::Duplex => {
                let http = &paths.http;
                let session = life.session(state_lt, &env.ident.to_string());
                fun.sig.generics = syn::parse_quote!(
                    <#env, 'req, 'd, #(#task_lts: #env,)* #(#params,)*
                        #source_param: #http::request::Source + 'req,
                        #body_param, #ranges_param: Copy + 'd>
                );
                fun.sig.generics.where_clause = Some(syn::parse_quote!(
                    where
                        'd: 'req + #env,
                        #(#bounds,)*
                        #state: #env,
                        #session: #env,
                        #req: #ns_core::route::Project<'d, #body_param, #ranges_param>,
                        #session: #ns_core::duplex::Session<'d>
                ));
                input.bind(
                    &mut fun,
                    syn::parse_quote!(<#req as #ns_core::route::Schema>::View<
                        'req, 'd, #source_param, #body_param
                    >),
                    syn::parse_quote!(&#env #state),
                    syn::parse_quote!(#ns_fiber::driver::schedule::clock::timer::Timer<'d>),
                );
                fun.sig.output = syn::parse_quote!(-> #session);
                let call = function(&fun);
                definition = quote::quote!(#fun);
                quote::quote! {
                    impl<#env, #(#lts: #env,)* #(#params,)*>
                        #ns_core::duplex::Route<#env, #state> for #name
                    where #(#bounds,)* #state: #env, #session: #env
                    {
                        type Request = #req;
                        type Session = #session;
                        #[inline(always)]
                        fn open<'req, 'd, #source_param: #http::request::Source + 'req,
                            #body_param, #ranges_param: Copy + 'd>(
                            #v_rqst: <Self::Request as #ns_core::route::Schema>::View<
                                'req, 'd, #source_param, #body_param,
                            >,
                            #v_state: &#env #state,
                        ) -> Self::Session
                        where
                            'd: 'req + #env,
                            Self::Request: #ns_core::route::Project<'d, #body_param, #ranges_param>,
                            Self::Session: #ns_core::duplex::Session<'d>
                        {
                            #call(#v_rqst, #v_state)
                        }
                    }
                }
            }
        };
        Ok(quote::quote! { #definition #declaration #metadata #success #outer })
    }
}

fn function(fun: &syn::ItemFn) -> TokenStream {
    let name = &fun.sig.ident;
    let arguments = fun
        .sig
        .generics
        .params
        .iter()
        .filter_map(|parameter| match parameter {
            syn::GenericParam::Lifetime(_) => None,
            syn::GenericParam::Type(parameter) => {
                let ident = &parameter.ident;
                Some(quote::quote!(#ident))
            }
            syn::GenericParam::Const(parameter) => {
                let ident = &parameter.ident;
                Some(quote::quote!({ #ident }))
            }
        })
        .collect::<Vec<_>>();
    if arguments.is_empty() {
        quote::quote!(self::#name)
    } else {
        quote::quote!(self::#name::<#(#arguments),*>)
    }
}

pub(crate) fn normalize(
    paths: &Paths,
    generics: &crate::types::Generics,
    req: &impl quote::ToTokens,
    inline: &TokenStream,
    ranges: &TokenStream,
    driver: &syn::Lifetime,
    mode: &TokenStream,
    output: &TokenStream,
    raw: &syn::Ident,
    admitted: &syn::Ident,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    let built = generics.lifetime("__sark_built");
    let [body_slot, body_owner, fields, id, result, error] = generics.locals([
        "__body_slot",
        "__body_owner",
        "__fields",
        "__id",
        "__result",
        "__error",
    ]);
    let normal = quote::quote!(#mode as #core::manifold::task::request::Normalize<
        #driver, #req, #inline, #ranges
    >);
    quote::quote! {
        let #admitted = #built: {
            let mut #body_slot = ::core::mem::MaybeUninit::<<#normal>::Body>::uninit();
            let (mut #body_owner, #fields, #id) = match <#normal>::start(
                #raw, #http::o3::mem::slot::raw::Vacant::new(&mut #body_slot),
            ) {
                Ok(::core::ops::ControlFlow::Break(#admitted)) => break #built #admitted,
                Ok(::core::ops::ControlFlow::Continue(#result)) => #result,
                Err(#error) => return <#normal>::failure::<#output>(#error),
            };
            let #result = <#normal>::wait(#body_owner.get_mut()).await;
            match <#normal>::finish(#body_owner, #fields, #result, #id) {
                Ok(#admitted) => #admitted,
                Err(#error) => return <#normal>::failure::<#output>(#error),
            }
        };
    }
}
