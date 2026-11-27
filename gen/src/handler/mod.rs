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
        use inputs::{Request, State, Timer};
        use syn::{FnArg, ReturnType};

        let ns_core = &paths.core;
        let ns_fiber = &paths.fiber;
        let Self {
            mut fun,
            entry,
            args: args::Args { request, target },
        } = self;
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
        let patterns = fun
            .sig
            .inputs
            .iter()
            .map(|arg| match arg {
                FnArg::Typed(arg) => Ok(&arg.pat),
                FnArg::Receiver(arg) => Err(syn::Error::new_spanned(
                    arg,
                    "handler arguments must be typed",
                )),
            })
            .collect::<syn::Result<Vec<_>>>()?;
        let success = if target.is_none() {
            crate::response::headers::success(paths, &marker, &mut fun.attrs, &generics)?
        } else {
            None
        };
        let metadata = attrs.map(|attrs| {
            configs::build(
                paths,
                &marker,
                matches!(mode, Mode::Native).then_some(&output),
                attrs,
                h1,
            )
        });
        let declaration = target
            .is_none()
            .then(|| quote::quote!(#vis struct #marker;));
        let name = match target {
            Some(target) => quote::quote!(#target),
            None => quote::quote!(#marker),
        };
        let body = &fun.block.stmts;
        let method_attrs = &fun.attrs;
        let outer = match mode {
            Mode::Native => {
                let req_out = life.response(&out_req, Some(&out_d), &state_lives);
                let static_lifetime = syn::Lifetime::new("'static", proc_macro2::Span::call_site());
                let owned = life.response(&static_lifetime, None, &state_lives);
                let drive = life.response(&out_d, None, &state_lives);
                let http = &paths.http;
                let binding = if implicit {
                    quote::quote!(_)
                } else {
                    quote::quote!(#v_rqst)
                };
                let request_value = request.then(|| quote::quote!(#v_rqst,));
                let state_value = state_at.map(|_| quote::quote!(#v_state,));
                let discard =
                    (!implicit && !request).then(|| quote::quote!(::core::mem::drop(#v_rqst);));
                quote::quote! {
                    impl #impl_lts #ns_core::manifold::Route<#state> for #name
                    where #(#bounds,)*
                    {
                        type Request = #req;
                        type Kind = <#owned as #http::payload::response::dispatch::Response<
                            'static, 'static, Self,
                        >>::Kind;
                        type Stream<#out_d> = <#drive as #http::payload::response::dispatch::Response<
                            #out_d, #out_d, Self,
                        >>::Stream;
                        type Response<#out_req, #out_d> = #req_out
                        where #out_d: #out_req, #state: #out_req;
                        #(#method_attrs)*
                        #[inline(always)]
                        fn invoke<'req, 'd, #borrow>(
                            #binding: <Self::Request as #ns_core::route::Project>::View<'req,'d>,
                            #v_state: &#borrow #state,
                        ) -> Self::Response<'req,'d>
                        where #borrow: 'req, 'd: 'req
                        {
                            #discard
                            let (#(#patterns,)*) = (#request_value #state_value);
                            #(#body)*
                        }
                    }
                }
            }
            Mode::Task => {
                let http = &paths.http;
                let built = generics.lifetime("__sark_built");
                let [
                    raw,
                    admitted,
                    state_arg,
                    timer_arg,
                    fields,
                    part,
                    error,
                    body_len,
                    result,
                ] = generics.locals([
                    "__input",
                    "__request",
                    "__state",
                    "__timer",
                    "__fields",
                    "__part",
                    "__error",
                    "__body_len",
                    "__result",
                ]);
                let [head, id, body_input, body_slot, body_owner] =
                    generics.locals(["__head", "__id", "__body", "__body_slot", "__body_owner"]);
                let rejected = generics.local("__rejected");
                let reject = if implicit {
                    quote::quote!(::core::convert::Infallible)
                } else {
                    quote::quote!(#ns_core::route::Reject)
                };
                let normalize = (!implicit).then(|| {
                    let own = quote::quote!(<#req as #ns_core::route::Own>);
                    let input_ty = quote::quote!(#ns_core::manifold::task::request::Input);
                    let codec_type = quote::quote!(#own::Codec<'d>);
                    let codec = quote::quote!(<#codec_type as #ns_core::body::Codec<'d>>);
                    let receiving = quote::quote!(#ns_core::body::Receiving<
                        'd, #codec_type, #ns_core::body::admit::Finished,
                        #codec::Parts,
                    >);
                    quote::quote! {
                        let #admitted = #built: {
                            let (#head, #id, #body_input) = match #raw {
                                #input_ty::Ready { request: #admitted } =>
                                    break #built #admitted,
                                #input_ty::Buffered { head: #head, id: #id, body: #body_input } =>
                                    (#head, #id, #body_input),
                            };
                            let mut #body_slot = ::core::mem::MaybeUninit::uninit();
                            let (mut #body_owner, #fields) = {
                                let #fields = match #own::fields(#head, #id) {
                                    ::core::result::Result::Ok(#fields) => #fields,
                                    ::core::result::Result::Err(#error) =>
                                        return ::core::result::Result::Err(#own::reject(#error)),
                                };
                                let #body_owner = match <#receiving>::buffered(
                                    #http::o3::mem::slot::Vacant::new(&mut #body_slot),
                                    #codec::context(#id),
                                    #body_input,
                                ) {
                                    ::core::result::Result::Ok(#body_owner) => #body_owner,
                                    ::core::result::Result::Err(#error) =>
                                        return ::core::result::Result::Err(#codec::reject_init(&#error)),
                                };
                                (#body_owner, #fields)
                            };
                            let #result = #body_owner.get_mut().await;
                            let #part = match #result {
                                ::core::result::Result::Ok(#part) => #part,
                                ::core::result::Result::Err(ref #error) => {
                                    let #rejected = #codec::reject(#error);
                                    ::core::mem::drop(#result);
                                    ::core::mem::drop(#fields);
                                    ::core::mem::drop(#body_owner);
                                    return ::core::result::Result::Err(#rejected);
                                }
                            };
                            let #body_len = #body_owner.len();
                            let #part = <#receiving>::finish_buffered(#body_owner, #part);
                            break #built #own::finish(#fields, #part, #body_len, #id);
                        };
                    }
                });
                let discard =
                    (!implicit && !request).then(|| quote::quote!(::core::mem::drop(#admitted);));
                let request_value = request.then(|| quote::quote!(#admitted,));
                let state_value = state_at.map(|_| quote::quote!(#state_arg,));
                let timer_value =
                    matches!(input.timer, Timer::Present).then(|| quote::quote!(#timer_arg,));
                let attrs = &fun.attrs;
                quote::quote! {
                    impl<#(#task_lts,)* 'd, #(#params,)* #state_ty>
                        #ns_fiber::manifold::runtime::TaskRoute<'d, #state> for #name
                    where #(#bounds,)*
                    {
                        type Request = #req;
                        type Output = #output;
                        type Reject = #reject;

                        #(#attrs)*
                        #[inline(always)]
                        fn invoke_task<'req>(
                            (#raw, #state_arg, #timer_arg): (
                                <Self::Request as #ns_core::route::Own>::Input<'d>,
                                &'req #state,
                                #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
                            ),
                        ) -> impl #ns_fiber::Fiber<'d, Output = ::core::result::Result<
                            Self::Output, Self::Reject,
                        >> + 'req
                        where 'd: 'req
                        {
                            #ns_fiber::dope_gen::fiber!('d, crate = #ns_fiber => async move {
                                #normalize
                                #discard
                                ::core::result::Result::Ok(async {
                                    let (#(#patterns,)*) =
                                        (#request_value #state_value #timer_value);
                                    #(#body)*
                                }.await)
                            })
                        }
                    }
                }
            }
            Mode::Duplex => {
                let session = life.session(state_lt, &env.ident.to_string());
                quote::quote! {
                    impl<#env, #(#lts: #env,)* #(#params,)*>
                        #ns_core::duplex::Route<#env, #state> for #name
                    where #(#bounds,)* #state: #env, #session: #env
                    {
                        type Request = #req;
                        type Session = #session;
                        #(#method_attrs)*
                        #[inline(always)]
                        fn open<'req,'d>(
                            #v_rqst: <Self::Request as #ns_core::route::Project>::View<'req,'d>,
                            #v_state: &#env #state,
                        ) -> Self::Session
                        where 'd: 'req + #env, Self::Session: #ns_core::duplex::Session<'d>
                        {
                            let (#(#patterns,)*) = (#v_rqst, #v_state);
                            #(#body)*
                        }
                    }
                }
            }
        };
        Ok(quote::quote! { #declaration #metadata #success #outer })
    }
}
