use proc_macro2::TokenStream;
use quote::quote;
use syn::{FnArg, Pat};

use std::mem;

use crate::{
    handler::{
        function,
        inputs::{Inputs, Request},
        user_lifetimes,
    },
    runtime::paths::Paths,
    types::Generics,
};

pub(super) fn expand(
    paths: &Paths,
    fun: &mut syn::ItemFn,
    input: &Inputs,
    generics: &Generics,
    name: &TokenStream,
    state: &syn::Type,
    output: &syn::Type,
) -> TokenStream {
    let ns_core = &paths.core;
    let ns_fiber = &paths.fiber;
    let http = &paths.http;
    let dispatch = quote!(#http::payload::response::dispatch);
    let req = &input.schema;
    let state_ty = input.state_param();
    let task_lts = user_lifetimes(generics);
    let call_lts = task_lts.clone();
    let params = &generics.parameters;
    let bounds = &generics.predicates;
    let [inline, ranges] = generics.idents(["__SarkInline", "__SarkRanges"]);
    let [admitted, context, timer] = generics.locals(["__request", "__state", "__timer"]);
    let args = input.arguments(&admitted, &context, &timer);
    let schema = matches!(input.request, Request::Argument)
        .then(|| quote!(#inline: Copy + 'd, #ranges: Copy + 'd,));
    fun.sig.generics = syn::parse_quote!(<'req, #(#call_lts,)* 'd, #(#params,)* #schema>);
    fun.sig.generics.where_clause = Some(syn::parse_quote!(where 'd: 'req, #(#bounds,)*));
    input.bind(
        fun,
        syn::parse_quote!(<#req as #ns_core::route::Own<'d, #inline, #ranges>>::Ready),
        syn::parse_quote!(&'req #state),
        syn::parse_quote!(#ns_fiber::driver::schedule::clock::timer::Timer<'d>),
    );
    let captures = fun
        .sig
        .inputs
        .iter()
        .map(|argument| match argument {
            FnArg::Typed(argument) => match &*argument.pat {
                Pat::Ident(pat) if pat.by_ref.is_none() && pat.subpat.is_none() => Some(&pat.ident),
                _ => None,
            },
            FnArg::Receiver(_) => None,
        })
        .collect::<Option<Vec<_>>>();
    let bindings = match captures {
        Some(captures) => quote!(let _ = (#(&#captures,)*);),
        None => {
            let values = args.iter().flatten();
            let patterns =
                fun.sig
                    .inputs
                    .iter_mut()
                    .zip(values.clone())
                    .filter_map(|(argument, name)| {
                        let FnArg::Typed(argument) = argument else {
                            return None;
                        };
                        Some(mem::replace(&mut *argument.pat, syn::parse_quote!(#name)))
                    });
            quote!(let (#(#patterns,)*) = (#(#values,)*);)
        }
    };
    fun.sig.asyncness = None;
    fun.sig.output = syn::parse_quote!(-> impl
        #ns_fiber::dope::core::executor::task::Fiber<'d, Output = #output> + 'req
    );
    let body = mem::take(&mut fun.block.stmts);
    *fun.block = syn::parse_quote!({
        #ns_fiber::dope_gen::fiber!('d, crate = #ns_fiber => async move {
            #bindings
            #(#body)*
        })
    });
    let call = function(fun);
    let values = args.iter().flatten();
    quote! {
        impl<#(#task_lts,)* 'd, #(#params,)* #state_ty
            #inline: Copy + 'd, #ranges: Copy + 'd>
            #ns_fiber::manifold::runtime::TaskRoute<'d, #state, #inline, #ranges>
            for #name
        where
            #(#bounds,)*
            Self: #ns_core::manifold::Route<#state, Request = #req>,
            #output: #dispatch::Emit<'d, 'd, Self, #ranges,
                Kind = <Self as #ns_core::manifold::Route<#state>>::Kind,
                Stream = <Self as #ns_core::manifold::Route<#state>>::Stream<'d>,
                Bound = <Self as #ns_core::manifold::Route<#state>>::Bound<'d>>,
        {
            type Output = #output;

            fn invoke_ready<'req>(
                (#admitted, #context, #timer): (
                    <#req as #ns_core::route::Own<'d, #inline, #ranges>>::Ready,
                    &'req #state, #ns_fiber::driver::schedule::clock::timer::Timer<'d>,
                ),
            ) -> impl #ns_fiber::dope::core::executor::task::Fiber<'d, Output = Self::Output> + 'req
            where 'd: 'req
            {
                #call(#(#values,)*)
            }
        }
    }
}
