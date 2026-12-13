use proc_macro2::TokenStream;
use quote::quote;
use syn::Pat;

use std::mem;

use crate::{
    handler::{function, inputs::Inputs, user_lifetimes},
    runtime::paths::Paths,
    types::Generics,
};

pub(super) fn expand(
    paths: &Paths,
    fun: &mut syn::ItemFn,
    input: &mut Inputs<'_>,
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
    let [admitted, context, timer] = generics.idents(["__request", "__state", "__timer"]);
    let [request, ctx_arg, clock] = &mut input.typed;
    let args = [
        request.is_some().then_some(&admitted),
        ctx_arg.is_some().then_some(&context),
        clock.is_some().then_some(&timer),
    ];
    let schema = request.as_deref_mut().map(|arg| {
        *arg.ty = syn::parse_quote!(<#req as #ns_core::route::Own<'d, #inline, #ranges>>::Ready);
        quote!(#inline: Copy + 'd, #ranges: Copy + 'd,)
    });
    fun.sig.generics = syn::parse_quote!(<'req, #(#call_lts,)* 'd, #(#params,)* #schema>);
    fun.sig.generics.where_clause = Some(syn::parse_quote!(where 'd: 'req, #(#bounds,)*));
    if let Some(arg) = ctx_arg {
        *arg.ty = syn::parse_quote!(&'req #state);
    }
    let mut captures = [None; 3];
    let simple = input
        .typed
        .iter()
        .flatten()
        .zip(&mut captures)
        .all(|(arg, slot)| match &*arg.pat {
            Pat::Ident(pat) if pat.by_ref.is_none() && pat.subpat.is_none() => {
                *slot = Some(&pat.ident);
                true
            }
            _ => false,
        });
    let bindings = if simple {
        let captures = captures.into_iter().flatten();
        quote!(let _ = (#(&#captures,)*);)
    } else {
        let values = args.iter().flatten();
        let patterns = input
            .typed
            .iter_mut()
            .flatten()
            .zip(values.clone())
            .map(|(arg, name)| mem::replace(&mut *arg.pat, syn::parse_quote!(#name)));
        quote!(let (#(#patterns,)*) = (#(#values,)*);)
    };
    fun.sig.asyncness = None;
    fun.sig.output = syn::parse_quote!(-> impl
        #ns_fiber::dope_fiber::task::Fiber<'d, Output = #output> + 'req
    );
    let body = mem::take(&mut fun.block.stmts);
    *fun.block = syn::parse_quote!({
        use #ns_fiber::dope;
        #ns_fiber::fiber!('d => async move {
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
            ) -> impl #ns_fiber::dope_fiber::task::Fiber<'d, Output = Self::Output> + 'req
            where 'd: 'req
            {
                #call(#(#values,)*)
            }
        }
    }
}
