use std::collections::BTreeMap;

use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::route::{
        self,
        plan::{Param, Plan, Target},
    },
    runtime::paths::Paths,
};

pub(super) fn parse(path: &syn::LitStr, rest: &str) -> syn::Result<(Target, Vec<Param>)> {
    let mut segments = Vec::new();
    for literal in rest.split_terminator('/') {
        if literal.is_empty() || literal.starts_with(':') {
            return Err(syn::Error::new_spanned(
                path,
                "FILES requires a prefix of literal path segments",
            ));
        }
        segments.push(route::Seg::Literal(literal.as_bytes().to_vec()));
    }
    let file = Param {
        name: "file".to_owned(),
        depth: segments.len(),
    };
    Ok((Target::Mount(segments), vec![file]))
}

pub(super) fn emit(
    plan: &Plan,
    paths: &Paths,
    [state, tail, target, end, proto, only]: [&syn::Ident; 6],
    choice: &syn::Ident,
    variants: &[&syn::Ident],
) -> TokenStream {
    if plan.mounts.is_empty() {
        return TokenStream::new();
    }
    let mut states = BTreeMap::<_, Vec<_>>::new();
    for (id, state) in plan.machine.states.iter().enumerate() {
        if state.mounts[0].is_some() {
            states.entry(state.mounts).or_default().push(id);
        }
    }
    let core = &paths.core;
    let http = &paths.http;
    let arms = states.into_iter().map(|(mounts, ids)| {
        let choices = mounts.into_iter().flatten().map(|index| {
            let route = plan.route(index);
            let start = route.path.value().trim_end_matches('/').len() + 1;
            let capture = quote!([#core::route::PathCapture::new(#target, #start..#end)?].into());
            let result = route.matched(choice, variants, end, capture);
            quote!(if #start < #end { #result })
        });
        quote! {
            #(#ids)|* if #proto.is_none() => {
                let #end = if #only {
                    #target.len()
                } else {
                    match #http::field::scan::Match::find(b'?', #tail) {
                        ::core::option::Option::Some(found) => #target.len() - found.tail().len(),
                        ::core::option::Option::None => #target.len(),
                    }
                };
                #(#choices)*
            }
        }
    });
    quote! {
        match #state { #(#arms,)* _ => {} }
    }
}
