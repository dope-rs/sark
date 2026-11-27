use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{serve, spec},
    runtime::paths::Paths,
};

pub(super) fn define(
    paths: &Paths,
    spec: &spec::Spec,
    fibers: &[(serve::Task<'_, '_>, &serve::Fiber<'_>)],
    ident: &syn::Ident,
) -> (TokenStream, TokenStream) {
    if fibers.is_empty() {
        return (TokenStream::new(), quote!(::core::convert::Infallible));
    }
    let scope = spec.request_scope(fibers.iter().map(|(task, _)| task.route.entry));
    let parameters = scope.declaration();
    let arguments = scope.application();
    let clauses = &scope.predicates;
    let writer_type = scope.ident("__CompletionWriter");
    let [writer, value, error] = scope.locals(["writer", "value", "error"]);
    let core = &paths.core;
    let http = &paths.http;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let mut variants = Vec::new();
    let mut bounds = Vec::new();
    let mut arms = Vec::new();
    for (task, _) in fibers {
        let variant = task.variant();
        let route = task.route();
        let output = task.fiber_output(paths, state);
        variants.push(quote!(#variant(#output),));
        bounds.push(quote! {
            #route: #fiber::manifold::runtime::TaskRoute<'d, #state>,
            <#route as #fiber::manifold::runtime::TaskRoute<'d, #state>>::Output:
                #http::payload::response::dispatch::Response<
                    'd, 'd, #route,
                    Stream = #http::payload::response::dispatch::Never,
                >,
        });
        arms.push(quote! {
            Self::#variant(#value) => match #value {
                Ok(#value) => (
                    <_ as #http::payload::response::dispatch::Response<
                        'd, 'd, #route,
                    >>::consume(#value, #writer),
                    #core::life::Outcome::Completed,
                ),
                Err(#error) => (
                    #http::payload::response::dispatch::Transaction::fixed(
                        #writer,
                        #core::route::Reject::status(#error.into()),
                        (),
                        #http::payload::fixed::Body::new(&[]),
                    ),
                    #core::life::Outcome::Rejected,
                ),
            },
        });
    }
    let definition = quote! {
        enum #ident #parameters
        where
            #( #clauses, )*
            #(#bounds)*
        {
            #(#variants)*
        }

        impl #parameters #core::manifold::task::response::Completion<'d>
            for #ident #arguments
        where
            #( #clauses, )*
            #(#bounds)*
        {
            fn consume<#writer_type>(self, #writer: #writer_type)
                -> (#writer_type::Done, #core::life::Outcome)
            where
                #writer_type: #http::payload::response::dispatch::Transaction<
                    'd, 'd, Stream = #http::payload::response::dispatch::Never,
                >,
            {
                match self { #(#arms)* }
            }
        }
    };
    (definition, quote!(#ident #arguments))
}
