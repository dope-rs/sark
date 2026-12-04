use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{route::Method, serve, spec},
    runtime::paths::Paths,
};

pub(super) fn is_scalar(entry: &spec::Entry) -> bool {
    entry.guards.is_empty()
        && !entry.request.header
        && !entry.request.path
        && !matches!(entry.method, Method::Connect | Method::Options)
}

pub(super) fn plan<M>(
    paths: &Paths,
    entries: &[serve::RouteSpec<'_, M>],
    params: &[syn::Ident],
    choice: &syn::Ident,
    path: &syn::Ident,
) -> (TokenStream, TokenStream, TokenStream) {
    let core = &paths.core;
    let http = &paths.http;
    let modes = quote!(#http::field::metadata::section::rules::Retention);
    let decls = (!params.is_empty()).then(|| {
        quote!(<#(
        #params: #core::route::Schema<Head: #core::request::Read<#params>>,
    )*>)
    });
    let args = (!params.is_empty()).then(|| quote!(<#(#params,)*>));
    let span = quote!(::core::option::Option<::core::ops::Range<::core::primitive::usize>>);
    let variants = entries.iter().zip(params).map(|(item, param)| {
        let name = &item.prepared;
        let captures = quote!(<<#param as #core::route::Schema>::RawParams as #core::route::RawParams>::Captures);
        let wire = quote!((::core::primitive::usize, #captures, #span));
        let input = if is_scalar(item.entry) {
            quote!(::core::ops::ControlFlow<
                <<#param as #core::route::Schema>::Head as #core::request::raw::Compressed<#param>>::Query, #wire,
            >)
        } else {
            wire
        };
        quote!(#name(#input),)
    });
    let ty = quote! {
        enum #path #decls { Waiting(#span), Missing, #(#variants)* }
    };
    let bind = entries.iter().zip(params).map(|(item, param)| {
        let name = &item.prepared;
        let query = item.entry.request.query;
        let input = if is_scalar(item.entry) {
            let head = quote!(<<#param as #core::route::Schema>::Head as #core::request::raw::Compressed<#param>>);
            quote! {
                if <#param as #core::route::Schema>::SCALAR_QUERY
                    && let ::core::option::Option::Some(target) = _target
                    && let ::core::option::Option::Some(start) = #head::start()
                {
                    self.selected.target = #path::#name(::core::ops::ControlFlow::Break(start));
                    if let #path::#name(::core::ops::ControlFlow::Break(input)) = &mut self.selected.target {
                        #head::query::<#query>(input, target, path_end);
                    }
                    return #modes::Discard;
                }
                let input = ::core::ops::ControlFlow::Continue((path_end, captures, _range));
            }
        } else {
            quote!(let input = (path_end, captures, _range);)
        };
        quote! {
            #choice::#name { path_end, captures } => {
                #input
                self.selected.target = #path::#name(input);
                #modes::Retain
            }
        }
    });
    let select = quote! {
        fn choose(
            &mut self, route: #choice #args, _range: #span,
            _target: ::core::option::Option<&#http::request::query::Entries<'_, true>>,
        ) -> #modes {
            match route { #(#bind)* }
        }
    };
    let method = quote! {
        fn path(
            &mut self, target: &#http::request::query::Entries<'_, true>, end: ::core::primitive::usize,
        ) -> #modes {
            let ::core::option::Option::Some(method) = self.method else { return #modes::Retain; };
            if method == #http::method::Known::Connect { return #modes::Retain; }
            let ::core::option::Option::Some(path) = target.as_bytes().get(..end) else { return #modes::Retain; };
            let ::core::option::Option::Some(route) = Self::select(method, path, ::core::option::Option::None) else {
                self.selected.target = #path::Missing;
                return #modes::Discard;
            };
            self.choose(route, ::core::option::Option::Some(target.range()), ::core::option::Option::Some(target))
        }
    };
    (ty, select, method)
}
