use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{route::Method, serve, spec},
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle) fn is_scalar(entry: &spec::Entry) -> bool {
    entry.guards.is_empty()
        && !entry.request.header
        && !entry.request.path
        && !matches!(entry.method, Method::Connect | Method::Options)
}

pub(super) fn plan<M>(
    paths: &Paths,
    entries: &[serve::RouteSpec<'_, M>],
    params: &[syn::Ident],
    (choice, args): (&syn::Ident, &Option<TokenStream>),
    (path, decls): (&syn::Ident, &Option<TokenStream>),
) -> (TokenStream, TokenStream, TokenStream) {
    let core = &paths.core;
    let http = &paths.http;
    let modes = quote!(#http::field::metadata::section::rules::Retention);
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
        enum #path #decls {
            Waiting(::core::option::Option<(::core::ops::Range<::core::primitive::usize>, ::core::primitive::usize)>),
            Missing, #(#variants)*
        }
    };
    let bind = entries.iter().zip(params).map(|(item, param)| {
        let name = &item.prepared;
        let query = item.entry.request.query;
        let input = if is_scalar(item.entry) {
            let head = quote!(<<#param as #core::route::Schema>::Head as #core::request::raw::Compressed<#param>>);
            quote! {
                if <#param as #core::route::Schema>::SCALAR_QUERY
                    && (_target.is_some() || _query.is_some())
                    && (START_CHECKED || _target.as_ref().is_some_and(|range| #http::request::Target::check_start(range.start).is_ok()))
                {
                    if let ::core::option::Option::Some(input) = #head::query::<#query, WIRE, P>(_query) {
                        self.selected.target = #path::#name(::core::ops::ControlFlow::Break(input));
                        return #modes::Discard;
                    }
                }
                let input = ::core::ops::ControlFlow::Continue((path_end, captures, _target));
            }
        } else {
            quote!(let input = (path_end, captures, _target);)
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
        fn choose<
            const START_CHECKED: ::core::primitive::bool,
            const WIRE: ::core::primitive::bool,
            P: #http::request::query::Syntax,
        >(
            &mut self, route: #choice #args,
            _target: #span,
            _query: ::core::option::Option<&mut #http::request::query::Entries<'_, WIRE, P>>,
        ) -> #modes {
            match route { #(#bind)* }
        }
    };
    let method = quote! {
        fn path(
            &mut self,
            path: ::core::option::Option<&[::core::primitive::u8]>,
            range: ::core::ops::Range<::core::primitive::usize>,
            end: ::core::primitive::usize,
            query: ::core::option::Option<&mut #http::request::query::Entries<'_, false, #http::request::query::Uri<false>>>,
        ) -> #modes {
            let (::core::option::Option::Some(method), ::core::option::Option::Some(path)) = (self.method, path) else {
                self.selected.target = #path::Waiting(::core::option::Option::Some((range, end)));
                return #modes::Retain;
            };
            if method == #http::method::Known::Connect {
                self.selected.target = #path::Waiting(::core::option::Option::Some((range, end)));
                return #modes::Retain;
            }
            let ::core::option::Option::Some(route) = Self::select::<true, false>(method, path, ::core::option::Option::None) else {
                self.selected.target = #path::Missing;
                return #modes::Discard;
            };
            self.choose::<true, false, _>(route, ::core::option::Option::Some(range), query)
        }
    };
    (ty, select, method)
}
