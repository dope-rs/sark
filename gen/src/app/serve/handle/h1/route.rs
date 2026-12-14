use proc_macro2::TokenStream;
use quote::quote;

use crate::{app::spec::Entry, runtime::paths::Paths};

pub(super) fn input(
    paths: &Paths,
    request: &TokenStream,
    entry: &Entry,
    policy: &TokenStream,
    index: usize,
) -> (TokenStream, TokenStream) {
    let core = &paths.core;
    let wire = line_owner(paths);
    let binding = if entry.request.query {
        let h1 = &paths.h1;
        quote!(#h1::session::serve::QueryFields<#index, #policy>)
    } else {
        request.clone()
    };
    let line = if entry.mode.is_upgrade() || !entry.guards.is_empty() {
        quote!(#core::http::h1::head::line::Request<#wire>)
    } else if !entry.request.query {
        quote!(#core::http::h1::head::line::Parts)
    } else {
        quote!(
            <<#request as #core::route::Schema>::Query
                as #core::route::field::query::Fields<#request>>::Input<
                    #core::http::h1::head::line::Request<#wire>,
                    #core::http::h1::head::line::Parts
                >
        )
    };
    (line, binding)
}

pub(super) fn projection(paths: &Paths, request: &TokenStream, upgrade: bool) -> TokenStream {
    let core = &paths.core;
    if upgrade {
        quote!(#core::request::Wire)
    } else {
        quote!(<#request as #core::route::Schema>::Head)
    }
}

pub(super) fn storage(
    paths: &Paths,
    request: &TokenStream,
    line: &TokenStream,
    project: &TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    quote!(<#project as #h1::wire::read::Storage<#request, #line>>)
}

pub(super) fn line_owner(paths: &Paths) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    quote!(#core::o3::buffer::bytes::window::Snapshot<{ #h1::wire::recv::BODY_CAPACITY }>)
}

pub(super) fn cold_type(paths: &Paths) -> TokenStream {
    let h1 = &paths.h1;
    quote!(#h1::wire::head::Cold)
}
