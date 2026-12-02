use proc_macro2::TokenStream;
use quote::quote;

use crate::{app::spec::Entry, runtime::paths::Paths};

pub(super) fn line_type(paths: &Paths, request: &TokenStream, entry: &Entry) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    if entry.upgrade || !entry.guards.is_empty() {
        quote!(#h1::wire::head::Source)
    } else if !entry.request.query {
        quote!(#http::h1::head::line::Parts)
    } else {
        quote!(
            <<#request as #core::route::Schema>::Query
                as #core::route::field::query::Fields<#request>>::Input<
                    #h1::wire::head::Source,
                    #http::h1::head::line::Parts
                >
        )
    }
}

pub(super) fn projection(paths: &Paths, request: &TokenStream, upgrade: bool) -> TokenStream {
    let core = &paths.core;
    if upgrade {
        quote!(#core::request::raw::Wire)
    } else {
        quote!(<#request as #core::route::Schema>::Head)
    }
}

pub(super) fn storage(
    paths: &Paths,
    request: &TokenStream,
    line: &TokenStream,
    projection: &TokenStream,
) -> TokenStream {
    let h1 = &paths.h1;
    quote!(<#projection as #h1::wire::head::Storage<#request, #line>>)
}

pub(super) fn ty(
    paths: &Paths,
    name: &TokenStream,
    request: &TokenStream,
    storage: &TokenStream,
    admission: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    quote!(
        #name<
            #storage::Source,
            #storage::Token,
            <#request as #http::request::Fields>::RawHeaders,
            #admission,
            <#request as #core::route::Schema>::RawParams,
            #http::field::head::Flags
        >
    )
}

pub(super) fn line_owner(paths: &Paths) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    quote!(#core::o3::buffer::bytes::window::Snapshot<{ #h1::wire::recv::BODY_CAPACITY }>)
}

pub(super) fn cold_type(paths: &Paths, name: &TokenStream) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    quote!(#name<
        #http::h1::head::line::Parts,
        <#core::request::raw::Values<()> as #h1::wire::head::Storage<
            (), #http::h1::head::line::Parts
        >>::Token,
        (), (), (), ()
    >)
}
