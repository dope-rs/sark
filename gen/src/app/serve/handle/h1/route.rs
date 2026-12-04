use proc_macro2::TokenStream;
use quote::quote;

use crate::{
    app::{
        serve::{Mode, RouteSpec},
        spec::Entry,
    },
    runtime::paths::Paths,
};

pub(super) fn chunk_limit(paths: &Paths, item: &RouteSpec<'_, Mode<'_>>) -> TokenStream {
    let http = &paths.http;
    let route = &item.entry.route;
    if item.is_bodyless() {
        quote!(&#http::h1::chunk::Limit::NO_CONTENT)
    } else {
        quote!(&const { #http::h1::chunk::Limit::with_body(<#route>::MAX_BODY) })
    }
}

pub(super) fn line_type(paths: &Paths, request: &TokenStream, entry: &Entry) -> TokenStream {
    let core = &paths.core;
    let h1 = &paths.h1;
    let http = &paths.http;
    if entry.mode.is_upgrade() || !entry.guards.is_empty() {
        quote!(#http::h1::head::line::Request<#h1::wire::recv::Buffer>)
    } else if !entry.request.query {
        quote!(#http::h1::head::line::Parts)
    } else {
        quote!(
            <<#request as #core::route::Schema>::Query
                as #core::route::field::query::Fields<#request>>::Input<
                    #http::h1::head::line::Request<#h1::wire::recv::Buffer>,
                    #http::h1::head::line::Parts
                >
        )
    }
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
    quote!(<#project as #h1::wire::raw::Storage<#request, #line>>)
}

pub(super) fn ty(
    paths: &Paths,
    name: &TokenStream,
    request: &TokenStream,
    storage: &TokenStream,
    admit: &TokenStream,
) -> TokenStream {
    let core = &paths.core;
    let http = &paths.http;
    quote!(
        #name<
            #storage::Source,
            #storage::Token,
            <#request as #http::request::Fields>::RawHeaders,
            #admit,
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

pub(super) fn cold_type(paths: &Paths) -> TokenStream {
    let h1 = &paths.h1;
    quote!(#h1::wire::head::Cold)
}
