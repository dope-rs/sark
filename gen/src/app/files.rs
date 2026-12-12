use proc_macro2::TokenStream;
use quote::quote;
use std::{iter, ops::Range};

use crate::{
    app::{inputs, spec},
    handler::configs,
    runtime::paths::Paths,
    types,
};

pub(super) struct Mount {
    marker: syn::Ident,
    field: syn::Ident,
    pub(super) routes: Range<usize>,
}

pub(super) fn flatten(
    prefix: &str,
    guards: &[syn::TypePath],
    entries: Vec<inputs::Entry>,
    routes: &mut Vec<(inputs::Service, Vec<syn::TypePath>)>,
    mounts: &mut Vec<Mount>,
    names: &types::Generics,
) {
    for entry in entries {
        match entry {
            inputs::Entry::Service(service) => {
                let mut service = *service;
                for path in iter::once(&mut service.paths.0).chain(&mut service.paths.1) {
                    *path = syn::LitStr::new(&format!("{prefix}{}", path.value()), path.span());
                }
                routes.push((service, guards.to_vec()));
            }
            inputs::Entry::Scope {
                prefix: path,
                guards: added,
                children,
            } => {
                let path = format!("{prefix}{}", path.value());
                let mut guards = guards.to_vec();
                guards.extend(added);
                flatten(&path, &guards, children, routes, mounts, names);
            }
            inputs::Entry::Files(path, field) => {
                let marker = names.ident(&format!("__SarkFiles{}", mounts.len()));
                let path = syn::LitStr::new(&format!("{prefix}{}", path.value()), path.span());
                let start = routes.len();
                for (method, head) in [("GET", false), ("HEAD", true)] {
                    let service = inputs::Service {
                        method: syn::Ident::new(method, field.span()),
                        protocol: None,
                        paths: (path.clone(), Vec::new()),
                        request: inputs::Request {
                            path: true,
                            header: true,
                            query: false,
                        },
                        route: inputs::Route {
                            kind: inputs::Kind::Async {
                                capacity: None,
                                body: inputs::Body::Discarded,
                                stream: true,
                            },
                            target: inputs::Target::Named(syn::parse_quote!(#marker<#head>)),
                        },
                    };
                    routes.push((service, guards.to_vec()));
                }
                mounts.push(Mount {
                    marker,
                    field,
                    routes: start..routes.len(),
                });
            }
        }
    }
}

pub(super) fn definitions(
    paths: &Paths,
    spec: &spec::Spec,
) -> syn::Result<TokenStream> {
    if spec.route_plan.mounts.is_empty() {
        return Ok(TokenStream::new());
    }
    let (state, family) = match &spec.state {
        spec::State::Declared {
            state, generics, ..
        }
        | spec::State::Setup {
            source: state,
            generics,
            ..
        } => (state, generics),
        _ => {
            return Err(syn::Error::new_spanned(
                &spec.name,
                "FILES requires declared application state",
            ));
        }
    };
    let lives = family
        .lifetimes
        .iter()
        .filter(|lt| lt.ident != "d")
        .collect::<Vec<_>>();
    let port: syn::Lifetime = match lives.as_slice() {
        [] => syn::parse_quote!('d),
        [port] => (*port).clone(),
        _ => {
            return Err(syn::Error::new_spanned(
                state,
                "FILES requires an unambiguous reader lifetime in application state",
            ));
        }
    };
    let core = &paths.core;
    let fiber = &paths.fiber;
    let http = &paths.http;
    let dispatch = quote!(#http::payload::response::dispatch);
    let request = quote!(#fiber::files::Request<'static>);
    let [head, inline, ranges] = family.idents(["__FILES_HEAD", "__FilesInline", "__FilesRanges"]);
    let output = quote!(#fiber::files::Response<#port, 'd, #head>);
    let emit = quote!(<#output as #dispatch::Emit<'d, 'd, Self>>);
    let mode = quote!(#fiber::files::body::Method<#head>: #fiber::files::body::Mode<#port, 'd>);
    let [req, out] = family.lives(["__files_req", "__files_out"]);
    let params = &family.parameters;
    let bounds = &family.predicates;
    let defs = spec.route_plan.mounts.iter().map(|mount| {
        let marker = &mount.marker;
        let field = &mount.field;
        let target = quote!(#marker<#head>);
        let binder = quote!(<const #head: bool>);
        let policy = configs::build(
            paths, &target, &binder, None, false, &configs::Attrs::DEFAULT,
        );
        quote! {
            pub struct #marker #binder;
            #policy
            impl<'d, #(#lives,)* #(#params,)* const #head: bool>
                #core::manifold::Route<#state> for #target where #mode, #(#bounds,)*
            {
                type Request = #request;
                type Kind = #emit::Kind;
                type Stream<#out> = #emit::Stream;
                type Bound<#out> = #emit::Bound;
            }
            impl<'d, #(#lives,)* #(#params,)* const #head: bool, #inline: Copy + 'd, #ranges: Copy + 'd>
                #fiber::manifold::runtime::TaskRoute<'d, #state, #inline, #ranges> for #target
                where #mode, #(#bounds,)*
            {
                type Output = #output;

                fn invoke_ready<#req>((request, state, _): (
                    <#request as #core::route::Own<'d, #inline, #ranges>>::Ready,
                    &#req #state, #fiber::driver::schedule::clock::timer::Timer<'d>,
                )) -> impl #fiber::dope::core::executor::task::Fiber<'d, Output = Self::Output> + #req
                where 'd: #req
                {
                    state.#field.serve::<#head>(request)
                }
            }
        }
    });
    Ok(quote!(#(#defs)*))
}
