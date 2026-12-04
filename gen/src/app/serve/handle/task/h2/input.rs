use crate::{
    app::{
        route::Method,
        serve::{
            self,
            handle::{
                self,
                task::{
                    body,
                    h2::layout::{incoming_definition, lane_views},
                },
            },
        },
        spec,
    },
    runtime::paths::Paths,
};
use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};

fn request_cases(
    paths: &Paths,
    name: &Ident,
    schema: &syn::Type,
    kind: spec::Kind,
    guarded: bool,
    resp_pre: Option<&syn::Type>,
    out_fix: Option<&syn::Type>,
) -> syn::Result<Vec<syn::Variant>> {
    use crate::app::spec::Kind;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let inline = quote!(::core::convert::Infallible);
    let project = quote!(
        <<#schema as #core::route::Schema>::Head as
            #core::request::Projection<#schema>>::Data<
                #http::field::metadata::section::storage::Bytes>
    );
    let parsed = quote!(#core::request::raw::Parsed<
        #core::request::Head<#http::field::metadata::section::storage::Bytes,
            <#schema as #core::route::Schema>::Frame>, #schema>
    );
    let codec = body::codec(paths, &quote!(#schema), &inline, &inline, kind, false);
    let buffer = if kind == Kind::Fiber {
        quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer)
    } else {
        codec.clone()
    };
    let prefix = match resp_pre {
        Some(ty) => quote!(prefix: ::core::mem::MaybeUninit<#ty>,),
        None => quote!(prefix: (),),
    };
    let dup_pre = quote!(response: ::core::mem::MaybeUninit<#h2::server::response::Head<'d>>,);
    let mut variants = Vec::new();
    if guarded {
        for (suffix, phase) in [
            ("GuardedOpen", quote!(#core::body::admit::Open)),
            ("GuardedClosed", quote!(#core::body::admit::Buffered)),
        ] {
            let variant = format_ident!("{name}{suffix}");
            let body = if kind == Kind::Duplex {
                quote!(#h2::conn::event::Buf<'d>)
            } else {
                quote!(#core::body::flow::raw::Receiver<'d, #buffer, #inline, #inline, #phase,
                    <#buffer as #core::body::flow::raw::Buffer<'d>>::Credit>)
            };
            let length = (kind == Kind::Duplex).then(|| quote!(content_length: Option<usize>,));
            let prefix = if kind == Kind::Duplex {
                &dup_pre
            } else {
                &prefix
            };
            variants.push(syn::parse2(quote! {
                #variant { #prefix head: #parsed, #length body: #body }
            })?);
        }
    }
    match kind {
        Kind::Sync | Kind::Stream => {
            for (suffix, phase, account) in [
                (
                    "Open",
                    quote!(#core::body::admit::Open),
                    quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Credit),
                ),
                (
                    "Ready",
                    quote!(#core::body::admit::Buffered),
                    quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Parts),
                ),
            ] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        #prefix
                        head: #project,
                        body: #core::body::flow::raw::Receiver<'d, #buffer, #inline, #inline, #phase, #account>,
                    }
                })?);
            }
        }
        Kind::Fiber => {
            for (suffix, phase) in [
                ("Open", quote!(#core::body::admit::Open)),
                ("Build", quote!(#core::body::admit::Finished)),
            ] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        prefix: #http::request::Id<'d>,
                        head: <#schema as #core::route::Own<'d, #inline, #inline>>::Fields,
                        body: #core::body::flow::raw::Receiver<'d, #codec, #inline, #inline, #phase,
                            <#buffer as #core::body::flow::raw::Buffer<'d>>::Credit>,
                    }
                })?);
            }
            if let Some(output) = out_fix {
                let variant = format_ident!("{name}Fixed");
                variants.push(syn::parse2(quote! {
                    #variant { id: #http::request::Id<'d>, output: #output }
                })?);
            }
        }
        Kind::Duplex => {
            for suffix in ["Open", "Closed"] {
                let variant = format_ident!("{name}{suffix}");
                variants.push(syn::parse2(quote! {
                    #variant {
                        #dup_pre
                        head: #project,
                        content_length: Option<usize>,
                        body: #h2::conn::event::Buf<'d>,
                    }
                })?);
            }
        }
    }
    Ok(variants)
}

pub(super) fn task_input(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<(syn::ItemEnum, TokenStream)> {
    let spec = context.plan.spec;
    let core = &paths.core;
    let http = &paths.http;
    let h2 = &paths.h2;
    let fiber = &paths.fiber;
    let state = spec.state.ty();
    let entries = &context.plan.entries;
    let scope = spec.driver_scope(entries.iter().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let outputs = context
        .exec
        .fibers()
        .iter()
        .filter_map(|(task, _)| task.route.entry.inline.as_ref())
        .map(|inline| &inline.output)
        .collect::<Vec<_>>();
    let bounds = spec.scope_bounds(paths, &scope, entries.iter().map(|item| item.entry));
    let source_b = entries.iter().filter(|item| item.kind == spec::Kind::Fiber).map(|item| {
        if let Some(inline) = &item.entry.inline {
            let request = &inline.request;
            quote!(#request: #core::route::Own<'d, ::core::convert::Infallible, ::core::convert::Infallible>,)
        } else {
            let route = &item.entry.route;
            quote!(#route: #fiber::manifold::runtime::TaskRoute<
                'd, #state, ::core::convert::Infallible, ::core::convert::Infallible>,)
        }
    }).collect::<Vec<_>>();
    let sig = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#params,)* #(#outputs,)*)
    };
    let call_a = if entries.is_empty() {
        quote!('d,)
    } else {
        quote!(#(#lives,)* #(#args,)* #(#outputs,)*)
    };
    let name = format_ident!("{}H2Incoming", spec.name);
    let vis = &spec.vis;
    let mut input: syn::ItemEnum = syn::parse2(quote! {
        #vis enum #name<#sig>
        where #bounds #(#source_b)* {}
    })?;
    for item in entries {
        let schema: syn::Type = syn::parse2(item.entry.schema(
            paths,
            state,
            &spec.state_generics.lifetime("env"),
        ))?;
        let prefix = syn::parse2(quote!(#h2::server::response::Head<'d>))?;
        let out_fix = match &item.mode {
            serve::Mode::Fiber {
                fiber: producer, ..
            } if !producer.stream => {
                let value = match &item.entry.inline {
                    Some(inline) => {
                        let output = &inline.output;
                        quote!(#output)
                    }
                    None => {
                        let route = &item.entry.route;
                        quote!(<#route as #fiber::manifold::runtime::TaskRoute<
                            'd, #state, ::core::convert::Infallible, ::core::convert::Infallible,
                        >>::Output)
                    }
                };
                Some(syn::parse2(value)?)
            }
            _ => None,
        };
        input.variants.extend(request_cases(
            paths,
            &item.prepared,
            &schema,
            item.kind,
            !item.entry.guards.is_empty(),
            Some(&prefix),
            out_fix.as_ref(),
        )?);
    }
    input.variants.push(syn::parse2(
        quote!(Status { code: #http::payload::response::status::Code }),
    )?);
    input.variants.push(syn::parse2(
        quote!(Head { head: #h2::server::response::Head<'d> }),
    )?);
    input.variants.push(syn::parse2(quote!(Body {
        pending: #h2::server::response::raw::Pending<'d>,
        state: #core::manifold::task::response::State,
    }))?);
    let streams = context
        .exec
        .fibers()
        .iter()
        .any(|(task, producer)| producer.stream && task.route.entry.method != Method::Head)
        || entries
            .iter()
            .any(|item| item.kind == spec::Kind::Stream && item.entry.method != Method::Head);
    if streams {
        input.variants.push(syn::parse2(quote!(End))?);
    }
    if context
        .exec
        .fibers()
        .iter()
        .any(|(_, producer)| producer.stream)
    {
        input.variants.push(syn::parse2(quote!(Task))?);
    }
    if entries
        .iter()
        .any(|item| item.kind == spec::Kind::Duplex && !item.entry.mode.is_upgrade())
    {
        let duplex = context.plan.duplex.ty(paths, true);
        input
            .generics
            .make_where_clause()
            .predicates
            .push(syn::parse2(quote!(#duplex: #core::duplex::Session<'d>))?);
        for name in [format_ident!("DuplexHead"), format_ident!("Duplex")] {
            input.variants.push(syn::parse2(quote!(#name {
                input: #core::duplex::input::State<'d, #duplex, #h2::conn::event::Buf<'d>>,
            }))?);
        }
    }
    let ty = quote!(#name<#call_a>);
    Ok((input, ty))
}

pub(in crate::app::serve::handle) fn incoming(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<(TokenStream, TokenStream)> {
    let (input, ty) = task_input(paths, context)?;
    let def = incoming_definition(paths, context.plan.spec, &input, &ty, true)?;
    let views = lane_views(&input, context);
    Ok((quote!(#def #views), ty))
}
