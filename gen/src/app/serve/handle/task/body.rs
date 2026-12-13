use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs,
        serve::{self, handle},
        spec,
    },
    runtime::paths::Paths,
    types,
};

pub(in crate::app::serve::handle) struct Body {
    pub(in crate::app::serve::handle) definition: TokenStream,
    pub(super) h3: TokenStream,
    pub(super) release: TokenStream,
}

impl Body {
    pub(super) fn name(spec: &spec::Spec) -> syn::Ident {
        spec.state_generics.ident("__H3Row")
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app::serve::handle) enum Phase {
    Open,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app::serve::handle) enum Stage {
    Buffered(Phase),
    BufferedFinish,
    Ready,
    Receiving(Phase),
}

impl Stage {
    pub(super) fn name<M>(self, item: &serve::RouteSpec<'_, M>) -> syn::Ident {
        let suffix = match self {
            Self::Buffered(Phase::Open) => return item.prepared.clone(),
            Self::Buffered(Phase::Finished) => "Done",
            Self::BufferedFinish => "Finish",
            Self::Ready => "Ready",
            Self::Receiving(Phase::Open) => "Open",
            Self::Receiving(Phase::Finished) => "Closed",
        };
        format_ident!("{}{suffix}", item.prepared)
    }

    fn h3_product<M>(self, paths: &Paths, item: &serve::RouteSpec<'_, M>) -> TokenStream {
        let core = &paths.core;
        let http = &paths.http;
        let schema = &item.schema;
        let inline = quote!(());
        let ranges = quote!(::core::convert::Infallible);
        let (prefix, head) = if matches!(self, Self::Receiving(_)) {
            (
                quote!(#http::request::Id<'d>),
                quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Fields),
            )
        } else {
            (
                quote!(()),
                quote!(<<#schema as #core::route::Schema>::Head
                    as #core::request::Projection<#schema>>::Data<
                        #http::field::metadata::section::storage::Bytes>),
            )
        };
        let codec = codec(paths, schema, &inline, &ranges, item.kind);
        let phase = self.phase(paths);
        let body = quote!(#core::body::flow::Receiver<'d, #codec, #inline, #ranges, #phase>);
        quote!(#core::o3::mem::slot::Product<(), #prefix, #head, #body>)
    }
}

impl Stage {
    pub(in crate::app::serve::handle) fn h1_product(
        self,
        paths: &Paths,
        names: &types::Generics,
        schema: &TokenStream,
        task: Option<&inputs::Body>,
        fixed: bool,
    ) -> (TokenStream, TokenStream) {
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let identity = names.ident("__ID");
        let buffered = self == Self::BufferedFinish;
        let discard = !buffered && matches!(task, Some(inputs::Body::Discarded));
        let finished = buffered || self == Self::Receiving(Phase::Finished);
        let (fields, codec, id) = if task.is_some() {
            let codec = if discard {
                quote!(())
            } else {
                quote!(<#schema as #core::route::Own<'d>>::Codec)
            };
            (
                quote!(<#schema as #core::route::Own<'d>>::Fields),
                codec,
                quote!(#http::request::Id<'d>),
            )
        } else {
            (
                quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::Projection<#schema>>::Data<
                    #http::o3::buffer::storage::Shared>),
                quote!(<#schema as #core::route::Schema>::Body),
                quote!(()),
            )
        };
        let buffer = if task.is_some() {
            quote!(<#codec as #core::body::flow::Codec<'d>>::Buffer)
        } else {
            codec.clone()
        };
        let amount = if task.is_some() && !buffered {
            quote!(<#buffer as #core::body::flow::Buffer<'d>>::Credit)
        } else {
            quote!(<#buffer as #core::body::flow::Buffer<'d>>::Parts)
        };
        let bound = if fixed && !finished {
            quote!(::core::num::NonZero<usize>)
        } else {
            quote!(usize)
        };
        let phase = self.phase(paths);
        let body = quote!(#core::body::flow::Receiver<'d, #codec, (), (), #phase, #amount, #bound>);
        let tail = if finished {
            quote!(())
        } else {
            let account = if task.is_some() && !discard {
                quote!(#core::body::credit::Single)
            } else {
                quote!(())
            };
            let ingress = if discard {
                quote!(())
            } else {
                quote!(<#buffer as #core::body::flow::Buffer<'d>>::Ingress)
            };
            let frame = if fixed {
                quote!(#h1::wire::read::Fixed)
            } else {
                quote!(())
            };
            quote!((#ingress, (#account, #frame)))
        };
        let product = quote!(#core::o3::mem::slot::Product);
        let layout = quote! {
            #product<
                #h1::wire::response::Context,
                #core::life::exchange::Id<
                    #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64>,
                #product<(), #id, #fields, #body>,
                #tail,
            >
        };
        (layout, codec)
    }
}

pub(super) fn codec(
    paths: &Paths,
    schema: &TokenStream,
    inline: &TokenStream,
    ranges: &TokenStream,
    kind: spec::Kind,
) -> TokenStream {
    let core = &paths.core;
    if kind == spec::Kind::Fiber {
        quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Codec)
    } else {
        quote!(<#schema as #core::route::Schema>::Body)
    }
}

impl Stage {
    fn phase(self, paths: &Paths) -> TokenStream {
        let core = &paths.core;
        match self {
            Self::Receiving(Phase::Finished) | Self::BufferedFinish => {
                quote!(#core::body::admit::Finished)
            }
            Self::Buffered(Phase::Finished) | Self::Ready => quote!(#core::body::admit::Buffered),
            Self::Buffered(Phase::Open) | Self::Receiving(Phase::Open) => {
                quote!(#core::body::admit::Open)
            }
        }
    }
}

pub(in crate::app::serve::handle) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> Body {
    let spec = context.plan.spec;
    let entries = &context.plan.entries;
    let core = &paths.core;
    let fiber = &paths.fiber;
    let stored = entries
        .iter()
        .filter(|item| item.kind != spec::Kind::Duplex);
    if paths.h3().is_none() || stored.clone().next().is_none() {
        return Body {
            definition: TokenStream::new(),
            h3: quote!(::core::convert::Infallible),
            release: TokenStream::new(),
        };
    }
    let scope = spec.driver_scope(stored.clone().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = scope.arguments();
    let origin = spec.state_generics.ident("__Origin");
    let decl = quote!(#(#lives,)* #(#params,)* #origin: #core::body::credit::Origin);
    let bounds = spec.scope_bounds(paths, &scope, stored.map(|item| item.entry));
    let sources = entries
        .iter()
        .filter(|item| item.kind == spec::Kind::Fiber)
        .map(|item| {
            if let Some(inline) = &item.entry.inline {
                let request = &inline.request;
                quote!(#request: #core::route::Own<'d, (), ::core::convert::Infallible>,)
            } else {
                let route = &item.entry.route;
                let state = spec.state.ty();
                quote!(#route: #fiber::manifold::runtime::TaskRoute<
                'd, #state, (), ::core::convert::Infallible,
            >,)
            }
        });
    let bounds = quote!(#bounds #(#sources)*);
    let clause = (!bounds.is_empty()).then(|| quote!(where #bounds));
    let ident = Body::name(spec);
    let value = spec.state_generics.ident("__value");
    let mut variants = Vec::new();
    let mut release = Vec::new();
    for item in entries {
        let stages: &[Stage] = match item.kind {
            spec::Kind::Sync => &[Stage::Buffered(Phase::Open)],
            spec::Kind::Stream => &[Stage::Buffered(Phase::Open), Stage::Ready],
            spec::Kind::Fiber => &[
                Stage::Receiving(Phase::Open),
                Stage::Receiving(Phase::Finished),
            ],
            spec::Kind::Duplex => &[],
        };
        for &stage in stages {
            let variant = stage.name(item);
            let product = stage.h3_product(paths, item);
            variants.push(quote!(#variant(#core::body::credit::Loan<#product, #origin>),));
            release.push(quote!(#ident::#variant(#value) => #value.release(),));
        }
    }
    let vis = spec.vis.item([]);
    Body {
        definition: quote!(#vis enum #ident<#decl> #clause { #(#variants)* }),
        h3: quote!(#ident<#(#lives,)* #args #origin>),
        release: quote!(#(#release)*),
    }
}
