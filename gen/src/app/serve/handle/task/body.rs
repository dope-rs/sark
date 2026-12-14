use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs,
        serve::{self, bounds::Schema, handle},
    },
    runtime::paths::Paths,
    types,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app::serve::handle) enum Phase {
    Open,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app::serve::handle) enum Body {
    Buffered(Phase),
    BufferedFinish,
    Ready,
    Receiving(Phase),
}

impl Body {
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
        let schema = &item.schema;
        let inline = quote!(());
        let ranges = quote!(::core::convert::Infallible);
        let fiber = matches!(self, Self::Receiving(_));
        let (prefix, head) = if fiber {
            (
                quote!(#core::request::Id<'d>),
                quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Fields),
            )
        } else {
            (
                quote!(()),
                quote!(<<#schema as #core::route::Schema>::Head
                    as #core::request::Projection<#schema>>::Data<
                        #core::http::field::metadata::section::storage::Bytes>),
            )
        };
        let codec = codec(paths, schema, &inline, &ranges, fiber);
        let phase = self.phase(paths);
        let body = quote!(#core::body::flow::Receiver<'d, #codec, #inline, #ranges, #phase>);
        quote!(#core::o3::mem::slot::Product<(), #prefix, #head, #body>)
    }
}

impl Body {
    pub(in crate::app::serve::handle) fn h1_product(
        self,
        paths: &Paths,
        names: &types::Generics,
        schema: &TokenStream,
        task: Option<&inputs::Body>,
        fixed: bool,
    ) -> (TokenStream, TokenStream) {
        let core = &paths.core;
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
                quote!(#core::request::Id<'d>),
            )
        } else {
            (
                quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::Projection<#schema>>::Data<
                    #core::o3::buffer::storage::Shared>),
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
    fiber: bool,
) -> TokenStream {
    let core = &paths.core;
    if fiber {
        quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Codec)
    } else {
        quote!(<#schema as #core::route::Schema>::Body)
    }
}

impl Body {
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

pub(super) fn build(
    context: &handle::Context<'_, '_, '_>,
    ident: &syn::Ident,
    origin: &syn::Ident,
    sources: &TokenStream,
) -> (TokenStream, TokenStream, TokenStream) {
    let paths = context.paths;
    let spec = context.plan.spec;
    let entries = &context.plan.entries;
    let core = &paths.core;
    let stored = entries
        .iter()
        .filter(|item| !matches!(item.mode, serve::Mode::Duplex { .. }));
    if stored.clone().next().is_none() {
        return (
            TokenStream::new(),
            quote!(::core::convert::Infallible),
            TokenStream::new(),
        );
    }
    let scope = spec.driver_scope(stored.clone().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = scope.arguments();
    let decl = quote!(#(#lives,)* #(#params,)* #origin: #core::body::credit::Origin);
    let bounds = Schema::requests(&scope, stored);
    let value = spec.state_generics.ident("__value");
    let mut variants = Vec::new();
    let mut release = Vec::new();
    for item in entries {
        let stages: &[Body] = match item.mode {
            serve::Mode::Sync => &[Body::Buffered(Phase::Open)],
            serve::Mode::Stream { .. } => &[Body::Buffered(Phase::Open), Body::Ready],
            serve::Mode::Fiber { .. } => &[
                Body::Receiving(Phase::Open),
                Body::Receiving(Phase::Finished),
            ],
            serve::Mode::Duplex { .. } => &[],
        };
        for &stage in stages {
            let variant = stage.name(item);
            let product = stage.h3_product(paths, item);
            variants.push(quote!(#variant(#core::body::credit::Loan<#product, #origin>),));
            release.push(quote!(#ident::#variant(#value) => #value.release(),));
        }
    }
    let vis = spec.vis.item([]);
    (
        quote!(#vis enum #ident<#decl> where #bounds #sources { #(#variants)* }),
        quote!(#ident<#(#lives,)* #args #origin>),
        quote!(#(#release)*),
    )
}
