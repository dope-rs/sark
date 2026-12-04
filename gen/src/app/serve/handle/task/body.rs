use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs,
        serve::{
            self,
            handle::{self, task::h2::input},
        },
        spec,
    },
    runtime::paths::Paths,
    types,
};

pub(in crate::app::serve::handle) struct Body {
    pub(in crate::app::serve::handle) definition: TokenStream,
    pub(super) h2: TokenStream,
    pub(super) h3: TokenStream,
}

impl Body {
    pub(super) fn name(spec: &spec::Spec) -> syn::Ident {
        format_ident!("{}H3Incoming", spec.name)
    }

    pub(super) fn raw(spec: &spec::Spec) -> syn::Ident {
        spec.state_generics.ident("__h3_incoming_raw")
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

pub(in crate::app::serve::handle) struct Product {
    pub(in crate::app::serve::handle) fields: Vec<(syn::Ident, TokenStream)>,
    pub(in crate::app::serve::handle) codec: TokenStream,
    pub(in crate::app::serve::handle) layout: TokenStream,
}

impl Product {
    pub(in crate::app::serve::handle) fn proof(layout: &TokenStream, tagged: bool) -> TokenStream {
        let tag = tagged.then(|| quote!(assert!(::core::mem::offset_of!(#layout, tag) == 0);));
        quote! {
            assert!(::core::mem::size_of::<Self>() >= ::core::mem::size_of::<#layout>());
            assert!(::core::mem::align_of::<Self>() >= ::core::mem::align_of::<#layout>());
            #tag
        }
    }

    pub(in crate::app::serve::handle) fn h1_layout(
        paths: &Paths,
        tag: &syn::Ident,
        fields: &[(syn::Ident, TokenStream)],
    ) -> TokenStream {
        let h1 = &paths.h1;
        let types = fields.iter().map(|(_, ty)| ty);
        quote!(#h1::session::raw::Input<#tag, #(#types),*>)
    }

    pub(in crate::app::serve::handle) fn fields(&self) -> TokenStream {
        let fields = self.fields.iter().map(|(name, ty)| quote!(#name: #ty,));
        quote!(#(#fields)*)
    }
}

impl Stage {
    pub(in crate::app::serve::handle) fn h1(
        mode: &serve::Mode<'_>,
        empty: bool,
    ) -> impl Iterator<Item = (syn::Ident, Stage, bool)> + Clone {
        const WAITS: [(&str, Phase, bool); 5] = [
            ("InputFixed", Phase::Open, true),
            ("InputChunked", Phase::Open, false),
            ("Finish", Phase::Finished, false),
            ("WorkFixed", Phase::Open, true),
            ("WorkChunked", Phase::Open, false),
        ];
        let (count, recv) = match mode {
            serve::Mode::Fiber { fiber, .. } => (
                match fiber.body {
                    inputs::Body::Json => 5,
                    inputs::Body::Contiguous => 3,
                    _ => 2,
                },
                true,
            ),
            _ => (2, false),
        };
        WAITS[..count]
            .iter()
            .filter(move |(_, _, fixed)| !empty || !fixed)
            .map(move |&(name, phase, fixed)| {
                let stage = if recv {
                    Stage::Receiving(phase)
                } else {
                    Stage::Buffered(phase)
                };
                (format_ident!("{name}"), stage, fixed)
            })
            .chain(recv.then(|| {
                (
                    format_ident!("FinishBuffered"),
                    Stage::BufferedFinish,
                    false,
                )
            }))
    }

    pub(super) fn name<M>(self, item: &serve::RouteSpec<'_, M>) -> syn::Ident {
        let (family, phase) = match self {
            Self::Buffered(phase) => ("Buffered", phase),
            Self::BufferedFinish => return format_ident!("{}BufferedFinish", item.prepared),
            Self::Ready => return format_ident!("{}BufferedReady", item.prepared),
            Self::Receiving(phase) => ("Receiving", phase),
        };
        let suffix = match phase {
            Phase::Open => "Open",
            Phase::Finished => "Finished",
        };
        format_ident!("{}{family}{suffix}", item.prepared)
    }

    pub(super) fn product<M>(
        self,
        paths: &Paths,
        spec: &spec::Spec,
        item: &serve::RouteSpec<'_, M>,
    ) -> Product {
        let core = &paths.core;
        let http = &paths.http;
        let inline = quote!(());
        let ranges = quote!(::core::convert::Infallible);
        let raw = Body::raw(spec);
        let schema =
            item.entry
                .schema(paths, spec.state.ty(), &spec.state_generics.lifetime("env"));
        let recv = matches!(self, Self::Receiving(_));
        let head = if recv {
            quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Fields)
        } else {
            quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::Projection<#schema>>::Data<
                    #http::field::metadata::section::storage::Bytes>)
        };
        let codec = codec(paths, &schema, &inline, &ranges, item.kind, false);
        let buffer = if recv {
            quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer)
        } else {
            codec.clone()
        };
        let account = quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Credit);
        let body = self.body_type(paths, &codec, &inline, &ranges, &account, &quote!(usize));
        let (fields, layout) = if recv {
            (
                vec![
                    (format_ident!("id"), quote!(#http::request::Id<'d>)),
                    (format_ident!("fields"), head.clone()),
                    (format_ident!("body"), body.clone()),
                ],
                quote!(#core::decode::incoming::raw::Buffered<
                    #raw::Tag, #head, #body, #http::request::Id<'d>,
                >),
            )
        } else {
            (
                vec![
                    (format_ident!("head"), head.clone()),
                    (format_ident!("body"), body.clone()),
                ],
                quote!(#core::decode::incoming::raw::Buffered<#raw::Tag, #head, #body>),
            )
        };
        Product {
            fields,
            codec,
            layout,
        }
    }
}

impl Stage {
    pub(in crate::app::serve::handle) fn h1_product(
        self,
        paths: &Paths,
        names: &types::Generics,
        tag: &syn::Ident,
        schema: &TokenStream,
        task: Option<&inputs::Body>,
        fixed: bool,
    ) -> Product {
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let identity = names.ident("__ID");
        let buffered = self == Self::BufferedFinish;
        let discard = !buffered && matches!(task, Some(inputs::Body::Discarded));
        let finished = buffered || matches!(self, Self::Receiving(Phase::Finished));
        let (fields, codec, id, account) = if task.is_some() {
            let (codec, account) = if discard {
                (quote!(()), quote!(()))
            } else {
                (
                    quote!(<#schema as #core::route::Own<'d>>::Codec),
                    if buffered {
                        quote!(())
                    } else {
                        quote!(#core::body::credit::raw::Account)
                    },
                )
            };
            (
                quote!(<#schema as #core::route::Own<'d>>::Fields),
                codec,
                quote!(#http::request::Id<'d>),
                account,
            )
        } else {
            (
                quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::Projection<#schema>>::Data<
                    #http::o3::buffer::storage::Shared>),
                quote!(<#schema as #core::route::Schema>::Body),
                quote!(()),
                quote!(()),
            )
        };
        let buffer = if task.is_some() {
            quote!(<#codec as #core::body::flow::raw::Codec<'d>>::Buffer)
        } else {
            codec.clone()
        };
        let amount = if task.is_some() && !buffered {
            quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Credit)
        } else {
            quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Parts)
        };
        let bound = if fixed && !finished {
            quote!(::core::num::NonZero<usize>)
        } else {
            quote!(usize)
        };
        let body = self.body_type(paths, &codec, &quote!(()), &quote!(()), &amount, &bound);
        let frame = if fixed {
            quote!(#h1::wire::raw::Fixed)
        } else {
            quote!(())
        };
        let ingress = if finished || discard {
            quote!(())
        } else {
            quote!(<#buffer as #core::body::flow::raw::Buffer<'d>>::Ingress)
        };
        let response = quote!(#h1::wire::response::Context);
        let exchange = quote!(#core::life::exchange::Id<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64>);
        let request = quote!(#core::decode::incoming::raw::Buffered<(), #fields, #body, #id>);
        let fields = vec![
            (format_ident!("response"), response),
            (format_ident!("exchange"), exchange),
            (format_ident!("account"), account),
            (format_ident!("request"), request),
            (format_ident!("ingress"), ingress),
            (format_ident!("frame"), frame),
        ];
        let layout = Product::h1_layout(paths, tag, &fields);
        Product {
            fields,
            codec,
            layout,
        }
    }
}

pub(super) fn codec(
    paths: &Paths,
    schema: &TokenStream,
    inline: &TokenStream,
    ranges: &TokenStream,
    kind: spec::Kind,
    guarded: bool,
) -> TokenStream {
    let core = &paths.core;
    if kind == spec::Kind::Fiber {
        let own = quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Codec);
        if guarded {
            quote!(<#own as #core::body::flow::raw::Codec<'d>>::Buffer)
        } else {
            own
        }
    } else {
        quote!(<#schema as #core::route::Schema>::Body)
    }
}

impl Stage {
    pub(in crate::app::serve::handle) fn body_type(
        self,
        paths: &Paths,
        codec: &TokenStream,
        inline: &TokenStream,
        ranges: &TokenStream,
        account: &TokenStream,
        bound: &TokenStream,
    ) -> TokenStream {
        let core = &paths.core;
        let phase = match self {
            Self::Receiving(Phase::Finished) | Self::BufferedFinish => {
                quote!(#core::body::admit::Finished)
            }
            Self::Buffered(Phase::Finished) | Self::Ready => quote!(#core::body::admit::Buffered),
            Self::Buffered(Phase::Open) | Self::Receiving(Phase::Open) => {
                quote!(#core::body::admit::Open)
            }
        };
        quote!(#core::body::flow::raw::Receiver<'d, #codec, #inline, #ranges, #phase, #account, #bound>)
    }
}

pub(in crate::app::serve::handle) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<Body> {
    let (h2def, h2) = match paths.h2() {
        Some(_) => input::incoming(paths, context)?,
        None => (TokenStream::new(), TokenStream::new()),
    };
    let (h3def, h3) = match paths.h3() {
        Some(_) => define_h3(paths, context.plan.spec, &context.plan.entries),
        None => (TokenStream::new(), TokenStream::new()),
    };
    Ok(Body {
        definition: quote!(#h2def #h3def),
        h2,
        h3,
    })
}

fn define_h3<M>(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, M>],
) -> (TokenStream, TokenStream) {
    let core = &paths.core;
    let fiber = &paths.fiber;
    let stored = entries
        .iter()
        .filter(|item| item.kind != spec::Kind::Duplex);
    let scope = spec.driver_scope(stored.clone().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let (decl, actual, bounds) = if stored.clone().next().is_some() {
        (
            quote!(#(#lives,)* #(#params,)*),
            quote!(#(#lives,)* #(#args,)*),
            spec.scope_bounds(paths, &scope, stored.map(|item| item.entry)),
        )
    } else {
        (quote!('d,), quote!('d,), TokenStream::new())
    };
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
    let raw = Body::raw(spec);
    let ident = Body::name(spec);
    let vis = &spec.vis;
    let mut variants = Vec::new();
    let mut tags = Vec::new();
    let mut proofs = Vec::new();
    let mut release = Vec::new();
    let mut count = 0usize;
    for item in entries {
        let mut recv = None;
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
            let value = proc_macro2::Literal::usize_unsuffixed(count);
            count += 1;
            tags.push((variant.clone(), value.clone()));
            let product = stage.product(paths, spec, item);
            let fields = product.fields();
            let layout = product.layout;
            proofs.push(Product::proof(&layout, true));
            match stage {
                Stage::Receiving(Phase::Open) => recv = Some(layout.clone()),
                Stage::Receiving(Phase::Finished) => {
                    if let Some(open) = recv.take() {
                        proofs.push(quote! {
                            assert!(::core::mem::offset_of!(#open, body)
                                == ::core::mem::offset_of!(#layout, body));
                        });
                    }
                }
                _ => {}
            }
            variants.push(quote!(#variant { #fields } = #value,));
            release.push(quote! {
                Self::#variant { .. } => {
                    let input = unsafe { input.project(pointer.cast::<#layout>()) };
                    Some(input.release())
                }
            });
        }
    }
    if count == 0 {
        return (TokenStream::new(), quote!(::core::convert::Infallible));
    }
    let repr = if u8::try_from(count - 1).is_ok() {
        quote!(u8)
    } else if u16::try_from(count - 1).is_ok() {
        quote!(u16)
    } else if u32::try_from(count - 1).is_ok() {
        quote!(u32)
    } else {
        quote!(usize)
    };
    let tags = tags.into_iter().map(|(name, value)| {
        let name = tag(&name);
        quote!(pub(super) const #name: Tag = #value;)
    });
    let ty = quote!(#ident<#actual>);
    (
        quote! {
            #[repr(#repr)]
            #vis enum #ident<#decl> #clause { #(#variants)* }
            impl<#decl> #ty #clause {
                const __LAYOUT: () = { #(#proofs)* };
            }
            mod #raw {
                pub(super) type Tag = #repr;
                #(#tags)*
            }
            impl<#decl> #core::decode::incoming::Incoming for #ty #clause {
                fn release<O: #core::body::credit::Origin>(
                    mut input: #core::body::credit::raw::Loan<
                        #core::o3::mem::slot::Occupied<'_, Self>, O,
                    >,
                ) -> Option<#core::body::credit::Release<O>> {
                    const { Self::__LAYOUT };
                    let mut pointer = input.as_mut_ptr();
                    match unsafe { pointer.as_mut() } { #(#release)* }
                }
            }
        },
        ty,
    )
}

pub(in crate::app::serve::handle) fn tag(variant: &syn::Ident) -> syn::Ident {
    format_ident!("{}_TAG", variant.to_string().to_uppercase())
}
