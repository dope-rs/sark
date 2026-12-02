use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve::handle) struct Body {
    pub(in crate::app::serve::handle) definition: TokenStream,
    pub(super) h2: TokenStream,
    pub(super) h3: TokenStream,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::app::serve::handle) enum Protocol {
    H2,
    H3,
}

impl Protocol {
    pub(in crate::app::serve::handle) fn inline(self) -> TokenStream {
        match self {
            Self::H2 => quote!(::core::convert::Infallible),
            Self::H3 => quote!(()),
        }
    }

    pub(super) fn name(self, spec: &spec::Spec) -> syn::Ident {
        format_ident!(
            "{}{}Incoming",
            spec.name,
            match self {
                Self::H2 => "H2",
                Self::H3 => "H3",
            }
        )
    }

    pub(in crate::app::serve::handle) fn raw(self, spec: &spec::Spec) -> syn::Ident {
        spec.state_generics.ident(match self {
            Self::H2 => "__h2_incoming_raw",
            Self::H3 => "__h3_incoming_raw",
        })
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
    Ready,
    Receiving(Phase),
}

pub(in crate::app::serve::handle) struct Product {
    pub(in crate::app::serve::handle) fields: Vec<(&'static str, TokenStream)>,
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
        fields: &[(&str, TokenStream)],
    ) -> TokenStream {
        let h1 = &paths.h1;
        let ingress = fields.iter().any(|(field, _)| *field == "ingress");
        let types = fields.iter().flat_map(|(field, ty)| {
            let empty = (*field == "frame" && !ingress).then(|| quote!(()));
            empty.into_iter().chain([ty.clone()])
        });
        quote!(#h1::session::raw::Input<#tag, #(#types),*>)
    }

    pub(in crate::app::serve::handle) fn fields(&self) -> TokenStream {
        let fields = self.fields.iter().map(|(name, ty)| {
            let name = format_ident!("{name}");
            quote!(#name: #ty,)
        });
        quote!(#(#fields)*)
    }
}

impl<M> serve::RouteSpec<'_, M> {
    fn h3_stages(&self) -> impl Iterator<Item = Stage> + Clone {
        use Phase::{Finished, Open};
        use Stage::{Buffered, Ready, Receiving};
        let stages: &[Stage] = match self.kind {
            spec::Kind::Sync => &[Buffered(Open)],
            spec::Kind::Stream => &[Buffered(Open), Ready],
            spec::Kind::Fiber => &[Receiving(Open), Receiving(Finished)],
            spec::Kind::Duplex => &[],
        };
        stages.iter().copied()
    }
}

impl serve::RouteSpec<'_, serve::Mode<'_>> {
    pub(in crate::app::serve::handle) fn h1_stages(
        &self,
    ) -> impl Iterator<Item = (&'static str, Stage, bool)> + Clone {
        const WAITS: [(&str, Phase, bool); 5] = [
            ("InputFixed", Phase::Open, true),
            ("InputChunked", Phase::Open, false),
            ("Finish", Phase::Finished, false),
            ("WorkFixed", Phase::Open, true),
            ("WorkChunked", Phase::Open, false),
        ];
        let (count, receiving) = match &self.mode {
            serve::Mode::Fiber { fiber, .. } => (
                match fiber.body {
                    crate::app::inputs::Body::Json => 5,
                    crate::app::inputs::Body::Contiguous => 3,
                    _ => 2,
                },
                true,
            ),
            _ => (2, false),
        };
        WAITS[..count].iter().map(move |&(name, phase, fixed)| {
            let stage = if receiving {
                Stage::Receiving(phase)
            } else {
                Stage::Buffered(phase)
            };
            (name, stage, fixed)
        })
    }
}

impl Stage {
    pub(super) fn name<M>(self, item: &serve::RouteSpec<'_, M>) -> syn::Ident {
        let (family, phase) = match self {
            Self::Buffered(phase) => ("Buffered", phase),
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
        let inline = Protocol::H3.inline();
        let ranges = quote!(::core::convert::Infallible);
        let raw = Protocol::H3.raw(spec);
        let schema =
            item.entry
                .schema(paths, spec.state.ty(), &spec.state_generics.lifetime("env"));
        let receiving = matches!(self, Self::Receiving(_));
        let head = if receiving {
            quote!(<#schema as #core::route::Own<'d, #inline, #ranges>>::Fields)
        } else {
            quote!(<<#schema as #core::route::Schema>::Head
                as #core::request::raw::Projection<#schema>>::Data<
                    #http::field::metadata::section::storage::Bytes>)
        };
        let codec = codec(paths, &schema, &inline, &ranges, item.kind, false);
        let buffer = if receiving {
            quote!(<#codec as #core::body::Codec<'d>>::Buffer)
        } else {
            codec.clone()
        };
        let account = quote!(<#buffer as #core::body::Buffer<'d>>::Credit);
        let body = self.body_type(paths, &codec, &inline, &ranges, &account, &quote!(usize));
        let (fields, layout) = if receiving {
            (
                vec![
                    ("id", quote!(#http::request::Id<'d>)),
                    ("fields", head.clone()),
                    ("body", body.clone()),
                ],
                quote!(#core::decode::incoming::raw::Buffered<
                    #raw::Tag, #head, #body, #http::request::Id<'d>,
                >),
            )
        } else {
            (
                vec![("head", head.clone()), ("body", body.clone())],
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
        names: &crate::types::Generics,
        tag: &syn::Ident,
        schema: &TokenStream,
        task: Option<&crate::app::inputs::Body>,
        fixed: bool,
    ) -> Product {
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let identity = names.ident("__ID");
        let discarded = matches!(task, Some(crate::app::inputs::Body::Discarded));
        let finished = matches!(self, Self::Receiving(Phase::Finished));
        let (fields, codec, id, account) = if task.is_some() {
            let (codec, account) = if discarded {
                (quote!(()), quote!(()))
            } else {
                (
                    quote!(<#schema as #core::route::Own<'d>>::Codec),
                    quote!(#core::body::credit::raw::Account),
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
                as #core::request::raw::Projection<#schema>>::Data<
                    #http::o3::buffer::storage::Shared>),
                quote!(<#schema as #core::route::Schema>::Body),
                quote!(()),
                quote!(()),
            )
        };
        let buffer = if task.is_some() {
            quote!(<#codec as #core::body::Codec<'d>>::Buffer)
        } else {
            codec.clone()
        };
        let amount = if task.is_some() {
            quote!(<#buffer as #core::body::Buffer<'d>>::Credit)
        } else {
            quote!(<#buffer as #core::body::Buffer<'d>>::Parts)
        };
        let bound = if fixed && !finished {
            quote!(::core::num::NonZero<usize>)
        } else {
            quote!(usize)
        };
        let body = self.body_type(paths, &codec, &quote!(()), &quote!(()), &amount, &bound);
        let frame = if fixed {
            quote!(#h1::wire::body::fixed::Fixed)
        } else {
            quote!(())
        };
        let ingress = if finished || discarded {
            quote!(())
        } else {
            quote!(<#buffer as #core::body::Buffer<'d>>::Ingress)
        };
        let response = quote!(#h1::wire::response::Context);
        let exchange = quote!(#core::life::exchange::Id<
            #fiber::dope::manifold::network::listener::conn::Id<'d, #identity>, u64>);
        let mut fields = vec![
            ("fields", fields),
            ("response", response),
            ("exchange", exchange),
            ("id", id),
            ("account", account),
            ("body", body),
        ];
        if !finished {
            fields.push(("ingress", ingress));
        }
        fields.push(("frame", frame));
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
            quote!(<#own as #core::body::Codec<'d>>::Buffer)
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
            Self::Receiving(Phase::Finished) => quote!(#core::body::admit::Finished),
            Self::Buffered(Phase::Finished) | Self::Ready => quote!(#core::body::admit::Buffered),
            Self::Buffered(Phase::Open) | Self::Receiving(Phase::Open) => {
                quote!(#core::body::admit::Open)
            }
        };
        quote!(#core::body::Body<'d, #codec, #inline, #ranges, #phase, #account, #bound>)
    }
}

pub(in crate::app::serve::handle) fn build(
    paths: &Paths,
    context: &handle::Context<'_, '_, '_>,
) -> syn::Result<Body> {
    let (h2_definition, h2) = match paths.h2() {
        Some(_) => super::h2::incoming(paths, context)?,
        None => (TokenStream::new(), TokenStream::new()),
    };
    let (h3_definition, h3) = match paths.h3() {
        Some(_) => define_h3(paths, context.plan.spec, &context.plan.entries),
        None => (TokenStream::new(), TokenStream::new()),
    };
    Ok(Body {
        definition: quote!(#h2_definition #h3_definition),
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
    let h3 = &paths.h3;
    let fiber = &paths.fiber;
    let stored = entries
        .iter()
        .filter(|item| item.kind != spec::Kind::Duplex);
    let scope = spec.driver_scope(stored.clone().map(|item| item.entry));
    let lives = &scope.lifetimes;
    let params = &scope.parameters;
    let args = &scope.arguments;
    let parameters = if stored.clone().next().is_some() {
        quote!(#(#lives,)* #(#params,)*)
    } else {
        quote!('d,)
    };
    let arguments = if stored.clone().next().is_some() {
        quote!(#(#lives,)* #(#args,)*)
    } else {
        quote!('d,)
    };
    let bounds = if stored.clone().next().is_some() {
        spec.scoped_request_bounds(paths, &scope, stored.map(|item| item.entry))
    } else {
        TokenStream::new()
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
    let where_clause = (!bounds.is_empty()).then(|| quote!(where #bounds));
    let raw = Protocol::H3.raw(spec);
    let ident = Protocol::H3.name(spec);
    let vis = &spec.vis;
    let mut variants = Vec::new();
    let mut tags = Vec::new();
    let mut proofs = Vec::new();
    let mut release = Vec::new();
    let mut count = 0usize;
    for item in entries {
        let mut receiving = None;
        for stage in item.h3_stages() {
            let variant = stage.name(item);
            let value = proc_macro2::Literal::usize_unsuffixed(count);
            count += 1;
            tags.push((variant.clone(), value.clone()));
            let product = stage.product(paths, spec, item);
            let fields = product.fields();
            let layout = product.layout;
            proofs.push(Product::proof(&layout, true));
            match stage {
                Stage::Receiving(Phase::Open) => receiving = Some(layout.clone()),
                Stage::Receiving(Phase::Finished) => {
                    if let Some(open) = receiving.take() {
                        proofs.push(quote! {
                            assert!(::core::mem::offset_of!(#open, body)
                                == ::core::mem::offset_of!(#layout, body));
                        });
                    }
                }
                _ => {}
            }
            variants.push(quote!(#variant { #fields } = #value,));
            if stage == Stage::Ready {
                release.push(quote! {
                    Self::#variant { .. } => {
                        let input = unsafe { input.project(pointer.cast::<#layout>()) };
                        Some(<#layout as #core::body::Release>::release(input))
                    }
                });
            } else {
                let field = if matches!(stage, Stage::Receiving(_)) {
                    quote!(fields)
                } else {
                    quote!(head)
                };
                release.push(quote! {
                    Self::#variant { #field, body, .. } => {
                        let value = ::core::ptr::from_mut(#field);
                        let body = ::core::ptr::NonNull::from(body);
                        unsafe { #h3::manifold::server::raw::release_incoming(input, value, body) }
                    }
                });
            }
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
    let ty = quote!(#ident<#arguments>);
    (
        quote! {
            #[repr(#repr)]
            #vis enum #ident<#parameters> #where_clause { #(#variants)* }
            impl<#parameters> #ty #where_clause {
                const __LAYOUT: () = { #(#proofs)* };
            }
            mod #raw {
                pub(super) type Tag = #repr;
                #(#tags)*
            }
            impl<#parameters> #core::decode::incoming::Incoming for #ty #where_clause {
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
