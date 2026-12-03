use std::collections::BTreeMap;

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs::Body,
        serve::{
            self, duplex,
            handle::{
                self, decode,
                h1::route,
                task::body::{Phase, Product, Stage},
            },
        },
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve) struct H1Plan<'source, 'spec> {
    pub(in crate::app::serve) cleartext: Option<&'source TokenStream>,
    pub(in crate::app::serve) source: &'source serve::ProtocolPlan<'spec>,
    pub(in crate::app::serve) upgrade: bool,
    pub(super) streaming: bool,
    pub(in crate::app::serve) stamp: TokenStream,
    pub(in crate::app::serve) egress_bound: TokenStream,
    pub(super) operations: Vec<usize>,
    pub(in crate::app::serve) state: State,
}

pub(in crate::app::serve) struct State {
    pub(super) name: syn::Ident,
    pub(super) header: TokenStream,
    pub(super) tag: syn::Ident,
    pub(super) active: TokenStream,
    pub(in crate::app::serve) definition: TokenStream,
    pub(in crate::app::serve) ty: TokenStream,
    pub(in crate::app::serve) bounds: TokenStream,
}

impl State {
    fn new(paths: &Paths, plan: &serve::ProtocolPlan<'_>, ops: &[usize], clear: bool) -> Self {
        let spec = plan.spec;
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let symbols = &spec.state_generics;
        let state = spec.state.ty();
        let env = symbols.lifetime("env");
        let [query_i, query_c, query_f] =
            symbols.lives(["__query_input", "__query_cursor", "__query_fresh"]);
        let id = symbols.ident("__ID");
        let name = format_ident!("__{}H1State", spec.name);
        let header = quote!(#h1::wire::head::Header);
        let tag = format_ident!("__{}H1Tag", spec.name);
        let active = quote!(#h1::session::raw::Active);
        let selected: Vec<_> = plan
            .entries
            .iter()
            .enumerate()
            .filter(|(index, _)| ops[*index] == *index)
            .collect();
        let bodies: Vec<_> = selected
            .iter()
            .copied()
            .filter(|(_, item)| {
                !item.entry.mode.is_upgrade()
                    && (!item.is_bodyless() || matches!(item.mode, serve::Mode::Fiber { .. }))
            })
            .collect();
        let mut input_v = Vec::new();
        let mut work_v = Vec::new();
        let has_body = !bodies.is_empty();
        let mut bounds = Vec::new();
        let mut own_b = Vec::new();
        let mut params = Vec::new();
        let mut args = Vec::new();
        if has_body {
            params.push(quote!(__Exchange));
            args.push(quote!(#core::life::exchange::Id<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>, u64
            >));
        }
        let line = route::line_owner(paths);
        let cold = route::cold_type(paths);
        let line_tag = format_ident!("{tag}Line");
        let cold_tag = format_ident!("{tag}Unrouted");
        let mut tags = vec![
            quote!(const #line_tag: #tag = 1;),
            quote!(const #cold_tag: #tag = 2;),
        ];
        let mut variants = vec![
            quote!(Empty = 0,),
            quote!(Line { source: #line } = #line_tag,),
            quote!(Unrouted { header: #cold } = #cold_tag,),
        ];
        if clear {
            variants.push(quote!(Prefix { prefix: #http::preface::Prefix },));
        }
        for (index, item) in selected {
            let variant = Self::head(index);
            let param = format_ident!("__Header{index:04}");
            let request = item.entry.schema(paths, state, &env);
            if let serve::Mode::Fiber { fiber, .. } = &item.mode {
                let codec = match &fiber.body {
                    Body::Discarded => Some(quote!(())),
                    Body::Segmented => Some(quote!(#core::body::Segmented)),
                    Body::Json | Body::Contiguous => None,
                };
                if let Some(codec) = codec {
                    let bound = quote!(#request: #core::route::Own<'d, Codec = #codec>,);
                    own_b.push(bound);
                }
            }
            if !item.entry.mode.is_upgrade() && item.entry.request.query {
                let source = quote!(#http::h1::head::line::Request<
                    &#query_i mut #h1::Cursor<#query_c, #query_f>
                >);
                bounds.push(quote! {
                    for<#query_i, #query_c, #query_f> #source:
                        ::core::borrow::Borrow<
                            <<#request as #core::route::Schema>::Query
                                as #core::route::field::query::Fields<#request>>::Input<
                                    #source, #http::h1::head::line::Parts,
                                >,
                        >,
                });
            }
            let line = route::line_type(paths, &request, item.entry);
            let project = route::projection(paths, &request, item.entry.mode.is_upgrade());
            let storage = route::storage(paths, &request, &line, &project);
            let admit = if item.entry.mode.is_upgrade() {
                quote!(#h1::sark_ws::upgrade::request::Admission)
            } else {
                quote!(())
            };
            if item.entry.mode.is_upgrade() {
                bounds.push(quote! {
                    <#request as #core::route::Schema>::Head:
                        #core::request::Read<#request>,
                });
            } else {
                let check = handle::guard_type(&item.entry.guards).map(|guard| {
                    quote! {
                        #storage::Source: #h1::session::raw::Check<
                            'd, #state, #guard, &'static #http::method::Method,
                        >,
                    }
                });
                let finished = (!item.is_bodyless()
                    && !matches!(item.mode, serve::Mode::Fiber { .. }))
                .then(|| {
                    quote! {
                        <#project as #core::request::Projection<#request>>::Data<
                            #core::o3::buffer::storage::Shared
                        >: #h1::session::raw::Origin<
                            #request, #project, #core::o3::buffer::storage::Shared
                        >,
                    }
                });
                bounds.push(quote! {
                    #project: #h1::wire::raw::Storage<#request, #line>,
                    #finished
                    for<#query_i, #query_c, #query_f>
                        #http::h1::head::line::Request<&#query_i mut #h1::Cursor<#query_c, #query_f>>:
                        #h1::session::raw::ReadHead<
                            #query_i, #query_c, #query_f, true, #request, #project, #line,
                            Wire = &#query_i mut #h1::Cursor<#query_c, #query_f>,
                            Head = #http::h1::head::line::Request<&#query_i mut #h1::Cursor<#query_c, #query_f>>,
                        >,
                    for<#query_i, #query_c, #query_f>
                        (#storage::Source, &#query_i mut #h1::Cursor<#query_c, #query_f>):
                        #h1::session::raw::ReadHead<
                            #query_i, #query_c, #query_f, false, #request, #project, #line,
                            Wire = #h1::wire::recv::Buffer, Head = #storage::Source,
                        >,
                    #check
                });
            }
            params.push(quote!(#param));
            args.push(route::ty(paths, &header, &request, &storage, &admit));
            let head_tag = format_ident!("{tag}Head{index:04}");
            let discr = syn::LitInt::new(&variants.len().to_string(), tag.span());
            tags.push(quote!(const #head_tag: #tag = #discr;));
            variants.push(quote!(#variant { header: #param } = #head_tag,));
        }
        let mut input_p = BTreeMap::new();
        let mut proofs = Vec::new();
        for (index, item) in bodies {
            let request = item.entry.schema(paths, state, &env);
            let task = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => Some(fiber.body),
                _ => None,
            };
            for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
                let closed = matches!(
                    stage,
                    Stage::Receiving(Phase::Finished) | Stage::BufferedFinish
                );
                let variant = format_ident!("{phase}{index:04}");
                let body_tag = format_ident!("{tag}{phase}{index:04}");
                let discr = syn::LitInt::new(&variants.len().to_string(), tag.span());
                tags.push(quote!(const #body_tag: #tag = #discr;));
                let mut product = stage.h1_product(paths, symbols, &tag, &request, task, fixed);
                for (field, argument) in &mut product.fields {
                    let param = if *field == "request" {
                        let body = if stage == Stage::BufferedFinish {
                            "BufferedFinished"
                        } else if closed {
                            "Finished"
                        } else if fixed {
                            "FixedOpen"
                        } else {
                            "Open"
                        };
                        Some(format_ident!("__{body}Request{index:04}"))
                    } else if *field == "ingress" && !closed {
                        Some(format_ident!("__Ingress{index:04}"))
                    } else {
                        None
                    };
                    if let Some(param) = param {
                        input_p
                            .entry(param.to_string())
                            .or_insert((param.clone(), argument.clone()));
                        *argument = quote!(#param);
                    } else if *field == "exchange" {
                        *argument = quote!(__Exchange);
                    }
                }
                let layout = Product::h1_layout(paths, &tag, &product.fields);
                proofs.push(Product::proof(&layout, false));
                let fields = product.fields();
                if !closed {
                    input_v.push(variant.clone());
                }
                if phase != "InputFixed" && phase != "InputChunked" {
                    work_v.push(variant.clone());
                }
                variants.push(quote!(#variant { #fields } = #body_tag,));
            }
        }
        for (param, argument) in input_p.into_values() {
            params.push(quote!(#param));
            args.push(argument);
        }
        let input_t = if input_v.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self, #(#name::#input_v { .. })|*))
        };
        let work_t = if work_v.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self, #(#name::#work_v { .. })|*))
        };
        let maximum = variants.len() - 1;
        let repr = if u8::try_from(maximum).is_ok() {
            quote!(u8)
        } else if u16::try_from(maximum).is_ok() {
            quote!(u16)
        } else if u32::try_from(maximum).is_ok() {
            quote!(u32)
        } else {
            quote!(usize)
        };
        let params = (!params.is_empty()).then(|| quote!(<#(#params),*>));
        let args = (!args.is_empty()).then(|| quote!(<#(#args),*>));
        let layout = (!proofs.is_empty()).then(|| {
            quote! {
                impl #params #name #params {
                    const __INPUT_LAYOUT: () = { #(#proofs)* };
                }
            }
        });
        let def = quote! {
            type #tag = #repr;
            #(#tags)*
            #[repr(#repr)]
            pub enum #name #params {
                #(#variants)*
            }
            #layout
            impl #params #h1::session::Request for #name #params {
                fn has_input(&self) -> bool { #input_t }
                fn has_work(&self) -> bool { #work_t }
                fn clear(&mut self) { *self = Self::Empty; }
                fn pending_line(&mut self, source: #line) {
                    *self = Self::Line { source };
                }
            }
        };
        let ty = quote!(#name #args);
        let bounds = quote!(#(#own_b)* #(#bounds)*);
        Self {
            name,
            header,
            tag,
            active,
            definition: def,
            ty,
            bounds,
        }
    }

    pub(super) fn input_tags(
        &self,
        index: usize,
        empty: bool,
    ) -> (TokenStream, TokenStream, TokenStream) {
        let tag = &self.tag;
        if empty {
            return (quote!(0 as #tag), quote!(0 as #tag), TokenStream::new());
        }
        let fixed = format_ident!("{tag}InputFixed{index:04}");
        let chunked = format_ident!("{tag}InputChunked{index:04}");
        let state = &self.ty;
        (
            quote!(#fixed),
            quote!(#chunked),
            quote!(const { <#state>::__INPUT_LAYOUT };),
        )
    }

    pub(super) fn head(index: usize) -> syn::Ident {
        format_ident!("Head{index:04}")
    }
}

impl<'source, 'spec> H1Plan<'source, 'spec> {
    pub(in crate::app::serve) fn new(
        paths: &Paths,
        plan: &'source serve::ProtocolPlan<'spec>,
        clear: Option<&'source TokenStream>,
    ) -> Self {
        let mut upgrade = false;
        let mut sync = BTreeMap::new();
        let mut ops = Vec::with_capacity(plan.entries.len());
        for (index, route) in plan.entries.iter().enumerate() {
            let entry = route.entry;
            upgrade |= entry.mode.is_upgrade();
            let op = if matches!(route.mode, serve::Mode::Sync)
                && entry.guards.is_empty()
                && entry.route.qself.is_none()
                && let Some(handler) = entry.route.path.get_ident()
            {
                *sync.entry((entry.method, handler)).or_insert(index)
            } else {
                index
            };
            ops.push(op);
        }
        let duplex = plan.duplex.state();
        let clock = plan.spec.state_generics.lifetime("clock");
        let h1 = &paths.h1;
        let stamp = duplex.stamp(
            quote!(&#clock #h1::server::date::Clock),
            duplex.retention(paths),
            upgrade.then(|| quote!(::std::vec::Vec<::core::primitive::u8>)),
        );
        let egress = if clear.is_some() || matches!(duplex, duplex::State::Enabled) {
            let http = &paths.http;
            quote!(#http::o3::buffer::resident::bound::Unbounded)
        } else {
            let driver = syn::Lifetime::new("'d", Span::call_site());
            decode::egress(paths, plan.spec, &plan.entries, &driver)
        };
        let streams = plan.entries.iter().any(serve::RouteSpec::is_streaming);
        let state = State::new(paths, plan, &ops, clear.is_some());
        Self {
            cleartext: clear,
            upgrade,
            streaming: streams,
            stamp,
            egress_bound: egress,
            source: plan,
            operations: ops,
            state,
        }
    }

    pub(in crate::app::serve) fn has_tasks(&self) -> bool {
        self.streaming
            || self
                .source
                .entries
                .iter()
                .any(|item| matches!(item.mode, serve::Mode::Fiber { .. }))
    }

    pub(in crate::app::serve) fn compression(&self, paths: &Paths) -> TokenStream {
        let h1 = &paths.h1;
        let routes = self
            .source
            .entries
            .iter()
            .filter(|entry| matches!(entry.mode, serve::Mode::Sync))
            .map(|entry| &entry.entry.route);
        quote! {
            <#h1::wire::output::Select<{
                false #( || ::core::matches!(
                    <#routes as #h1::route::PolicyOf>::POLICY.mode,
                    #h1::route::Mode::Gzip | #h1::route::Mode::RequiredGzip,
                ) )*
            }> as #h1::wire::output::Selected>::Compression
        }
    }

    pub(in crate::app::serve) fn frame(&self, paths: &Paths) -> TokenStream {
        if self.streaming {
            let h1 = &paths.h1;
            quote!(#h1::server::payload::Frame<'d>)
        } else {
            quote!(::core::convert::Infallible)
        }
    }

    pub(in crate::app::serve) fn output(&self, paths: &Paths) -> TokenStream {
        let core = &paths.core;
        let frame = self.frame(paths);
        quote!(#core::manifold::Content<'d, #frame>)
    }

    pub(super) fn connection(&self, paths: &Paths, state: TokenStream) -> TokenStream {
        let h1 = &paths.h1;
        let active = if self.streaming {
            let active = &self.state.active;
            quote!(#active::Idle)
        } else {
            quote!(::core::default::Default::default())
        };
        quote! {
            #h1::session::Conn {
                recv: ::core::default::Default::default(),
                receive: ::core::default::Default::default(),
                state: #state,
                response: #h1::session::raw::Response {
                    active: #active,
                    session: ::core::default::Default::default(),
                    reason: ::core::option::Option::None,
                    connection: #h1::wire::head::Connection::KeepAlive,
                },
                transitions: ::core::default::Default::default(),
            }
        }
    }

    pub(super) fn heads(
        &self,
    ) -> impl Iterator<Item = (usize, &serve::RouteSpec<'spec, serve::Mode<'spec>>)> {
        self.source
            .entries
            .iter()
            .enumerate()
            .filter(|(index, _)| self.operations[*index] == *index)
    }
}
