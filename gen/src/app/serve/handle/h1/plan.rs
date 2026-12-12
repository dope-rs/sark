use std::{collections::BTreeMap, mem};

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};

use crate::{
    app::{
        inputs::Body,
        serve::{
            self,
            bounds::{Bounds, Http},
            duplex,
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
    pub(in crate::app::serve) state: State,
    pub(in crate::app::serve) calls: Bounds,
}

pub(in crate::app::serve) struct State {
    pub(super) name: syn::Ident,
    pub(super) tag: syn::Ident,
    pub(super) active: TokenStream,
    pub(super) inputs: Vec<Layouts>,
    pub(super) cancel: TokenStream,
    pub(in crate::app::serve) definition: TokenStream,
    pub(in crate::app::serve) ty: TokenStream,
    pub(in crate::app::serve) bounds: TokenStream,
}

#[derive(Default)]
pub(super) struct Layouts {
    pub(super) codec: TokenStream,
    pub(super) open: [TokenStream; 2],
    pub(super) finish: TokenStream,
}

impl State {
    fn new(paths: &Paths, plan: &serve::ProtocolPlan<'_>) -> Self {
        let spec = plan.spec;
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let symbols = &spec.state_generics;
        let state = spec.state.ty();
        let [query_i, query_c, query_f] =
            symbols.lives(["__query_input", "__query_cursor", "__query_fresh"]);
        let id = symbols.ident("__ID");
        let name = format_ident!("__{}H1State", spec.name);
        let tag = format_ident!("__{}H1Tag", spec.name);
        let active = quote!(#h1::session::output::raw::Active);
        let mut bodies = plan
            .entries
            .iter()
            .enumerate()
            .filter(|entry| !entry.1.entry.mode.is_upgrade())
            .peekable();
        let mut input_v = Vec::new();
        let mut work_v = Vec::new();
        let mut bounds = Vec::new();
        let mut own_b = Vec::new();
        let mut params = Vec::new();
        let mut args = Vec::new();
        if bodies.peek().is_some() {
            params.push(quote!(__Exchange));
            args.push(quote!(#core::life::exchange::Id<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>, u64
            >));
        }
        let mut tags = Vec::new();
        let mut variants = vec![quote!(Empty = 0,)];
        for item in &plan.entries {
            let upgrade = item.entry.mode.is_upgrade();
            let request = &item.schema;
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
            if !upgrade && item.entry.request.query {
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
            let line = route::line_type(paths, request, item.entry);
            let project = route::projection(paths, request, upgrade);
            let storage = route::storage(paths, request, &line, &project);
            if upgrade {
                bounds.push(quote! {
                    <#request as #core::route::Schema>::Head:
                        #core::request::Read<#request>,
                });
            } else {
                let check = handle::guard_type(&item.entry.guards).map(|guard| {
                    quote! {
                        #storage::Source: #h1::session::Check<
                            'd, #state, #guard, &'static #http::method::Method,
                        >,
                    }
                });
                let finished = (!matches!(item.mode, serve::Mode::Fiber { .. })).then(|| {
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
                            #query_i, #query_c, #query_f, #request, #project, #line,
                            Wire = &#query_i mut #h1::Cursor<#query_c, #query_f>,
                            Head = #http::h1::head::line::Request<&#query_i mut #h1::Cursor<#query_c, #query_f>>,
                        >,
                    #check
                });
            }
        }
        let mut input_p = BTreeMap::new();
        let mut proofs = Vec::new();
        let [request, life, root, selected] =
            symbols.idents(["request", "lifecycle", "__request_root", "__selected"]);
        let mut cancel = TokenStream::new();
        let mut inputs =
            Vec::with_capacity(bodies.clone().next_back().map_or(0, |item| item.0 + 1));
        for (index, item) in bodies {
            let task = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => Some(fiber.body),
                _ => None,
            };
            let mut row = Layouts::default();
            let mut decls = [const { None }; 4];
            let build = |stage: Stage, fixed| {
                stage.h1_product(paths, symbols, &tag, &item.schema, task, fixed)
            };
            for (phase, stage, fixed) in Stage::h1(&item.mode, item.is_bodyless()) {
                let closed = stage.is_h1_done();
                let variant = format_ident!("{phase}{index:04}");
                let body_tag = format_ident!("{tag}{phase}{index:04}");
                let discr = syn::LitInt::new(&variants.len().to_string(), tag.span());
                tags.push(quote!(const #body_tag: #tag = #discr;));
                let slot = match stage {
                    Stage::Receiving(Phase::Finished) => 2,
                    Stage::BufferedFinish => 3,
                    _ => usize::from(fixed),
                };
                let (fields, layout) = decls[slot].get_or_insert_with(|| {
                    let mut product = build(stage, fixed);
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
                            let concrete = mem::replace(argument, quote!(#param));
                            input_p
                                .entry(param.to_string())
                                .or_insert((param, concrete));
                        } else if *field == "exchange" {
                            *argument = quote!(__Exchange);
                        }
                    }
                    let layout = Product::h1_layout(paths, &tag, &product.fields);
                    proofs.push(Product::proof(&layout, false));
                    let fields = product.fields();
                    if !fixed && !closed {
                        row.codec = product.codec;
                    }
                    (fields, product.layout)
                });
                let method = if stage == Stage::BufferedFinish {
                    format_ident!("cancel_buf")
                } else {
                    format_ident!("cancel")
                };
                cancel.extend(quote! {
                    #name::#variant { .. } => unsafe {
                        let #selected =
                            #http::o3::mem::slot::raw::Adopt::occupied(#root.cast::<#layout>());
                        <#layout>::#method(#selected, 0 as #tag, #life);
                    },
                });
                if !closed {
                    input_v.push(variant.clone());
                }
                if phase != "InputFixed" && phase != "InputChunked" {
                    work_v.push(variant.clone());
                }
                variants.push(quote!(#variant { #fields } = #body_tag,));
            }
            let [chunk, fixed, finish, _] = decls;
            row.open = [chunk, fixed].map(|slot| slot.map(|slot| slot.1).unwrap_or_default());
            if let Some(done) = finish {
                row.finish = done.1;
            } else if task.is_some() {
                row.finish = build(Stage::Receiving(Phase::Finished), false).layout;
            }
            inputs.resize_with(index, Layouts::default);
            inputs.push(row);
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
        let repr = serve::tag_repr(variants.len() - 1);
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
            }
        };
        let ty = quote!(#name #args);
        let bounds = quote!(#(#own_b)* #(#bounds)*);
        Self {
            name,
            tag,
            active,
            inputs,
            cancel: quote! {
                let #root = ::core::ptr::from_mut(#request);
                match unsafe { &mut *#root } { #cancel _ => {} }
            },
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
        let fixed = if empty {
            quote!(0 as #tag)
        } else {
            let fixed = format_ident!("{tag}InputFixed{index:04}");
            quote!(#fixed)
        };
        let chunked = format_ident!("{tag}InputChunked{index:04}");
        let state = &self.ty;
        (
            fixed,
            quote!(#chunked),
            quote!(const { <#state>::__INPUT_LAYOUT };),
        )
    }
}

impl<'source, 'spec> H1Plan<'source, 'spec> {
    pub(in crate::app::serve) fn new(
        paths: &Paths,
        plan: &'source serve::ProtocolPlan<'spec>,
        clear: Option<&'source TokenStream>,
    ) -> Self {
        let upgrade = plan
            .entries
            .iter()
            .any(|route| route.entry.mode.is_upgrade());
        let duplex = plan.duplex.state();
        let clock = plan.spec.state_generics.lifetime("clock");
        let http = &paths.http;
        let stamp = duplex.stamp(
            quote!(&#clock #http::field::date::Clock),
            duplex.retention(paths),
            upgrade.then(|| quote!(::std::vec::Vec<::core::primitive::u8>)),
        );
        let egress = if clear.is_some() || matches!(duplex, duplex::State::Enabled) {
            quote!(#http::o3::buffer::resident::bound::Unbounded)
        } else {
            let driver = syn::Lifetime::new("'d", Span::call_site());
            decode::egress(paths, plan.spec, &plan.entries, &driver)
        };
        let streams = plan.entries.iter().any(serve::RouteSpec::is_streaming);
        let state = State::new(paths, plan);
        Self {
            cleartext: clear,
            calls: Http::One.bounds(paths, plan),
            upgrade,
            streaming: streams,
            stamp,
            egress_bound: egress,
            source: plan,
            state,
        }
    }

    pub(in crate::app::serve) fn has_tasks(&self, exec: &serve::Execution<'_, '_>) -> bool {
        self.streaming || !exec.fibers().is_empty()
    }

    pub(in crate::app::serve) fn compression(&self, paths: &Paths) -> TokenStream {
        let h1 = &paths.h1;
        let http = &paths.http;
        let routes = self
            .source
            .entries
            .iter()
            .filter(|entry| matches!(entry.mode, serve::Mode::Sync))
            .map(|entry| &entry.entry.route);
        quote! {
            <#h1::wire::output::Select<{
                false #( || ::core::matches!(
                    <#routes as #http::payload::response::dispatch::route::PolicyOf>::POLICY.mode,
                    #http::payload::response::dispatch::route::Mode::Gzip | #http::payload::response::dispatch::route::Mode::RequiredGzip,
                ) )*
            }> as #h1::wire::output::Selected>::Compression
        }
    }

    pub(in crate::app::serve) fn frame(&self, paths: &Paths) -> TokenStream {
        if self.streaming {
            let h1 = &paths.h1;
            quote!(#h1::session::output::Frame<'d>)
        } else {
            quote!(::core::convert::Infallible)
        }
    }

    pub(in crate::app::serve) fn output(&self, paths: &Paths) -> TokenStream {
        let core = &paths.core;
        let frame = self.frame(paths);
        quote!(#core::manifold::Content<'d, #frame>)
    }

    pub(super) fn connection(
        &self,
        paths: &Paths,
        state: TokenStream,
        prefix: TokenStream,
    ) -> TokenStream {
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
                prefix: #prefix,
                receive: ::core::default::Default::default(),
                state: #state,
                response: #h1::session::output::raw::Response {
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
        self.source.entries.iter().enumerate()
    }
}
