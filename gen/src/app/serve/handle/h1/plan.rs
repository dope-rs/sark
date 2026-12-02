use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::{
    app::{serve, serve::duplex},
    runtime::paths::Paths,
};

use super::{
    super::task::body::{Phase, Product, Stage},
    route,
};

impl serve::RouteSpec<'_, serve::Mode<'_>> {
    pub(super) fn empty_body(&self) -> bool {
        use crate::app::route::Method;
        matches!(self.entry.method, Method::Get | Method::Head)
    }

    pub(super) fn streams_response(&self) -> bool {
        self.entry.method != crate::app::route::Method::Head
            && match &self.mode {
                serve::Mode::Fiber { fiber, .. } => fiber.stream,
                mode => matches!(mode, serve::Mode::Stream { .. }),
            }
    }
}

pub(in crate::app::serve) struct H1Plan<'source, 'spec> {
    pub(in crate::app::serve) cleartext: Option<&'source TokenStream>,
    pub(in crate::app::serve) duplex: &'source duplex::Plan<'spec>,
    entries: &'source [serve::RouteSpec<'spec, serve::Mode<'spec>>],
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
    fn new(
        paths: &Paths,
        plan: &serve::ProtocolPlan<'_>,
        operations: &[usize],
        cleartext: bool,
    ) -> Self {
        let spec = plan.spec;
        let core = &paths.core;
        let http = &paths.http;
        let h1 = &paths.h1;
        let fiber = &paths.fiber;
        let symbols = &spec.state_generics;
        let state = spec.state.ty();
        let environment = symbols.lifetime("env");
        let [query_input, query_cursor, query_fresh] =
            symbols.lives(["__query_input", "__query_cursor", "__query_fresh"]);
        let id = symbols.ident("__ID");
        let name = format_ident!("__{}H1State", spec.name);
        let header = quote!(#h1::wire::head::Header);
        let tag = format_ident!("__{}H1Tag", spec.name);
        let active = quote!(#h1::session::Active);
        let selected: Vec<_> = plan
            .entries
            .iter()
            .enumerate()
            .filter(|(index, _)| operations[*index] == *index)
            .collect();
        let bodies: Vec<_> = selected
            .iter()
            .copied()
            .filter(|(_, item)| !item.entry.upgrade && !item.empty_body())
            .collect();
        let mut input_variants = Vec::new();
        let mut work_variants = Vec::new();
        let has_bodies = !bodies.is_empty();
        let has_receivers = bodies
            .iter()
            .any(|(_, item)| matches!(item.mode, serve::Mode::Fiber { .. }));
        let mut bounds = Vec::new();
        let mut own_bounds = Vec::new();
        let mut parameters = Vec::new();
        let mut arguments = Vec::new();
        if has_bodies {
            parameters.push(quote!(__Exchange));
            arguments.push(quote!(#core::life::exchange::Id<
                #fiber::dope::manifold::network::listener::conn::Id<'d, #id>, u64
            >));
        }
        if has_receivers {
            parameters.push(quote!(__RequestId));
            arguments.push(quote!(#http::request::Id<'d>));
        }
        let line = route::line_owner(paths);
        let cold = route::cold_type(paths, &header);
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
        if cleartext {
            variants.push(quote!(Prefix { prefix: #http::preface::Prefix },));
        }
        for (index, item) in selected {
            let variant = Self::head(index);
            let parameter = format_ident!("__Header{index:04}");
            let request = item.entry.schema(paths, state, &environment);
            if let serve::Mode::Fiber { fiber, .. } = &item.mode {
                let codec = match &fiber.body {
                    crate::app::inputs::Body::Discarded => Some(quote!(())),
                    crate::app::inputs::Body::Segmented => Some(quote!(#core::body::Segmented)),
                    crate::app::inputs::Body::Json | crate::app::inputs::Body::Contiguous => None,
                };
                if let Some(codec) = codec {
                    let bound = quote!(#request: #core::route::Own<'d, Codec = #codec>,);
                    own_bounds.push(bound);
                }
            }
            if !item.entry.upgrade && item.entry.request.query {
                let source = quote!(#http::h1::head::line::Request<
                    &#query_input mut #h1::Cursor<#query_cursor, #query_fresh>
                >);
                bounds.push(quote! {
                    for<#query_input, #query_cursor, #query_fresh> #source:
                        ::core::borrow::Borrow<
                            <<#request as #core::route::Schema>::Query
                                as #core::route::field::query::Fields<#request>>::Input<
                                    #source, #http::h1::head::line::Parts,
                                >,
                        >,
                });
            }
            let line = route::line_type(paths, &request, item.entry);
            let projection = route::projection(paths, &request, item.entry.upgrade);
            let storage = route::storage(paths, &request, &line, &projection);
            let admission = if item.entry.upgrade {
                quote!(#h1::wire::head::Upgrade)
            } else {
                quote!(())
            };
            if item.entry.upgrade {
                bounds.push(quote! {
                    <#request as #core::route::Schema>::Head:
                        #core::request::raw::Read<#request>,
                });
            } else {
                let check =
                    crate::app::serve::handle::guard_type(&item.entry.guards).map(|guard| {
                        quote! {
                            #storage::Source: #h1::session::raw::Check<
                                'd, #state, #guard, &'static #http::method::Method,
                            >,
                        }
                    });
                bounds.push(quote! {
                    #projection: #h1::wire::head::Storage<#request, #line>,
                    #check
                });
            }
            parameters.push(quote!(#parameter));
            arguments.push(route::ty(paths, &header, &request, &storage, &admission));
            let head_tag = format_ident!("{tag}Head{index:04}");
            let discriminant = syn::LitInt::new(&variants.len().to_string(), tag.span());
            tags.push(quote!(const #head_tag: #tag = #discriminant;));
            variants.push(quote!(#variant { header: #parameter } = #head_tag,));
        }
        let mut input_parameters = std::collections::BTreeMap::new();
        let mut input_proofs = Vec::new();
        for (index, item) in bodies {
            let request = item.entry.schema(paths, state, &environment);
            let task = match &item.mode {
                serve::Mode::Fiber { fiber, .. } => Some(fiber.body),
                _ => None,
            };
            for (phase, stage, fixed) in item.h1_stages() {
                let closed = matches!(stage, Stage::Receiving(Phase::Finished));
                let variant = format_ident!("{phase}{index:04}");
                let body_tag = format_ident!("{tag}{phase}{index:04}");
                let discriminant = syn::LitInt::new(&variants.len().to_string(), tag.span());
                tags.push(quote!(const #body_tag: #tag = #discriminant;));
                let mut product = stage.h1_product(paths, symbols, &tag, &request, task, fixed);
                for (field, argument) in &mut product.fields {
                    let parameter = match *field {
                        "fields" => Some(format_ident!("__Fields{index:04}")),
                        "body" => {
                            let body = if closed {
                                "Finished"
                            } else if fixed {
                                "FixedOpen"
                            } else {
                                "Open"
                            };
                            Some(format_ident!("__{body}{index:04}"))
                        }
                        "ingress" => Some(format_ident!("__Ingress{index:04}")),
                        _ => None,
                    };
                    if let Some(parameter) = parameter {
                        input_parameters
                            .entry(parameter.to_string())
                            .or_insert((parameter.clone(), argument.clone()));
                        *argument = quote!(#parameter);
                    } else {
                        match *field {
                            "exchange" => *argument = quote!(__Exchange),
                            "id" if task.is_some() => *argument = quote!(__RequestId),
                            _ => {}
                        }
                    }
                }
                let layout = Product::h1_layout(paths, &tag, &product.fields);
                input_proofs.push(Product::proof(&layout, false));
                let fields = product.fields();
                if !closed {
                    input_variants.push(variant.clone());
                }
                if phase != "InputFixed" && phase != "InputChunked" {
                    work_variants.push(variant.clone());
                }
                variants.push(quote!(#variant { #fields } = #body_tag,));
            }
        }
        for (parameter, argument) in input_parameters.into_values() {
            parameters.push(quote!(#parameter));
            arguments.push(argument);
        }
        let input_test = if input_variants.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self, #(#name::#input_variants { .. })|*))
        };
        let work_test = if work_variants.is_empty() {
            quote!(false)
        } else {
            quote!(matches!(self, #(#name::#work_variants { .. })|*))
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
        let parameters = (!parameters.is_empty()).then(|| quote!(<#(#parameters),*>));
        let arguments = (!arguments.is_empty()).then(|| quote!(<#(#arguments),*>));
        let input_layout = (!input_proofs.is_empty()).then(|| {
            quote! {
                impl #parameters #name #parameters {
                    const __INPUT_LAYOUT: () = { #(#input_proofs)* };
                }
            }
        });
        let definition = quote! {
            type #tag = #repr;
            #(#tags)*
            #[repr(#repr)]
            pub enum #name #parameters {
                #(#variants)*
            }
            #input_layout
            impl #parameters #h1::session::drive::Request for #name #parameters {
                fn has_input(&self) -> bool { #input_test }
                fn has_work(&self) -> bool { #work_test }
                fn clear(&mut self) { *self = Self::Empty; }
                fn pending_line(&mut self, source: #line) {
                    *self = Self::Line { source };
                }
            }
        };
        let ty = quote!(#name #arguments);
        let bounds = quote!(#(#own_bounds)* #(#bounds)*);
        Self {
            name,
            header,
            tag,
            active,
            definition,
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
        cleartext: Option<&'source TokenStream>,
    ) -> Self {
        let mut upgrade = false;
        let mut sync = std::collections::BTreeMap::new();
        let mut operations = Vec::with_capacity(plan.entries.len());
        for (index, route) in plan.entries.iter().enumerate() {
            let entry = route.entry;
            upgrade |= entry.upgrade;
            let operation = if matches!(route.mode, serve::Mode::Sync)
                && entry.guards.is_empty()
                && entry.route.qself.is_none()
                && let Some(handler) = entry.route.path.get_ident()
            {
                *sync.entry((entry.method, handler)).or_insert(index)
            } else {
                index
            };
            operations.push(operation);
        }
        let duplex = plan.duplex.state();
        let clock = plan.spec.state_generics.lifetime("clock");
        let h1 = &paths.h1;
        let stamp = duplex.stamp(
            quote!(&#clock #h1::server::date::Clock),
            duplex.retention(paths),
            upgrade.then(|| quote!(::std::vec::Vec<::core::primitive::u8>)),
        );
        let egress_bound = if cleartext.is_some() || matches!(duplex, duplex::State::Enabled) {
            let http = &paths.http;
            quote!(#http::o3::buffer::resident::bound::Unbounded)
        } else {
            let driver = syn::Lifetime::new("'d", proc_macro2::Span::call_site());
            serve::handle::decode::egress(paths, plan.spec, &plan.entries, &driver)
        };
        let streaming = plan.entries.iter().any(serve::RouteSpec::streams_response);
        let state = State::new(paths, plan, &operations, cleartext.is_some());
        Self {
            cleartext,
            upgrade,
            streaming,
            stamp,
            egress_bound,
            duplex: &plan.duplex,
            entries: &plan.entries,
            operations,
            state,
        }
    }

    pub(in crate::app::serve) fn has_tasks(&self) -> bool {
        self.streaming
            || self
                .entries
                .iter()
                .any(|item| matches!(item.mode, serve::Mode::Fiber { .. }))
    }

    pub(in crate::app::serve) fn compression(&self, paths: &Paths) -> TokenStream {
        let h1 = &paths.h1;
        let routes = self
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
                chunked: ::core::default::Default::default(),
                ranges: ::core::default::Default::default(),
                state: #state,
                discard_remaining: 0,
                active: #active,
                session: ::core::default::Default::default(),
                deferred_action: ::core::option::Option::None,
                deferred: #h1::wire::head::Connection::KeepAlive,
                transitions: ::core::default::Default::default(),
            }
        }
    }

    pub(super) fn heads(
        &self,
    ) -> impl Iterator<Item = (usize, &serve::RouteSpec<'spec, serve::Mode<'spec>>)> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(index, _)| self.operations[*index] == *index)
    }
}
