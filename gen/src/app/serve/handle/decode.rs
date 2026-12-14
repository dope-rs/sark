use proc_macro2::TokenStream;
use quote::quote;
use std::iter;

use crate::{
    app::{
        serve::{self, bounds::Schema, handle::head},
        spec,
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve) fn egress<M>(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, M>],
) -> TokenStream {
    let ns_core = &paths.core;
    let state = spec.state.ty();

    let bounds = entries.iter().map(|item| {
        let route = &item.entry.route;
        match item.entry.mode {
            spec::Mode::Duplex { .. } => quote!(#ns_core::o3::buffer::resident::bound::AtMost<0>),
            spec::Mode::Sync | spec::Mode::Stream { .. } | spec::Mode::Fiber { .. } => {
                quote!(<#route as #ns_core::manifold::Route<#state>>::Bound<'d>)
            }
        }
    });
    let guards = entries
        .iter()
        .flat_map(|item| item.entry.guards.iter())
        .map(|guard| quote!(<#guard as #ns_core::route::guard::Guard<#state>>::Egress<'d>));
    let mut count = 0;
    let mut tail = quote!(#ns_core::o3::buffer::resident::bound::AtMost<0);
    let max = quote!(#ns_core::o3::buffer::resident::bound::Max<);
    tail.extend(bounds.chain(guards).flat_map(|leaf| {
        count += 1;
        [quote!(>,), leaf]
    }));
    iter::repeat_n(max, count)
        .chain([tail, quote!(>)])
        .collect()
}

pub(super) struct Decode {
    method: TokenStream,
    full: TokenStream,
    definitions: TokenStream,
}

impl Decode {
    pub(super) fn implement(
        &self,
        paths: &Paths,
        params: &TokenStream,
        target: TokenStream,
    ) -> TokenStream {
        let core = &paths.core;
        let defs = &self.definitions;
        let decode = &self.method;
        let full = &self.full;
        quote! {
            #defs
            impl #params #core::decode::Decode<'d> for #target { #decode }
            impl #params #core::decode::Full<'d> for #target { #full }
        }
    }

    pub(super) fn build<M>(
        paths: &Paths,
        spec: &spec::Spec,
        head: &head::Head,
        entries: &[serve::RouteSpec<'_, M>],
    ) -> Self {
        let symbols = &spec.state_generics;
        let n_head = symbols.ident("__head");

        let ns_core = &paths.core;

        let prefix = spec.state_generics.ident("__SARK_PREFIX");
        let head_ty = &head.names.prepared_ident;
        let plan = &head.names.head_plan;
        let scope = spec.scope(entries.iter().map(|item| item.entry));
        let params = scope.declaration();
        let args = scope.application();
        let ctx_b = Schema::requests(&scope, entries.iter());
        let head_out = quote!(#head_ty #args);
        let vis = spec.vis.item([head_ty]);
        let mut variants = TokenStream::new();
        let mut cases = TokenStream::new();
        let mut errors = Vec::new();
        let mut types = Vec::new();
        for (index, item) in entries.iter().enumerate() {
            let entry = item.entry;
            let schema = &item.schema;
            let variant = &item.prepared;
            if entry.request.any() {
                let param = symbols.ident(&format!("__Cause{index}"));
                cases.extend(quote!(#variant(#param),));
                errors.push(quote!(<#schema as #ns_core::request::Fields>::Error));
                types.push(param);
            }
            let project = quote! {
                <<#schema as #ns_core::route::Schema>::Head
                    as #ns_core::request::Projection<#schema>>::Data<
                        #ns_core::http::field::metadata::section::storage::Bytes,
                    >
            };
            let parsed = if entry.guards.is_empty() {
                project.clone()
            } else {
                quote! {
                    #ns_core::request::binding::Parsed<
                        #ns_core::request::binding::Head<
                            #ns_core::http::field::metadata::section::storage::Bytes,
                            <#schema as #ns_core::route::Schema>::Frame,
                        >,
                        #schema,
                    >
                }
            };
            let length = quote!(::core::option::Option<::core::primitive::usize>);
            variants.extend(quote!(#variant(#parsed, #length),));
        }
        let plan_def = &head.plan;
        let (cause, causes) = if cases.is_empty() {
            (quote!(::core::convert::Infallible), TokenStream::new())
        } else {
            let id = &head.names.cause;
            let vis = spec.vis.item([id]);
            (
                quote!(#id<#(#errors),*>),
                quote! {
                    #[doc(hidden)]
                    #[derive(::core::fmt::Debug)]
                    #vis enum #id<#(#types),*> { #cases }
                },
            )
        };
        let defs = quote! {
            #plan_def
            #causes
            #[doc(hidden)]
            #vis enum #head_ty #params
            where #ctx_b
            { #variants }
        };
        let full = head.parse(paths, spec, entries, false, None);
        let selected = head.parse(paths, spec, entries, true, None);
        let bound = egress(paths, spec, entries);
        let full = quote! {
            fn try_prefixed<const #prefix: ::core::primitive::usize>(
                &self,
                #n_head: #ns_core::http::field::metadata::section::state::decode::Head<
                    #ns_core::http::field::metadata::section::rules::RetainRaw<#prefix>,
                >,
            ) -> ::core::result::Result<Self::Head, #ns_core::decode::HeadError<Self::Cause>> {
                #full
            }
        };
        let tokens = quote! {
            type Head = #head_out;
            type Plan = #plan;
            type Cause = #cause;
            type Egress = #bound;

            fn try_head(
                &self,
                #n_head: #ns_core::http::field::metadata::section::state::decode::Head<#plan>,
            ) -> ::core::result::Result<
                Self::Head,
                #ns_core::decode::HeadError<Self::Cause>,
            > {
                #selected
            }

        };
        Self {
            method: tokens,
            full,
            definitions: defs,
        }
    }
}
