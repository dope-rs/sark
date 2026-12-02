use proc_macro2::TokenStream;
use quote::quote;

use handle::head;

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    runtime::paths::Paths,
};

pub(in crate::app::serve) fn egress<M>(
    paths: &Paths,
    spec: &spec::Spec,
    entries: &[serve::RouteSpec<'_, M>],
    lifetime: &syn::Lifetime,
) -> TokenStream {
    let ns_core = &paths.core;
    let ns_http = &paths.http;
    let state = spec.state.ty();

    let bounds = entries.iter().map(|item| {
        let route = &item.entry.route;
        match item.kind {
            spec::Kind::Fiber | spec::Kind::Sync | spec::Kind::Stream => quote! {
                <#route as #ns_core::manifold::Route<#state>>::Bound<#lifetime>
            },
            spec::Kind::Duplex => quote! {
                #ns_http::o3::buffer::resident::bound::AtMost<0>
            },
        }
    });
    let guards = entries
        .iter()
        .flat_map(|item| item.entry.guards.iter())
        .map(|guard| {
            quote! {
                <#guard as #ns_core::route::guard::Guard<#state>>::Egress<#lifetime>
            }
        });
    bounds.chain(guards).fold(
        quote!(#ns_http::o3::buffer::resident::bound::AtMost<0>),
        |left, right| quote!(#ns_http::o3::buffer::resident::bound::Max<#left, #right>),
    )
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
        let definitions = &self.definitions;
        let decode = &self.method;
        let full = &self.full;
        quote! {
            #definitions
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
        let n_head = symbols.local("__head");

        let ns_core = &paths.core;
        let ns_http = &paths.http;

        let prefix = spec.state_generics.ident("__SARK_PREFIX");
        let head_ty = &head.names.prepared_ident;
        let plan = &head.names.head_plan;
        let cause = &head.names.cause;
        let scope = spec.request_scope(entries.iter().map(|item| item.entry));
        let parameters = scope.declaration();
        let arguments = scope.application();
        let context_bounds =
            spec.scoped_request_bounds(paths, &scope, entries.iter().map(|item| item.entry));
        let environment = symbols.lifetime("env");
        let typed_head = quote!(#head_ty #arguments);
        let state_ty = spec.state.ty();
        let vis = &spec.vis;
        let mut variants = TokenStream::new();
        for item in entries {
            let entry = item.entry;
            let schema = entry.schema(paths, state_ty, &environment);
            let variant = &item.prepared;
            let projected = quote! {
                <<#schema as #ns_core::route::Schema>::Head
                    as #ns_core::request::raw::Projection<#schema>>::Data<
                        #ns_http::field::metadata::section::storage::Bytes,
                    >
            };
            let parsed = if entry.guards.is_empty() {
                projected.clone()
            } else {
                quote! {
                    #ns_core::request::raw::Parsed<
                        #ns_core::request::Head<
                            #ns_http::field::metadata::section::storage::Bytes,
                            <#schema as #ns_core::route::Schema>::Frame,
                        >,
                        #schema,
                    >
                }
            };
            let length = quote!(::core::option::Option<::core::primitive::usize>);
            variants.extend(quote!(#variant(#parsed, #length),));
        }
        let plan_definition = &head.plan;
        let causes = &head.causes;
        let definitions = quote! {
            #plan_definition
            #causes
            #[doc(hidden)]
            #vis enum #head_ty #parameters
            where #context_bounds
            { #variants }
        };
        let full = head.parse(paths, spec, entries, false, None);
        let selected = head.parse(paths, spec, entries, true, None);
        let bound = egress(
            paths,
            spec,
            entries,
            &syn::Lifetime::new("'d", proc_macro2::Span::call_site()),
        );
        let full = quote! {
            #[inline(always)]
            fn try_prefixed<const #prefix: ::core::primitive::usize>(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    #ns_http::field::metadata::packed::Decoded<#ns_http::o3::buffer::pool::Span, #prefix>,
                    #ns_http::field::metadata::section::state::Selected<
                        #ns_http::field::metadata::section::rules::RetainRaw<#prefix>,
                    >,
                >,
            ) -> ::core::result::Result<Self::Head, #ns_core::decode::HeadError<Self::Cause>> {
                #full
            }
        };
        let tokens = quote! {
            type Head = #typed_head;
            type Plan = #plan;
            type Cause = #cause;
            type Egress = #bound;

            #[inline(always)]
            fn try_full(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    #ns_http::field::metadata::packed::Decoded,
                    #ns_http::field::metadata::section::state::Selected<
                        #ns_http::field::metadata::section::rules::RetainRaw,
                    >,
                >,
            ) -> ::core::result::Result<
                Self::Head,
                #ns_core::decode::HeadError<Self::Cause>,
            > {
                #ns_core::decode::Full::try_prefixed::<0>(self, #n_head)
            }

            #[inline(always)]
            fn try_head(
                &self,
                #n_head: #ns_http::field::metadata::section::state::RetainedHead<
                    <#plan as #ns_http::field::metadata::section::Policy>::Block,
                    #ns_http::field::metadata::section::state::Selected<#plan>,
                >,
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
            definitions,
        }
    }
}
