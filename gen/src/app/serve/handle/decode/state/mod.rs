use handle::head;
use proc_macro2::TokenStream;

use crate::{
    app::{
        serve::{self, handle},
        spec,
    },
    macros::tokens::local,
    runtime::paths::Paths,
    types,
};

mod flow;

pub(in crate::app::serve::handle) struct State {
    pub(in crate::app::serve::handle) prepared: TokenStream,
    pub(in crate::app::serve::handle) prepared_ident: syn::Ident,
    pub(in crate::app::serve::handle) scope: types::Generics,
    pub(in crate::app::serve::handle) request: syn::Ident,
    pub(in crate::app::serve::handle) guarded: syn::Ident,
    pub(in crate::app::serve::handle) guarded_routed: TokenStream,
    pub(in crate::app::serve::handle) guarded_methods: TokenStream,
    pub(in crate::app::serve::handle) definition: TokenStream,
}

struct Case<'a> {
    entry: &'a spec::Entry,
    guarded: bool,
    kind: spec::Kind,
    open: syn::Ident,
    finished: syn::Ident,
    open_fn: syn::Ident,
    done_fn: syn::Ident,
    variants: TokenStream,
    inspect: TokenStream,
    policy: TokenStream,
    fold: TokenStream,
    body: TokenStream,
    finish: TokenStream,
}

impl State {
    pub(super) fn build<M>(
        paths: &Paths,
        spec: &spec::Spec,
        head: &head::Head,
        entries: &[serve::RouteSpec<'_, M>],
        family_items: &TokenStream,
    ) -> Self {
        use quote::{format_ident, quote};

        let ns_core = &paths.core;
        let ns_http = &paths.http;
        let [v_body, v_slot] = ["body", "slot"].map(local);
        let [v_fold, v_visit] = ["fold", "visit"].map(local);
        let [v_head, v_len] = ["head", "content_length"].map(local);
        let [v_bound, v_limit, v_error, v_state] =
            ["boundary", "limit", "error", "state"].map(local);

        let scope = spec.request_scope(entries.iter().map(|item| item.entry));
        let driver_scope = spec.driver_scope(entries.iter().map(|item| item.entry));
        let driver_parameters = driver_scope.declaration();
        let driver_lives = &driver_scope.lifetimes;
        let driver_params = &driver_scope.parameters;
        let arguments = scope.application();
        let lives = &scope.lifetimes;
        let args = &scope.arguments;
        let bounds = spec.request_bounds(paths, entries.iter().map(|item| item.entry));
        let environment = spec.state_generics.lifetime("env");
        let [phase, payload_type, fold] = spec.state_generics.idents(["__Phase", "__Payload", "__Fold"]);
        let selected = &head.names.prepared_ident;
        let (prepared_ident, prepared) = spec.prepared(entries.iter().map(|item| item.entry));
        let ident = format_ident!("{}Request", spec.name);
        let family = format_ident!("{}RequestFamily", spec.name);
        let all_p = entries.iter().all(|item| item.entry.guards.is_empty());
        let all_g = entries.iter().all(|item| !item.entry.guards.is_empty());
        let mixed = !all_p && !all_g;
        let plain = if mixed { format_ident!("{}Plain", spec.name) } else { ident.clone() };
        let guarded = format_ident!("{}Guarded", spec.name);
        let plain_scope = spec.request_scope(entries.iter()
            .filter(|item| !mixed || item.entry.guards.is_empty()).map(|item| item.entry));
        let guarded_scope = spec.request_scope(entries.iter()
            .filter(|item| !mixed || !item.entry.guards.is_empty()).map(|item| item.entry));
        let plain_lives = &plain_scope.lifetimes;
        let plain_args = &plain_scope.arguments;
        let guarded_lives = &guarded_scope.lifetimes;
        let guarded_args = &guarded_scope.arguments;
        let guarded_params = &guarded_scope.parameters;
        let guarded_bounds = spec.request_bounds(paths, entries.iter()
            .filter(|item| !item.entry.guards.is_empty()).map(|item| item.entry));
        let mut guard_variants = Vec::new();
        let mut guard_bodies = Vec::new();
        let mut guard_inspect = Vec::new();
        let mut guard_finish = Vec::new();
        let mut guard_defer = Vec::new();
        let mut cases = Vec::with_capacity(entries.len());
        let mut admits = Vec::new();
        let mut start = Vec::with_capacity(entries.len());

        for item in entries {
            let entry = item.entry;
            let variant = &item.prepared;
            let slot = &item.request;
            let route = &entry.route;
            let schema = entry.schema(paths, spec.state.ty(), &environment);
            let slot_arguments = spec.request_scope(::core::iter::once(entry)).application();
            let open = format_ident!("{variant}Open");
            let finished = format_ident!("{variant}Finished");
            let [open_ty, done_ty, open_fn, done_fn] = match item.kind {
                spec::Kind::Sync => ["SyncOpen", "SyncFinished", "sync_open", "sync_done"],
                spec::Kind::Fiber => ["TaskOpen", "TaskFinished", "task_open", "task_done"],
                spec::Kind::Stream => [
                    "UnsupportedOpen",
                    "UnsupportedFinished",
                    "reject_open",
                    "reject_done",
                ],
                spec::Kind::Duplex => [
                    "DuplexOpen",
                    "DuplexFinished",
                    "duplex_open",
                    "duplex_done",
                ],
            }
            .map(|name| syn::Ident::new(name, proc_macro2::Span::call_site()));
            let policy = quote!(<#schema as #ns_core::route::Schema>::Body);
            let index = (item.kind == spec::Kind::Sync).then(|| quote!(<#policy>));
            let variants = quote! {
                #open(#slot #slot_arguments, #phase::#open_ty #index),
                #finished(#slot #slot_arguments, #phase::#done_ty #index),
            };
            let fold = quote! {
                Self::#open(#v_slot, #v_body) => #v_fold.#open_fn(#v_slot, #v_body),
                Self::#finished(#v_slot, #v_body) => #v_fold.#done_fn(#v_slot, #v_body),
            };
            let body = quote! {
                Self::#open(.., #v_body) => #v_visit.apply::<#policy>(
                    #ns_core::decode::state::body::Value::#open_ty(#v_body),
                ),
                Self::#finished(.., #v_body) => #v_visit.apply::<#policy>(
                    #ns_core::decode::state::body::Value::#done_ty(#v_body),
                ),
            };
            let inspect = quote! {
                Self::#open(.., #v_body) => #v_visit.apply::<#policy>(
                    #ns_core::decode::state::body::Mut::#open_ty(#v_body),
                ),
                Self::#finished(.., #v_body) => #v_visit.apply::<#policy>(
                    #ns_core::decode::state::body::Mut::#done_ty(#v_body),
                ),
            };
            let ended = if item.kind == spec::Kind::Sync {
                quote!(#phase::sync::<#policy>(#v_body))
            } else { quote!(#v_body) };
            let finish = quote! {
                Self::#open(#v_slot, #v_body) =>
                    ::core::result::Result::Ok(Self::#finished(#v_slot, #ended)),
                Self::#finished(..) => ::core::result::Result::Err(self),
            };
            let gated = !entry.guards.is_empty();
            let subset = if gated { &guarded } else { &plain };
            let (input, first, last) = match item.kind {
                spec::Kind::Sync => (
                    quote!(#v_body),
                    quote!(#payload_type::sync_open::<#policy>(#v_body)),
                    quote!(#payload_type::sync_done::<#policy>(#v_body)),
                ),
                spec::Kind::Duplex => (
                    quote!(()),
                    quote!(::core::default::Default::default()),
                    quote!(::core::default::Default::default()),
                ),
                spec::Kind::Fiber | spec::Kind::Stream => (
                    quote!(#v_body),
                    quote!(::core::convert::From::from(#v_body)),
                    quote!(::core::convert::From::from(#v_body)),
                ),
            };
            if gated {
                let raw = quote! {
                    #ns_core::request::raw::Parsed<
                        #ns_core::request::Head<
                            #ns_http::field::metadata::section::storage::Bytes,
                            <#schema as #ns_core::route::Schema>::Frame,
                        >,
                        #schema,
                    >
                };
                let length = (item.kind == spec::Kind::Duplex)
                    .then(|| quote!(::core::option::Option<::core::primitive::usize>,));
                let extra = (item.kind == spec::Kind::Duplex).then(|| quote!(#v_len,));
                guard_variants.push(quote! {
                    #open(#raw, #length #phase::#open_ty #index),
                    #finished(#raw, #length #phase::#done_ty #index),
                });
                guard_bodies.push(body.clone());
                guard_inspect.push(inspect.clone());
                guard_finish.push(quote! {
                    #guarded::#open(#v_head, #extra #v_body) =>
                        ::core::result::Result::Ok(#guarded::#finished(#v_head, #extra #ended)),
                    #guarded::#finished(..) => ::core::result::Result::Err(#v_state),
                });
                guard_defer.push(quote! {
                    #guarded::#open(#v_head, #extra #input) =>
                        #guarded::#open(#v_head, #extra #first),
                    #guarded::#finished(#v_head, #extra #input) =>
                        #guarded::#finished(#v_head, #extra #last),
                });
            } else {
                admits.push(quote! {
                    Self::#open(#v_slot, #input) => #ident::#open(#v_slot, #first),
                    Self::#finished(#v_slot, #input) => #ident::#finished(#v_slot, #last),
                });
            }

            let req_slot = match item.kind {
                spec::Kind::Duplex => {
                    quote! { #slot { head: #v_head, content_length: #v_len } }
                }
                spec::Kind::Sync | spec::Kind::Fiber | spec::Kind::Stream => {
                    quote! { #slot { head: #v_head } }
                }
            };
            let started = |phase: &syn::Ident, body: TokenStream| {
                let state = if gated {
                    let extra = (item.kind == spec::Kind::Duplex).then(|| quote!(#v_len,));
                    quote! { #guarded::#phase(#v_head, #extra #body) }
                } else {
                    quote! { #subset::#phase(#req_slot, #body) }
                };
                if all_p {
                    quote! { #ns_core::decode::request::Plain::new(#state) }
                } else if all_g {
                    quote! { #ns_core::decode::request::Guarded::new(#state) }
                } else if !gated {
                    quote! { #ns_core::decode::request::Start::plain(#state) }
                } else {
                    quote! { #ns_core::decode::request::Start::guarded(#state) }
                }
            };
            match item.kind {
                spec::Kind::Duplex => {
                    let open_v = started(&open, quote!(()));
                    let done_v = started(&finished, quote!(()));
                    start.push(quote! {
                        Self::#variant(#v_head, #v_len) => ::core::result::Result::Ok(match #v_bound {
                            #ns_core::manifold::stream::Boundary::End => #done_v,
                            #ns_core::manifold::stream::Boundary::More => #open_v,
                        })
                    });
                }
                spec::Kind::Sync | spec::Kind::Fiber | spec::Kind::Stream => {
                    let open_v = started(&open, quote!(#v_body));
                    let done_v = started(&finished, quote!(#v_body));
                    start.push(quote! {
                        Self::#variant(#v_head, #v_len) => match #ns_core::body::admit::Plan::new(
                            <#schema as #ns_core::route::Schema>::BODY_RETENTION,
                            #route::MAX_BODY,
                            #ns_core::body::admit::Length::from_option(#v_len),
                        ).try_start(#v_limit, #v_bound) {
                            ::core::result::Result::Ok(
                                #ns_core::body::admit::Start::Open(#v_body),
                            ) => ::core::result::Result::Ok(#open_v),
                            ::core::result::Result::Ok(
                                #ns_core::body::admit::Start::Finished(#v_body),
                            ) => ::core::result::Result::Ok(#done_v),
                            ::core::result::Result::Err(#v_error) =>
                                ::core::result::Result::Err(#ns_core::o3::mem::Rejected::new(
                                    #selected::#variant(#v_head, #v_len),
                                    #v_error,
                                )),
                        }
                    });
                }
            }
            cases.push(Case {
                entry,
                guarded: gated,
                kind: item.kind,
                open,
                finished,
                open_fn,
                done_fn,
                variants,
                inspect,
                policy,
                fold,
                body,
                finish,
            });
        }

        let guarded_type = |phase: TokenStream| if all_p {
            quote!(::core::convert::Infallible)
        } else {
            quote!(#guarded<#( #guarded_lives, )* #( #guarded_args, )* #phase>)
        };
        let guarded_routed = guarded_type(quote!(#ns_core::decode::state::Routed));
        let start_ty = if all_p {
            quote!(#ns_core::decode::request::Plain<#plain<#( #plain_lives, )* #( #plain_args, )* #ns_core::decode::state::Routed>>)
        } else if all_g {
            quote!(#ns_core::decode::request::Guarded<#guarded_routed>)
        } else {
            quote! {
                #ns_core::decode::request::Start<
                    #plain<#( #plain_lives, )* #( #plain_args, )* #ns_core::decode::state::Routed>,
                    #guarded_routed,
                >
            }
        };
        let (exec, uniform) =
            match cases
                .first()
                .map(|case| case.kind)
                .filter(|kind| cases.iter().all(|case| case.kind == *kind))
            {
                Some(kind) => {
                    let kinds = cases.iter().map(|Case { open, finished, .. }| quote! {
                    #ident::#open(#v_slot, #v_body) => #v_fold.open(#v_slot, #v_body),
                    #ident::#finished(#v_slot, #v_body) => #v_fold.finished(#v_slot, #v_body),
                });
                    let kind = match kind {
                        spec::Kind::Sync => quote!(#ns_core::decode::exec::Sync),
                        spec::Kind::Fiber => quote!(#ns_core::decode::exec::Task),
                        spec::Kind::Duplex => quote!(#ns_core::decode::exec::Duplex),
                        spec::Kind::Stream => quote!(#ns_core::decode::exec::Unsupported),
                    };
                    (
                        quote!(#kind),
                        quote! {
                        impl #driver_parameters #ns_core::decode::state::Homogeneous<'d, #prepared, #kind> for #family
                        where #bounds
                        {
                            fn fold<
                                #phase: #ns_core::decode::state::Set,
                                #fold: #ns_core::decode::exec::Fold<'d, #prepared, #phase, #kind>,
                            >(#v_state: #ident<#( #lives, )* #( #args, )* #phase>, #v_fold: #fold) -> #fold::Output {
                                match #v_state { #( #kinds )* }
                            }
                        }
                        },
                    )
                }
                None => (
                    quote!(#ns_core::decode::exec::Mixed),
                    proc_macro2::TokenStream::new(),
                ),
            };
        let core = flow::render(paths, spec, &driver_scope, &bounds, &prepared, &ident, &family, family_items, cases.iter());
        let plain_subset = mixed.then(|| {
            let plain_f = format_ident!("{}PlainFamily", spec.name);
            flow::render(paths, spec, &driver_scope, &bounds, &prepared, &plain,
                &plain_f, family_items, cases.iter().filter(|case| !case.guarded))
        });
        let guarded_definition = (!all_p).then(|| {
            let vis = &spec.vis;
            let visitor = spec.state_generics.ident("__Visitor");
            quote! {
                #[doc(hidden)]
                #vis enum #guarded<#( #guarded_lives, )* #( #guarded_params, )* #phase: #ns_core::decode::state::Set>
                where #guarded_bounds
                { #( #guard_variants )* }
                impl<#( #guarded_lives, )* #( #guarded_params, )* #phase: #ns_core::decode::state::Set>
                    #ns_core::decode::state::body::Flow<#phase>
                    for #guarded<#( #guarded_lives, )* #( #guarded_args, )* #phase>
                where #guarded_bounds
                {
                    fn fold<#visitor: #ns_core::decode::state::body::Fold<#phase>>(
                        self, #v_visit: #visitor,
                    ) -> #visitor::Output { match self { #( #guard_bodies )* } }
                    fn inspect<#visitor: #ns_core::decode::state::body::Inspect<#phase>>(
                        &mut self, #v_visit: #visitor,
                    ) -> #visitor::Output { match self { #( #guard_inspect )* } }
                }
            }
        });
        let guarded_type = guarded_type(quote!(#phase));
        let guarded_methods = quote! {
            type Guarded<#phase: #ns_core::decode::state::Set> = #guarded_type;
            fn defer_guarded<#payload_type: #ns_core::decode::state::admit::Payload>(
                #v_state: Self::Guarded<#ns_core::decode::state::Routed>,
            ) -> Self::Guarded<#payload_type> {
                match #v_state { #( #guard_defer )* }
            }
            fn finish_guarded<#phase: #ns_core::decode::state::admit::End>(
                #v_state: Self::Guarded<#phase>,
            ) -> ::core::result::Result<Self::Guarded<#phase>, Self::Guarded<#phase>> {
                match #v_state { #( #guard_finish )* }
            }
        };
        let admission = (!all_g).then(|| {
            quote! {
                impl<#( #driver_lives, )* #( #driver_params, )* #payload_type: #ns_core::decode::state::admit::Payload>
                    #ns_core::decode::state::Admission<'d, #prepared, #payload_type> for #plain<#( #plain_lives, )* #( #plain_args, )* #ns_core::decode::state::Routed>
                where #bounds
                {
                    type Output = #ident<#( #lives, )* #( #args, )* #payload_type>;
                    fn admit(self) -> Self::Output {
                        match self { #( #admits )* }
                    }
                }
            }
        });
        let tokens = quote! {
            impl #driver_parameters #ns_core::decode::request::Prepared<'d> for #prepared
            where #bounds
            {
                type Execution = #exec;
                type Family = #family;
            }
            #uniform
            #core
            #plain_subset
            #guarded_definition
            #admission

            impl #driver_parameters #ns_core::decode::request::Head<'d> for #selected #arguments
            where #bounds
            {
                type Prepared = #prepared;
                type Start = #start_ty;

                #[inline(always)]
                fn try_start(
                    self,
                    #v_limit: ::core::primitive::usize,
                    #v_bound: #ns_core::manifold::stream::Boundary,
                ) -> ::core::result::Result<
                    Self::Start,
                    #ns_core::o3::mem::Rejected<Self, #ns_core::body::Error>,
                > {
                    match self {
                        #( #start, )*
                    }
                }
            }
        };
        Self {
            prepared,
            prepared_ident,
            scope,
            request: ident,
            guarded,
            guarded_routed,
            guarded_methods,
            definition: tokens,
        }
    }
}
